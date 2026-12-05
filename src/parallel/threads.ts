import fs from "node:fs";
import os from "node:os";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";
import { bytes as coreBytes } from "../bytes";
import { createColumnProjection } from "../parse/analytics";
import { parseBytesJS } from "../parse/bytes";
import { DEFAULT_DESERIALIZE } from "../parse/cast";
import { detectCellDelimiterBytes, detectLineDelimiterBytes } from "../parse/detect";
import { parse as coreParse } from "../parse/index";
import { getCompiledScannerModule, WASM_CHUNK_SIZE } from "../parse/wasm-simd";
import {
  extractColumnarLayout,
  isColumnarInput,
  resolveEncodeOptions,
  type CSVColumnarEncodeInput,
} from "../stringify";
import type { CSVColumnData, CSVEncodeInput, CSVOptions } from "../types";
import { BooleanColumn } from "./boolean-column";
import {
  createFileSlice,
  parseBytesPackedColumnar,
  unpackWorkerGroups,
  StringColumn,
  type PackedSliceResult,
} from "./string-column";
import type {
  EncodeSliceRequest,
  EncodeSliceResponse,
  MergeF64Request,
  MergeF64Response,
  ParseSliceRequest,
  ParseSliceResponse,
  ThreadWorkerResponse,
} from "./threads-worker";
import type {
  BooleanColumnChunk,
  ParallelColumnarResult,
  ParallelColumnData,
  ParallelEncodeOptions,
  ParallelInput,
  ParallelParseOptions,
  StringColumnChunk,
} from "./types";
import { getCompiledPackerModule } from "./wasm-packer";

export { BooleanColumn, StringColumn };
export type {
  BooleanColumnChunk,
  ParallelColumnarResult,
  ParallelColumnData,
  ParallelEncodeOptions,
  ParallelInput,
  ParallelParseOptions,
  StringColumnChunk,
};

const MAX_DEFAULT_WORKERS = 32;
const PARALLEL_MIN_BYTES = 2 * 1024 * 1024;
const MIN_SLICE_BYTES = 128 * 1024;
const HEAD_SAMPLE_BYTES = 64 * 1024;
const MULTILINE_QUOTE_SCAN_BYTES = 16 * 1024;
const INITIAL_PROBE_BYTES = 4096;
const BOUNDARY_PROBE_BYTES = 64 * 1024;
const DEFAULT_IDLE_TIMEOUT_MS = 10_000;
const ENCODE_PARALLEL_MIN_ROWS = 20_000;
const IS_BUN = typeof (globalThis as Record<string, unknown>).Bun !== "undefined";

interface PoolWorker {
  worker: Worker;
  busy: boolean;
  sabBusy: boolean;
  numericInput?: SharedArrayBuffer;
  pending: Map<
    number,
    {
      resolve: (value: ThreadWorkerResponse) => void;
      reject: (err: Error) => void;
    }
  >;
}

let pool: PoolWorker[] = [];
let nextReqId = 1;
let idleTimer: ReturnType<typeof setTimeout> | null = null;
let cachedWorkerURL: URL | null = null;

function resolveWorkerURL(): URL {
  if (cachedWorkerURL !== null) return cachedWorkerURL;
  const selfURL = new URL(import.meta.url);
  // Built dist/ bundle: parallel-threads.mjs -> parallel-threads-worker.mjs
  // Source execution (bun test / tsx): threads.ts -> threads-worker.ts
  const isSource = selfURL.pathname.endsWith(".ts");
  cachedWorkerURL = new URL(
    isSource ? "./threads-worker.ts" : "./parallel-threads-worker.mjs",
    selfURL
  );
  return cachedWorkerURL;
}

function getDefaultWorkerCount(): number {
  const cpus =
    typeof os.availableParallelism === "function"
      ? os.availableParallelism()
      : os.cpus().length;
  // Reserve headroom for the main thread / OS I/O and avoid efficiency-core stragglers on hybrid CPUs.
  const target = cpus >= 12 ? Math.floor((cpus * 3) / 4) : Math.max(1, cpus - 1);
  return Math.max(1, Math.min(MAX_DEFAULT_WORKERS, target));
}

function resolveWorkerCount(opt: ParallelParseOptions["workers"]): number {
  if (opt === false || opt === 1) return 1;
  if (opt === true || opt === "auto" || opt === undefined) {
    return getDefaultWorkerCount();
  }
  if (typeof opt === "number" && Number.isFinite(opt)) {
    return Math.max(1, Math.min(MAX_DEFAULT_WORKERS, Math.floor(opt)));
  }
  return getDefaultWorkerCount();
}

function clearIdleTimer(): void {
  if (idleTimer !== null) {
    clearTimeout(idleTimer);
    idleTimer = null;
  }
}

function scheduleIdleTeardown(timeoutMs: number): void {
  clearIdleTimer();
  if (pool.length === 0) return;
  for (let i = 0; i < pool.length; i++) {
    pool[i]!.worker.unref();
  }
  idleTimer = setTimeout(() => {
    idleTimer = null;
    void terminateWorkers();
  }, timeoutMs);
  if (typeof idleTimer.unref === "function") {
    idleTimer.unref();
  }
}

interface WorkerModules {
  scannerModule: WebAssembly.Module | null;
  packerModule: WebAssembly.Module | null;
}

function createPoolWorker(workerURL: URL, workerData?: WorkerModules): PoolWorker {
  const worker = new Worker(workerURL, { execArgv: [], workerData });
  const entry: PoolWorker = {
    worker,
    busy: false,
    sabBusy: false,
    pending: new Map(),
  };

  worker.on("message", (msg: ThreadWorkerResponse) => {
    const req = entry.pending.get(msg.id);
    if (!req) return;
    entry.pending.delete(msg.id);
    if (entry.pending.size === 0) entry.busy = false;
    if (msg.kind === "error") {
      req.reject(new Error(msg.message));
    } else {
      req.resolve(msg);
    }
  });

  worker.on("error", (err) => {
    for (const req of entry.pending.values()) {
      req.reject(err instanceof Error ? err : new Error(String(err)));
    }
    entry.pending.clear();
    entry.busy = false;
    pool = pool.filter((w) => w !== entry);
  });

  return entry;
}

function getPool(count: number, workerData?: WorkerModules): PoolWorker[] {
  clearIdleTimer();
  const workerURL = resolveWorkerURL();
  while (pool.length < count) {
    pool.push(createPoolWorker(workerURL, workerData));
  }
  const selected = pool.slice(0, count);
  for (let i = 0; i < selected.length; i++) {
    selected[i]!.worker.ref();
  }
  return selected;
}

function dispatchWorker<T extends ThreadWorkerResponse>(
  pw: PoolWorker,
  msg: ParseSliceRequest | EncodeSliceRequest | MergeF64Request,
  transfer: ArrayBuffer[] = []
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    pw.busy = true;
    pw.pending.set(msg.id, {
      resolve: resolve as (v: ThreadWorkerResponse) => void,
      reject,
    });
    pw.worker.postMessage(msg, transfer);
  });
}

/** Terminates all pooled `worker_threads` immediately. */
export async function terminateWorkers(): Promise<void> {
  clearIdleTimer();
  const current = pool;
  pool = [];
  await Promise.all(
    current.map((pw) => {
      for (const req of pw.pending.values()) {
        req.reject(new Error("Worker pool terminated"));
      }
      pw.pending.clear();
      return pw.worker.terminate();
    })
  );
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw signal.reason ?? new DOMException("The operation was aborted.", "AbortError");
  }
}

function resolveFileInfo(input: ParallelInput): { path: string; size: number | null } | null {
  if (input instanceof URL) return { path: fileURLToPath(input), size: null };
  if (typeof input === "string") {
    if (input.length === 0 || input.length > 4096) return null;
    if (input.indexOf("\n") !== -1 || input.indexOf("\r") !== -1) return null;
    try {
      const st = fs.statSync(input);
      if (st.isFile()) return { path: input, size: st.size };
    } catch {
      return null;
    }
  }
  return null;
}

interface HeaderInfo {
  dataStart: number;
  delimCode: number;
  lineDelim: string;
  headers: string[] | null;
  colCount: number;
  hasMultilineQuotes: boolean;
}

function inspectHeaderBytes(
  head: Uint8Array,
  totalLength: number,
  options?: ParallelParseOptions,
  checkMultilineQuotes = true
): HeaderInfo | null {
  if (head.length === 0) return null;
  const bomOffset =
    head.length >= 3 && head[0] === 0xef && head[1] === 0xbb && head[2] === 0xbf ? 3 : 0;
  if (bomOffset >= head.length) return null;

  const lineDelim = options?.newline || detectLineDelimiterBytes(head);
  if (lineDelim === "\r") return null;
  const cellDelim = options?.delimiter || detectCellDelimiterBytes(head, lineDelim);
  if (cellDelim.length !== 1 || cellDelim.charCodeAt(0) >= 128) return null;
  const delimCode = cellDelim.charCodeAt(0);
  if (delimCode === 34) return null;

  // Find end of the first record first; only scan the sample for multiline quotes when parallelizing.
  let firstLineEnd = -1;
  let hasMultilineQuotes = false;

  const firstQuote = head.indexOf(34, bomOffset);
  if (firstQuote === -1) {
    const nl = head.indexOf(10, bomOffset);
    firstLineEnd = nl !== -1 ? nl + 1 : totalLength;
  } else {
    let inQuotes = false;
    let atFieldStart = true;
    const scanLimit = checkMultilineQuotes
      ? Math.min(head.length, MULTILINE_QUOTE_SCAN_BYTES)
      : head.length;

    for (let i = bomOffset; i < head.length; i++) {
      const b = head[i]!;
      if (inQuotes) {
        if (b === 34) {
          if (i + 1 < head.length && head[i + 1] === 34) {
            i++;
          } else {
            inQuotes = false;
          }
        } else if (b === 10 || b === 13) {
          hasMultilineQuotes = true;
          if (!checkMultilineQuotes && firstLineEnd !== -1) break;
        }
        continue;
      }
      if (atFieldStart && b === 34) {
        inQuotes = true;
        atFieldStart = false;
      } else if (b === delimCode) {
        atFieldStart = true;
      } else if (b === 10) {
        if (firstLineEnd === -1) {
          firstLineEnd = i + 1;
          if (!checkMultilineQuotes) break;
        }
        atFieldStart = true;
      } else if (b === 13) {
        const nextEnd = i + 1 < head.length && head[i + 1] === 10 ? i + 2 : i + 1;
        if (firstLineEnd === -1) {
          firstLineEnd = nextEnd;
          if (!checkMultilineQuotes) break;
        }
        if (nextEnd === i + 2) i++;
        atFieldStart = true;
      } else {
        atFieldStart = false;
      }
      if (firstLineEnd !== -1 && i >= scanLimit) break;
    }
    if (firstLineEnd === -1) firstLineEnd = totalLength;
  }
  const firstRow = (
    parseBytesJS(
      head.subarray(bomOffset, Math.min(firstLineEnd, head.length)),
      { header: false, cast: false, cellDelimiter: cellDelim, lineDelimiter: lineDelim },
      DEFAULT_DESERIALIZE
    ) as string[][]
  )[0];
  if (!firstRow || firstRow.length === 0) return null;

  const headerOpt = options?.header ?? true;
  if (headerOpt === true) {
    return {
      dataStart: firstLineEnd,
      delimCode,
      lineDelim,
      headers: firstRow,
      colCount: firstRow.length,
      hasMultilineQuotes,
    };
  }
  if (Array.isArray(headerOpt)) {
    return {
      dataStart: bomOffset,
      delimCode,
      lineDelim,
      headers: headerOpt.slice(),
      colCount: headerOpt.length,
      hasMultilineQuotes,
    };
  }
  return {
    dataStart: bomOffset,
    delimCode,
    lineDelim,
    headers: null,
    colCount: firstRow.length,
    hasMultilineQuotes,
  };
}

// The dense packed types cannot represent an absent field. Only the columns
// with short rows need plain arrays, matching the browser columnar result.
function materializeNullableColumn(
  slices: PackedSliceResult[], c: number, totalRows: number
): unknown[] {
  const booleanOnly = slices.every(slice => {
    if (!slice.rowCount) return true;
    const col = slice.columns[c]!;
    return col.kind === "bool" || col.missingRows?.length === slice.rowCount;
  });
  let out: unknown[] = [];
  let start = 0;
  for (const slice of slices) {
    const length = slice.rowCount;
    if (!length) continue;
    const col = slice.columns[c]!;
    // A single packed string slice can use its decoded array as the result.
    if (!out.length && (length < totalRows || col.kind !== "str" || col.missingRows?.length === length)) {
      out.length = totalRows;
    }
    if (col.missingRows?.length === length) {
      out.fill(undefined, start, start + length);
    } else if (col.kind === "str") {
      const strings = new StringColumn([{
        data: col.data!, offsets: col.offsets!, startRow: 0, length,
      }]).toArray();
      if (length === totalRows) out = strings;
      else for (let i = 0; i < length; i++) out[start + i] = strings[i];
    } else if (col.kind === "bool") {
      for (let i = 0; i < length; i++) {
        const value = (col.bits![i >>> 3]! & (1 << (i & 7))) !== 0;
        out[start + i] = booleanOnly ? value : String(value);
      }
    } else {
      for (let i = 0; i < length; i++) out[start + i] = String(col.f64![i]);
    }
    if (col.missingRows && col.missingRows.length < length) {
      for (const i of col.missingRows) out[start + i] = undefined;
    }
    start += length;
  }
  return out;
}

function mergePackedSlices(
  slices: PackedSliceResult[],
  names: string[] | null,
  packed: boolean,
  preMergedCols?: (Float64Array | null)[]
): ParallelColumnarResult | ParallelColumnData[] {
  const numSlices = slices.length;
  const colCount =
    names !== null
      ? names.length
      : numSlices > 0
        ? slices[0]!.columns.length
        : 0;

  let totalRows = 0;
  for (let s = 0; s < numSlices; s++) totalRows += slices[s]!.rowCount;

  const outCols: ParallelColumnData[] = new Array(colCount);

  // Materialized strings can outlive the packed bytes that produced them. Drop
  // each slice's consumed columns before allocating the next JS string array.
  for (let c = colCount - 1; c >= 0; c--) {
    if (!packed) {
      for (const slice of slices) slice.columns.length = c + 1;
    }
    if (preMergedCols && preMergedCols[c] !== null && preMergedCols[c] !== undefined) {
      outCols[c] = preMergedCols[c]!;
      continue;
    }
    let allF64 = totalRows > 0;
    let allStr = true;
    let allBool = totalRows > 0;
    let nullable = false;

    for (let s = 0; s < numSlices; s++) {
      if (slices[s]!.rowCount === 0) continue;
      const col = slices[s]!.columns[c]!;
      if (col.missingRows) nullable = true;
      if (col.kind !== "f64") allF64 = false;
      if (col.kind !== "str") allStr = false;
      if (col.kind !== "bool") allBool = false;
    }

    if (nullable) {
      outCols[c] = materializeNullableColumn(slices, c, totalRows);
      continue;
    }
    if (allF64) {
      const single = numSlices === 1 ? slices[0]!.columns[c]!.f64 : undefined;
      if (single && !(single.buffer instanceof SharedArrayBuffer)) {
        outCols[c] = single;
      } else {
        const merged = new Float64Array(totalRows);
        let offset = 0;
        for (const slice of slices) {
          if (slice.rowCount === 0) continue;
          merged.set(slice.columns[c]!.f64!, offset);
          offset += slice.rowCount;
        }
        outCols[c] = merged;
      }
      continue;
    }

    if (allStr) {
      const chunks: StringColumnChunk[] = [];
      let startRow = 0;
      for (let s = 0; s < numSlices; s++) {
        const rc = slices[s]!.rowCount;
        if (rc === 0) continue;
        const col = slices[s]!.columns[c]!;
        const data = col.data!;
        const offsets = col.offsets!;
        chunks.push({ data, offsets, startRow, length: rc });
        startRow += rc;
      }
      const strCol = new StringColumn(chunks);
      outCols[c] = packed ? strCol : strCol.toArray();
      continue;
    }

    if (allBool) {
      const chunks: BooleanColumnChunk[] = [];
      let startRow = 0;
      for (let s = 0; s < numSlices; s++) {
        const rc = slices[s]!.rowCount;
        if (rc === 0) continue;
        const col = slices[s]!.columns[c]!;
        const bits = col.bits!;
        chunks.push({ bits, startRow, length: rc });
        startRow += rc;
      }
      const boolCol = new BooleanColumn(chunks);
      outCols[c] = packed ? boolCol : boolCol.toArray();
      continue;
    }

    // Mixed types across slices — unify into packed StringColumn (column-typed like Arrow/Polars)
    const chunks: StringColumnChunk[] = [];
    let startRow = 0;
    for (let s = 0; s < numSlices; s++) {
      const rc = slices[s]!.rowCount;
      if (rc === 0) continue;
      const col = slices[s]!.columns[c]!;
      if (col.kind === "str") {
        const data = col.data!;
        const offsets = col.offsets!;
        chunks.push({ data, offsets, startRow, length: rc });
      } else if (col.kind === "bool") {
        const offsets = new Uint32Array(rc + 1);
        const buf = new Uint8Array(rc * 5);
        const bits = col.bits!;
        let pos = 0;
        for (let i = 0; i < rc; i++) {
          if (((bits[i >>> 3]! >>> (i & 7)) & 1) !== 0) {
            buf[pos] = 116;
            buf[pos + 1] = 114;
            buf[pos + 2] = 117;
            buf[pos + 3] = 101;
            pos += 4;
          } else {
            buf[pos] = 102;
            buf[pos + 1] = 97;
            buf[pos + 2] = 108;
            buf[pos + 3] = 115;
            buf[pos + 4] = 101;
            pos += 5;
          }
          offsets[i + 1] = pos;
        }
        chunks.push({ data: buf.subarray(0, pos), offsets, startRow, length: rc });
      } else {
        const offsets = new Uint32Array(rc + 1);
        let buf = new Uint8Array(rc * 12);
        let pos = 0;
        const f64 = col.f64!;
        for (let i = 0; i < rc; i++) {
          const str = String(f64[i]!);
          const sLen = str.length;
          if (pos + sLen > buf.length) {
            const next = new Uint8Array(Math.max(buf.length * 2, pos + sLen));
            next.set(buf);
            buf = next;
          }
          for (let k = 0; k < sLen; k++) buf[pos++] = str.charCodeAt(k);
          offsets[i + 1] = pos;
        }
        chunks.push({ data: buf.subarray(0, pos), offsets, startRow, length: rc });
      }
      startRow += rc;
    }
    const strCol = new StringColumn(chunks);
    outCols[c] = packed ? strCol : strCol.toArray();
  }

  if (names === null) return outCols;
  const result: ParallelColumnarResult = {};
  for (let c = 0; c < colCount; c++) {
    const key = names[c]!;
    if (key === "__proto__") {
      Object.defineProperty(result, "__proto__", {
        value: outCols[c],
        enumerable: true,
        writable: true,
        configurable: true,
      });
    } else {
      result[key] = outCols[c]!;
    }
  }
  return result;
}

async function mergeF64ColumnsParallel(
  slices: PackedSliceResult[],
  colCount: number,
  workers: PoolWorker[],
  signal?: AbortSignal
): Promise<(Float64Array | null)[] | undefined> {
  const numSlices = slices.length;
  if (numSlices <= 1 || workers.length < 2) return undefined;

  let totalRows = 0;
  for (let s = 0; s < numSlices; s++) totalRows += slices[s]!.rowCount;
  if (totalRows * 8 < 2 * 1024 * 1024) return undefined;

  const parallelCols: number[] = [];
  for (let c = 0; c < colCount; c++) {
    let ok = true;
    for (let s = 0; s < numSlices; s++) {
      if (slices[s]!.rowCount === 0) continue;
      const col = slices[s]!.columns[c]!;
      if (col.kind !== "f64" || col.missingRows || !(col.f64!.buffer instanceof SharedArrayBuffer)) {
        ok = false;
        break;
      }
    }
    if (ok) parallelCols.push(c);
  }
  if (parallelCols.length < 2 || parallelCols.length * totalRows * 8 < 16 * 1024 * 1024) {
    return undefined;
  }

  const preMerged = new Array<Float64Array | null>(colCount).fill(null);
  let nextTask = 0;
  await Promise.all(
    workers.map(async (pw) => {
      while (true) {
        const ti = nextTask++;
        if (ti >= parallelCols.length) break;
        throwIfAborted(signal);
        const c = parallelCols[ti]!;
        const sabs: SharedArrayBuffer[] = [];
        const offs: number[] = [];
        const lens: number[] = [];
        for (let s = 0; s < numSlices; s++) {
          const rc = slices[s]!.rowCount;
          if (rc === 0) continue;
          const values = slices[s]!.columns[c]!.f64!;
          sabs.push(values.buffer as SharedArrayBuffer);
          offs.push(values.byteOffset);
          lens.push(values.length);
        }
        const resp = await dispatchWorker<MergeF64Response>(pw, {
          id: nextReqId++,
          kind: "merge-f64",
          colIdx: c,
          totalRows,
          sabs,
          offs,
          lens,
        });
        preMerged[c] = new Float64Array(resp.buffer, resp.byteOffset, resp.length);
      }
    })
  );
  return preMerged;
}

function isFirstDataRowAllNumeric(
  head: Uint8Array,
  dataStart: number,
  delimCode: number,
  colCount: number
): boolean {
  const nl = head.indexOf(10, dataStart);
  if (nl === -1 || nl <= dataStart) return false;
  let end = nl;
  if (end > dataStart && head[end - 1] === 13) end--;
  if (end <= dataStart) return false;
  let fieldStart = dataStart;
  let colsSeen = 0;
  for (let i = dataStart; i <= end; i++) {
    if (i === end || head[i] === delimCode) {
      if (i <= fieldStart) return false;
      const b0 = head[fieldStart]!;
      // Leading digit, '-', '+', or '.' (unquoted)
      if (!((b0 >= 48 && b0 <= 57) || b0 === 45 || b0 === 43 || b0 === 46)) {
        return false;
      }
      colsSeen++;
      fieldStart = i + 1;
    } else if (head[i] === 34) {
      return false;
    }
  }
  return colsSeen === colCount;
}

function estimateAvgRowBytes(head: Uint8Array, dataStart: number, colCount: number): number {
  const limit = Math.min(head.length, dataStart + 4096);
  let lines = 0;
  let lastNl = dataStart;
  let pos = dataStart;
  while (pos < limit) {
    const nl = head.indexOf(10, pos);
    if (nl === -1 || nl >= limit) break;
    if (nl > lastNl) {
      lines++;
      lastNl = nl + 1;
    }
    pos = nl + 1;
  }
  if (lines >= 2 && lastNl > dataStart) {
    return Math.max(8, (lastNl - dataStart) / lines);
  }
  return Math.max(16, colCount * 8);
}

function readFileRangeSync(fd: number, start: number, len: number): Uint8Array {
  const buf = Buffer.allocUnsafe(len);
  const read = createFileSlice(fd, start, start + len, fs.readSync).readInto(buf, 0, len, 0);
  return read === len ? buf : buf.subarray(0, read);
}

// A physical LF ends a record only outside a quoted field. Work backward:
// an odd quote run at a field start toggles the incoming state. After ordinary
// text it can only close a quote or be literal, so both states end outside.
// Even runs leave both states unchanged (escaped quotes or literal quotes).
function createRecordBoundaryCheck(bytes: Uint8Array | null, fd: number | null, start: number, delimiter: number) {
  // Numeric exports often have no quotes. A single native forward search proves
  // every LF is safe, avoiding a backward scan at each worker cut.
  if (bytes && Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).indexOf(34, start) === -1) {
    return () => true;
  }
  const scratch = bytes === null ? Buffer.allocUnsafe(BOUNDARY_PROBE_BYTES) : null;
  let checked = start;
  let quoted = false;
  return (cut: number): boolean => {
    let flipped = false;
    let odd = false;
    let end = cut;
    while (end > checked) {
      const window = end === cut ? INITIAL_PROBE_BYTES : BOUNDARY_PROBE_BYTES;
      const begin = scratch ? Math.max(checked, end - window) : checked;
      let part: Uint8Array;
      if (bytes) {
        part = bytes.subarray(begin, end);
      } else {
        const length = end - begin;
        const read = createFileSlice(fd!, begin, end, fs.readSync).readInto(scratch!, 0, length, 0);
        if (read !== length) return false;
        part = scratch!.subarray(0, length);
      }
      let i = part.length - 1;
      while (i >= 0) {
        if (!odd) {
          i = part.lastIndexOf(34, i);
          if (i < 0) break;
        }
        while (i >= 0 && part[i] === 34) {
          odd = !odd;
          i--;
        }
        if (i < 0) break; // A quote run may continue in the preceding window.
        if (odd) {
          const before = part[i]!;
          if (before !== delimiter && before !== 10 && before !== 13) {
            quoted = flipped;
            checked = cut;
            return !quoted;
          }
          flipped = !flipped;
          odd = false;
        }
      }
      end = begin;
    }
    // The inspected range starts at the CSV body or immediately after an LF.
    if (odd) flipped = !flipped;
    quoted = quoted !== flipped;
    checked = cut;
    return !quoted;
  };
}

/**
 * Multi-core CSV/TSV parser powered by `node:worker_threads` + WASM SIMD128.
 *
 * Automatically runs inline below 2 MB and scales across worker threads on larger
 * files or buffers when `layout: "columns"` is used.
 */
export async function parse(
  input: ParallelInput,
  options?: ParallelParseOptions
): Promise<ParallelColumnarResult | ParallelColumnData[] | Record<string, unknown>[] | unknown[][]> {
  throwIfAborted(options?.signal);
  const fileInfo = resolveFileInfo(input);
  const filePath = fileInfo !== null ? fileInfo.path : null;
  const layout = options?.layout;
  const packed = options?.packed === true;
  const maxWorkers = resolveWorkerCount(options?.workers);
  const hasCustomCast = Array.isArray(options?.cast);
  const hasSkipOrLimit =
    (options?.skip !== undefined && options.skip > 0) || options?.limit !== undefined;

  // Non-columnar row-object parsing or custom cast/skip/limit runs inline via core parse()
  if (layout !== "columns" || hasCustomCast || hasSkipOrLimit) {
    if (filePath !== null) {
      const buf = await fs.promises.readFile(filePath);
      throwIfAborted(options?.signal);
      return coreParse(buf, options) as Record<string, unknown>[];
    }
    const bytesInput =
      input instanceof SharedArrayBuffer || input instanceof ArrayBuffer
        ? new Uint8Array(input)
        : input;
    return coreParse(bytesInput as string | Uint8Array, options) as Record<string, unknown>[];
  }

  // Columnar mode: inspect header and total byte size
  let totalSize = 0;
  let headBytes: Uint8Array;
  let sharedBytes: Uint8Array | null = null;
  let inputSAB: SharedArrayBuffer | null = null;
  let openFd: number | null = null;

  try {
    if (filePath !== null) {
      totalSize = fileInfo!.size ?? fs.statSync(filePath).size;
      if (totalSize === 0) return (options?.header ?? true) ? {} : [];
      openFd = fs.openSync(filePath, "r");
      headBytes = readFileRangeSync(openFd, 0, Math.min(totalSize, HEAD_SAMPLE_BYTES));
    } else if (input instanceof SharedArrayBuffer) {
      inputSAB = input;
      sharedBytes = new Uint8Array(input);
      totalSize = sharedBytes.length;
      if (totalSize === 0) return (options?.header ?? true) ? {} : [];
      headBytes = sharedBytes.subarray(0, Math.min(totalSize, HEAD_SAMPLE_BYTES));
    } else if (input instanceof ArrayBuffer) {
      sharedBytes = new Uint8Array(input);
      totalSize = sharedBytes.length;
      if (totalSize === 0) return (options?.header ?? true) ? {} : [];
      headBytes = sharedBytes.subarray(0, Math.min(totalSize, HEAD_SAMPLE_BYTES));
    } else if (input instanceof Uint8Array) {
      sharedBytes = input;
      totalSize = input.length;
      if (totalSize === 0) return (options?.header ?? true) ? {} : [];
      headBytes = input.subarray(0, Math.min(totalSize, HEAD_SAMPLE_BYTES));
    } else if (typeof input === "string") {
      const encoded = new TextEncoder().encode(input);
      sharedBytes = encoded;
      totalSize = encoded.length;
      if (totalSize === 0) return (options?.header ?? true) ? {} : [];
      headBytes = encoded.subarray(0, Math.min(totalSize, HEAD_SAMPLE_BYTES));
    } else {
      throw new Error("Incompatible format!");
    }

    const minParallelBytes =
      options?.workers === "auto" || options?.workers === undefined
        ? PARALLEL_MIN_BYTES
        : MIN_SLICE_BYTES * 2;
    const headerInfo = inspectHeaderBytes(
      headBytes,
      totalSize,
      options,
      maxWorkers > 1 && totalSize >= minParallelBytes
    );
    const cast = options?.cast !== false;

    if (headerInfo === null || (!packed && headerInfo.hasMultilineQuotes)) {
      let fullBytes: Uint8Array;
      if (sharedBytes !== null) {
        if (openFd !== null) {
          fs.closeSync(openFd);
          openFd = null;
        }
        fullBytes = sharedBytes;
      } else if (openFd !== null) {
        if (totalSize <= headBytes.length) {
          fs.closeSync(openFd);
          openFd = null;
          fullBytes = headBytes;
        } else {
          const buf = Buffer.allocUnsafe(totalSize);
          buf.set(headBytes, 0);
          let read = headBytes.length;
          while (read < totalSize) {
            const n = fs.readSync(openFd, buf, read, totalSize - read, read);
            if (n <= 0) break;
            read += n;
          }
          fs.closeSync(openFd);
          openFd = null;
          fullBytes = read === totalSize ? buf : buf.subarray(0, read);
        }
      } else {
        fullBytes = filePath !== null ? await fs.promises.readFile(filePath) : new Uint8Array(0);
      }
      return coreParse(fullBytes, { ...options, layout: "columns" }) as unknown as ParallelColumnarResult;
    }

    const proj =
      options?.columns && headerInfo.headers
        ? createColumnProjection(headerInfo.headers, options.columns)
        : null;
    const outNames = proj ? proj.names : headerInfo.headers;
    const sourceIndices = proj ? proj.sourceIndices : null;
    const bodySize = totalSize - headerInfo.dataStart;

    if (bodySize <= 0) {
      return mergePackedSlices([], outNames, packed);
    }

    if (headerInfo.hasMultilineQuotes) {
      // Stack traces can span dozens of physical lines. Size column offsets
      // using complete records and feed file bytes through the fixed WASM window.
      const endsRecord = createRecordBoundaryCheck(headBytes, null, headerInfo.dataStart, headerInfo.delimCode);
      let last = headerInfo.dataStart;
      let rows = 0;
      for (let pos = headBytes.indexOf(10, last); pos !== -1; pos = headBytes.indexOf(10, pos + 1)) {
        if (endsRecord(pos + 1)) {
          last = pos + 1;
          rows++;
        }
      }
      const body = openFd !== null
        ? createFileSlice(openFd, headerInfo.dataStart, totalSize, fs.readSync)
        : sharedBytes!.subarray(headerInfo.dataStart);
      const estimated = rows ? Math.ceil(bodySize * rows / (last - headerInfo.dataStart) * 1.12) : 1024;
      const slice = parseBytesPackedColumnar(body, headerInfo.delimCode, headerInfo.colCount, cast, sourceIndices, estimated);
      return mergePackedSlices([slice], outNames, packed);
    }

    const avgRowBytes = estimateAvgRowBytes(headBytes, headerInfo.dataStart, headerInfo.colCount);

    const autoWorkers = options?.workers === "auto" || options?.workers === undefined;
    const smallAuto = autoWorkers && bodySize < 24 * 1024 * 1024;
    const numericColumns = cast && (sourceIndices === null || sourceIndices.length >= 2) &&
      isFirstDataRowAllNumeric(headBytes, headerInfo.dataStart, headerInfo.delimCode, headerInfo.colCount);
    // The caller handles one slice of modest mixed inputs. More than four additional
    // worker heaps cost more than the packed result for a typical 16 MiB file.
    const useCaller = smallAuto && !numericColumns;
    const sliceFloor = autoWorkers ? 256 * 1024 : MIN_SLICE_BYTES;
    let laneLimit = maxWorkers;
    if (useCaller) laneLimit = 5;
    else if (smallAuto) laneLimit = 10;
    else if (autoWorkers && IS_BUN) laneLimit = 9;
    const effectiveWorkers = bodySize < minParallelBytes ? 1 : Math.min(
      maxWorkers, laneLimit, Math.max(1, Math.floor(bodySize / sliceFloor))
    );

    // Inline fast path for small inputs or workers === 1
    if (effectiveWorkers <= 1) {
      let body: Uint8Array;
      if (sharedBytes !== null) {
        if (openFd !== null) {
          fs.closeSync(openFd);
          openFd = null;
        }
        body = sharedBytes.subarray(headerInfo.dataStart);
      } else if (openFd !== null) {
        if (totalSize <= headBytes.length) {
          fs.closeSync(openFd);
          openFd = null;
          body = headBytes.subarray(headerInfo.dataStart);
        } else {
          const bodyLen = totalSize - headerInfo.dataStart;
          const buf = Buffer.allocUnsafe(bodyLen);
          const headAvail = Math.max(0, headBytes.length - headerInfo.dataStart);
          if (headAvail > 0) {
            buf.set(headBytes.subarray(headerInfo.dataStart), 0);
          }
          let read = headAvail;
          while (read < bodyLen) {
            const n = fs.readSync(openFd, buf, read, bodyLen - read, headerInfo.dataStart + read);
            if (n <= 0) break;
            read += n;
          }
          fs.closeSync(openFd);
          openFd = null;
          body = read === bodyLen ? buf : buf.subarray(0, read);
        }
      } else {
        body = (await fs.promises.readFile(filePath!)).subarray(headerInfo.dataStart);
      }
      const estRows = Math.max(32, Math.ceil((body.length / avgRowBytes) * 1.12));
      const sliceRes = parseBytesPackedColumnar(
        body,
        headerInfo.delimCode,
        headerInfo.colCount,
        cast,
        sourceIndices,
        estRows
      );
      return mergePackedSlices([sliceRes], outNames, packed);
    }

    const useWorkSteal =
      autoWorkers &&
      bodySize >= 96 * 1024 * 1024 &&
      effectiveWorkers >= 4 &&
      !numericColumns;
    const targetTasks = useWorkSteal
      ? Math.min(32, effectiveWorkers * 2)
      : effectiveWorkers;

    // Compute newline-aligned byte slices and per-slice row estimates across `targetTasks`
    const slices: Array<[number, number]> = [];
    const sliceEstAvg: number[] = [avgRowBytes];
    let prev = headerInfo.dataStart;
    const isRecordBoundary = createRecordBoundaryCheck(sharedBytes, openFd, prev, headerInfo.delimCode);

    if (openFd !== null) {
      const probeBuf = Buffer.allocUnsafe(INITIAL_PROBE_BYTES);
      for (let w = 1; w < targetTasks; w++) {
        const approx = headerInfo.dataStart + Math.floor((bodySize * w) / targetTasks);
        if (approx <= prev) continue;
        const fastLen = Math.min(INITIAL_PROBE_BYTES, totalSize - approx);
        const fastRead = fs.readSync(openFd, probeBuf, 0, fastLen, approx);
        let nlIdx = probeBuf.subarray(0, fastRead).indexOf(10);
        if (nlIdx === -1 && totalSize - approx > fastLen) {
          const wideLen = Math.min(BOUNDARY_PROBE_BYTES, totalSize - approx);
          const wideProbe = readFileRangeSync(openFd, approx, wideLen);
          nlIdx = wideProbe.indexOf(10);
        }
        if (nlIdx === -1) continue;
        const cut = approx + nlIdx + 1;
        if (cut > prev && cut < totalSize && isRecordBoundary(cut)) {
          slices.push([prev, cut]);
          const localAvg =
            fastRead - (nlIdx + 1) >= 256
              ? estimateAvgRowBytes(probeBuf.subarray(0, fastRead), nlIdx + 1, headerInfo.colCount)
              : avgRowBytes;
          sliceEstAvg.push(localAvg);
          prev = cut;
        }
      }
      if (!useCaller || slices.length === 0) {
        fs.closeSync(openFd);
        openFd = null;
      }
    } else {
      const bytes = sharedBytes!;
      for (let w = 1; w < targetTasks; w++) {
        const approx = headerInfo.dataStart + Math.floor((bodySize * w) / targetTasks);
        if (approx <= prev) continue;
        const nlIdx = bytes.indexOf(10, approx);
        if (nlIdx === -1 || nlIdx + 1 >= totalSize) continue;
        const cut = nlIdx + 1;
        if (cut > prev && cut < totalSize && isRecordBoundary(cut)) {
          slices.push([prev, cut]);
          sliceEstAvg.push(estimateAvgRowBytes(bytes, cut, headerInfo.colCount));
          prev = cut;
        }
      }
    }
    if (prev < totalSize) {
      slices.push([prev, totalSize]);
    }

    const callerTakesSlice = useCaller && slices.length > 1;
    const workerSliceCount = callerTakesSlice ? slices.length - 1 : slices.length;
    const poolCount = Math.min(effectiveWorkers, workerSliceCount);
    const scannerModule = getCompiledScannerModule();
    const workers = getPool(poolCount, {
      scannerModule,
      packerModule: scannerModule && getCompiledPackerModule(),
    });
    const idleMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
    const acquiredSabWorkers: PoolWorker[] = [];
    const oneToOne = workerSliceCount === poolCount;

    const estimatedSliceRows = (idx: number): number => {
      const [start, end] = slices[idx]!;
      const localAvg = sliceEstAvg[idx] ?? avgRowBytes;
      return Math.max(256, Math.ceil(((end - start) / localAvg) * 1.12));
    };

    const dispatchSliceTask = (
      pw: PoolWorker,
      idx: number,
      allowF64Sab: boolean
    ): Promise<ParseSliceResponse> => {
      const [start, end] = slices[idx]!;
      const request: ParseSliceRequest = {
        id: nextReqId++,
        kind: "parse-slice",
        start, end, cast, sourceIndices, allowF64Sab,
        delimCode: headerInfo.delimCode,
        colCount: headerInfo.colCount,
        estimatedRows: estimatedSliceRows(idx),
      };
      if (!smallAuto || !numericColumns || filePath !== null || inputSAB !== null) {
        pw.numericInput = undefined;
      }
      if (filePath !== null) {
        request.filePath = filePath;
      } else if (inputSAB !== null) {
        request.sab = inputSAB;
      } else if (smallAuto && numericColumns && allowF64Sab && end - start <= 4 * 1024 * 1024) {
        // Numeric output cannot reuse the raw bytes. Snapshot into this worker’s
        // exclusive scratch so repeated parses can reuse the same native pages.
        const length = end - start;
        if (!pw.numericInput || pw.numericInput.byteLength < length) {
          pw.numericInput = new SharedArrayBuffer(length);
        }
        Buffer.from(sharedBytes!.buffer, sharedBytes!.byteOffset + start, length)
          .copy(Buffer.from(pw.numericInput, 0, length));
        request.sab = pw.numericInput;
        request.start = 0;
        request.end = length;
      } else if (smallAuto) {
        const blocks: ArrayBuffer[] = [];
        for (let pos = start; pos < end; pos += WASM_CHUNK_SIZE * 2) {
          const bytes = sharedBytes!.subarray(pos, Math.min(end, pos + WASM_CHUNK_SIZE * 2));
          const block = Buffer.allocUnsafeSlow(bytes.length);
          block.set(bytes);
          blocks.push(block.buffer as ArrayBuffer);
        }
        request.blocks = blocks;
        return dispatchWorker<ParseSliceResponse>(pw, request, blocks);
      } else {
        const owned = new Uint8Array(sharedBytes!.subarray(start, end));
        request.buffer = owned.buffer;
        request.start = 0;
        request.end = owned.length;
        return dispatchWorker<ParseSliceResponse>(pw, request, [owned.buffer]);
      }
      return dispatchWorker<ParseSliceResponse>(pw, request);
    };

    try {
      let grouped: PackedSliceResult[][];
      if (oneToOne) {
        const promises = workers.map((pw, idx) => {
          let allowF64Sab = false;
          if (!callerTakesSlice && !pw.sabBusy) {
            pw.sabBusy = true;
            allowF64Sab = true;
            acquiredSabWorkers.push(pw);
          }
          return dispatchSliceTask(pw, idx, allowF64Sab).then(unpackWorkerGroups);
        });
        try {
          if (callerTakesSlice) {
            const [start, end] = slices[workerSliceCount]!;
            const body = sharedBytes !== null
              ? sharedBytes.subarray(start, end)
              : createFileSlice(openFd!, start, end, fs.readSync);
            const local = parseBytesPackedColumnar(
              body, headerInfo.delimCode, headerInfo.colCount, cast, sourceIndices,
              estimatedSliceRows(workerSliceCount)
            );
            if (openFd !== null) {
              fs.closeSync(openFd);
              openFd = null;
            }
            const remote = await Promise.all(promises);
            throwIfAborted(options?.signal);
            return mergePackedSlices([...remote.flat(), local], outNames, packed);
          }
          grouped = await Promise.all(promises);
        } catch (error) {
          // A failed local or worker slice must not release input still in use by its peers.
          await Promise.allSettled(promises);
          throw error;
        }
      } else if (filePath === null && inputSAB === null) {
        // Snapshot every ordinary input range before the first await. A caller can
        // change its bytes while workers are still consuming their private copies.
        grouped = await Promise.all(slices.map((_, i) =>
          dispatchSliceTask(workers[i % poolCount]!, i, false).then(unpackWorkerGroups)
        ));
      } else {
        // Dynamic work-stealing queue: keeps reusableF64Sab disabled to prevent cross-task aliasing per worker
        grouped = new Array<PackedSliceResult[]>(slices.length);
        let nextSliceIdx = 0;
        await Promise.all(
          workers.map(async (pw) => {
            while (true) {
              const idx = nextSliceIdx++;
              if (idx >= slices.length) break;
              throwIfAborted(options?.signal);
              grouped[idx] = unpackWorkerGroups(await dispatchSliceTask(pw, idx, false));
            }
          })
        );
      }
      throwIfAborted(options?.signal);
      const groups = grouped.flat();
      const outColCount = outNames !== null ? outNames.length : groups[0]?.columns.length ?? 0;
      const preMerged = await mergeF64ColumnsParallel(
        groups,
        outColCount,
        workers,
        options?.signal
      );
      throwIfAborted(options?.signal);
      return mergePackedSlices(groups, outNames, packed, preMerged);
    } finally {
      for (let i = 0; i < acquiredSabWorkers.length; i++) {
        acquiredSabWorkers[i]!.sabBusy = false;
      }
      scheduleIdleTeardown(idleMs);
    }
  } finally {
    if (openFd !== null) {
      fs.closeSync(openFd);
    }
  }
}

/**
 * Encodes tabular or columnar data to UTF-8 `Uint8Array` chunks in parallel across worker threads.
 */
async function* streamBytes(
  data: CSVEncodeInput,
  options?: ParallelEncodeOptions
): AsyncIterableIterator<Uint8Array> {
  throwIfAborted(options?.signal);
  const maxWorkers = resolveWorkerCount(options?.workers);
  const hasFnCast = Array.isArray(options?.cast);

  if (maxWorkers <= 1 || hasFnCast) {
    const out = coreBytes(data, options);
    if (out.byteLength > 0) yield out;
    return;
  }

  const isCol = isColumnarInput(data);
  const totalRows = isCol
    ? extractColumnarLayout(data, resolveEncodeOptions(data, options).header).rowCount
    : Array.isArray(data)
      ? data.length
      : 0;

  if (totalRows < ENCODE_PARALLEL_MIN_ROWS) {
    const out = coreBytes(data, options);
    if (out.byteLength > 0) yield out;
    return;
  }

  const resolved = resolveEncodeOptions(data, options);
  const workerCount = Math.min(maxWorkers, Math.max(1, Math.floor(totalRows / 10_000)));
  const workers = getPool(workerCount);
  const idleMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
  const nlBytes = new TextEncoder().encode(resolved.lineDelimiter);
  const coreOpts: CSVOptions = {
    header: resolved.header,
    cast: options?.cast,
    delimiter: resolved.cellDelimiter,
    newline: resolved.lineDelimiter,
  };

  try {
    const promises: Array<Promise<EncodeSliceResponse>> = [];
    for (let w = 0; w < workerCount; w++) {
      const start = Math.floor((totalRows * w) / workerCount);
      const end = Math.floor((totalRows * (w + 1)) / workerCount);
      if (end <= start) continue;
      const id = nextReqId++;
      if (isCol) {
        const layout = extractColumnarLayout(data as CSVColumnarEncodeInput, resolved.header);
        const sliceCols: (Float64Array | readonly unknown[])[] = new Array(layout.columns.length);
        const transfer: ArrayBuffer[] = [];
        for (let ci = 0; ci < layout.columns.length; ci++) {
          const col = layout.columns[ci]!;
          if (col instanceof Float64Array) {
            const sub = col.slice(start, end);
            sliceCols[ci] = sub;
            transfer.push(sub.buffer as ArrayBuffer);
          } else {
            sliceCols[ci] = col.slice(start, end);
          }
        }
        promises.push(
          dispatchWorker<EncodeSliceResponse>(
            workers[w]!,
            {
              id,
              kind: "encode-slice",
              columns: sliceCols,
              keys: layout.keys,
              rowCount: end - start,
              includeHeader: w === 0,
              options: coreOpts,
            },
            transfer
          )
        );
      } else {
        const rowsSlice = (data as readonly unknown[]).slice(start, end);
        promises.push(
          dispatchWorker<EncodeSliceResponse>(workers[w]!, {
            id,
            kind: "encode-slice",
            rows: rowsSlice,
            includeHeader: w === 0,
            options: coreOpts,
          })
        );
      }
    }

    const parts = await Promise.all(promises);
    throwIfAborted(options?.signal);
    for (let i = 0; i < parts.length; i++) {
      const p = parts[i]!;
      if (i > 0 && nlBytes.byteLength > 0) yield nlBytes;
      if (p.byteLength > 0) {
        yield new Uint8Array(p.buffer, p.byteOffset, p.byteLength);
      }
    }
  } finally {
    scheduleIdleTeardown(idleMs);
  }
}

/** Encodes tabular or columnar data to a single UTF-8 `Uint8Array` using worker threads for large inputs. */
export async function bytes(
  data: CSVEncodeInput,
  options?: ParallelEncodeOptions
): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  let total = 0;
  for await (const chunk of streamBytes(data, options)) {
    chunks.push(chunk);
    total += chunk.byteLength;
  }
  if (chunks.length === 0) return new Uint8Array(0);
  if (chunks.length === 1) return chunks[0]!;
  const out = new Uint8Array(total);
  let offset = 0;
  for (let i = 0; i < chunks.length; i++) {
    out.set(chunks[i]!, offset);
    offset += chunks[i]!.byteLength;
  }
  return out;
}

export const stream = {
  bytes: streamBytes,
};
