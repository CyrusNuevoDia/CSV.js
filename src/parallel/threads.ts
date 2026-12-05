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
import {
  extractColumnarLayout,
  isColumnarInput,
  resolveEncodeOptions,
  type CSVColumnarEncodeInput,
} from "../stringify";
import type { CSVColumnData, CSVEncodeInput, CSVOptions } from "../types";
import { BooleanColumn } from "./boolean-column";
import {
  parseBytesPackedColumnar,
  StringColumn,
  type PackedColumnResult,
} from "./string-column";
import type {
  EncodeSliceRequest,
  EncodeSliceResponse,
  MergeF64Request,
  MergeF64Response,
  ParseSliceRequest,
  ParseSliceResponse,
  SerializedColumn,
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
const MAX_CACHED_INPUT_SAB_BYTES = 192 * 1024 * 1024;
const HAS_NODE_BUFFER = typeof Buffer !== "undefined";
const IS_BUN = typeof (globalThis as Record<string, unknown>).Bun !== "undefined";

let reusableInputSAB: SharedArrayBuffer | null = null;
let reusableInputSABInUse = false;

interface PoolWorker {
  worker: Worker;
  busy: boolean;
  sabBusy: boolean;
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

function createPoolWorker(workerURL: URL): PoolWorker {
  const worker = new Worker(workerURL, { execArgv: [] });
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

function getPool(count: number): PoolWorker[] {
  clearIdleTimer();
  const workerURL = resolveWorkerURL();
  while (pool.length < count) {
    pool.push(createPoolWorker(workerURL));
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
  reusableInputSAB = null;
  reusableInputSABInUse = false;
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

function mergePackedSlices(
  slices: Array<{ rowCount: number; columns: SerializedColumn[] | PackedColumnResult[] }>,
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

  for (let c = 0; c < colCount; c++) {
    if (preMergedCols && preMergedCols[c] !== null && preMergedCols[c] !== undefined) {
      outCols[c] = preMergedCols[c]!;
      continue;
    }
    let allF64 = totalRows > 0;
    let allStr = true;
    let allBool = totalRows > 0;

    for (let s = 0; s < numSlices; s++) {
      if (slices[s]!.rowCount === 0) continue;
      const col = slices[s]!.columns[c]!;
      if (col.kind !== "f64") allF64 = false;
      if (col.kind !== "str") allStr = false;
      if (col.kind !== "bool") allBool = false;
    }

    if (allF64) {
      if (numSlices === 1) {
        const col = slices[0]!.columns[c]!;
        const sCol = col as SerializedColumn;
        if (sCol.f64Sab) {
          const bLen = totalRows * 8;
          if (HAS_NODE_BUFFER && totalRows >= 1024) {
            const dstBuf = Buffer.allocUnsafeSlow(bLen);
            if ((dstBuf.byteOffset & 7) === 0 && dstBuf.buffer.byteLength === bLen) {
              Buffer.from(sCol.f64Sab, sCol.f64ByteOffset ?? 0, bLen).copy(dstBuf, 0);
              outCols[c] = new Float64Array(dstBuf.buffer, dstBuf.byteOffset, totalRows);
              continue;
            }
          }
          const out = new Float64Array(totalRows);
          if (HAS_NODE_BUFFER) {
            Buffer.from(sCol.f64Sab, sCol.f64ByteOffset ?? 0, bLen).copy(
              Buffer.from(out.buffer, out.byteOffset, out.byteLength)
            );
          } else {
            out.set(new Float64Array(sCol.f64Sab, sCol.f64ByteOffset ?? 0, sCol.f64Length));
          }
          outCols[c] = out;
        } else {
          outCols[c] = sCol.f64Buffer
            ? new Float64Array(sCol.f64Buffer, sCol.f64ByteOffset ?? 0, sCol.f64Length)
            : (col as PackedColumnResult).f64!;
        }
        continue;
      }
      if (HAS_NODE_BUFFER) {
        const bLen = totalRows * 8;
        const unsafeDst = totalRows >= 1024 ? Buffer.allocUnsafeSlow(bLen) : null;
        const useUnsafe =
          unsafeDst !== null &&
          (unsafeDst.byteOffset & 7) === 0 &&
          unsafeDst.buffer.byteLength === bLen;
        const merged = useUnsafe ? null : new Float64Array(totalRows);
        const dstBuf = useUnsafe
          ? unsafeDst
          : Buffer.from(merged!.buffer, merged!.byteOffset, merged!.byteLength);
        let byteOff = 0;
        for (let s = 0; s < numSlices; s++) {
          const rc = slices[s]!.rowCount;
          if (rc === 0) continue;
          const col = slices[s]!.columns[c]!;
          const sCol = col as SerializedColumn;
          const buf = sCol.f64Sab ?? sCol.f64Buffer;
          if (buf) {
            const cBytes = (sCol.f64Length ?? rc) * 8;
            Buffer.from(buf, sCol.f64ByteOffset ?? 0, cBytes).copy(dstBuf, byteOff);
            byteOff += cBytes;
          } else {
            const f64 = (col as PackedColumnResult).f64!;
            Buffer.from(f64.buffer, f64.byteOffset, f64.byteLength).copy(dstBuf, byteOff);
            byteOff += f64.byteLength;
          }
        }
        if (useUnsafe && byteOff < bLen) dstBuf.fill(0, byteOff, bLen);
        outCols[c] = useUnsafe
          ? new Float64Array(unsafeDst.buffer, unsafeDst.byteOffset, totalRows)
          : merged!;
      } else {
        const merged = new Float64Array(totalRows);
        let rowOff = 0;
        for (let s = 0; s < numSlices; s++) {
          const rc = slices[s]!.rowCount;
          if (rc === 0) continue;
          const col = slices[s]!.columns[c]!;
          const sCol = col as SerializedColumn;
          const buf = sCol.f64Sab ?? sCol.f64Buffer;
          const f64 = buf
            ? new Float64Array(buf, sCol.f64ByteOffset ?? 0, sCol.f64Length)
            : (col as PackedColumnResult).f64!;
          merged.set(f64, rowOff);
          rowOff += rc;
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
        const data =
          "dataBuffer" in col && col.dataBuffer
            ? new Uint8Array(col.dataBuffer, col.dataByteOffset ?? 0, col.dataLength)
            : (col as PackedColumnResult).data!;
        const offsets =
          "offsetsBuffer" in col && col.offsetsBuffer
            ? new Uint32Array(col.offsetsBuffer, col.offsetsByteOffset ?? 0, col.offsetsLength)
            : (col as PackedColumnResult).offsets!;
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
        const bits =
          "bitsBuffer" in col && col.bitsBuffer
            ? new Uint8Array(col.bitsBuffer, col.bitsByteOffset ?? 0, col.bitsLength)
            : (col as PackedColumnResult).bits!;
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
        const data =
          "dataBuffer" in col && col.dataBuffer
            ? new Uint8Array(col.dataBuffer, col.dataByteOffset ?? 0, col.dataLength)
            : (col as PackedColumnResult).data!;
        const offsets =
          "offsetsBuffer" in col && col.offsetsBuffer
            ? new Uint32Array(col.offsetsBuffer, col.offsetsByteOffset ?? 0, col.offsetsLength)
            : (col as PackedColumnResult).offsets!;
        chunks.push({ data, offsets, startRow, length: rc });
      } else if (col.kind === "bool") {
        const offsets = new Uint32Array(rc + 1);
        const buf = new Uint8Array(rc * 5);
        const bits =
          "bitsBuffer" in col && col.bitsBuffer
            ? new Uint8Array(col.bitsBuffer, col.bitsByteOffset ?? 0, col.bitsLength)
            : (col as PackedColumnResult).bits!;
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
        const sCol = col as SerializedColumn;
        const f64Buf = sCol.f64Sab ?? sCol.f64Buffer;
        const f64 = f64Buf
          ? new Float64Array(f64Buf, sCol.f64ByteOffset ?? 0, sCol.f64Length)
          : (col as PackedColumnResult).f64!;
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
  slices: ParseSliceResponse[],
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
      if (col.kind !== "f64" || !col.f64Sab) {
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
          const col = slices[s]!.columns[c]!;
          sabs.push(col.f64Sab!);
          offs.push(col.f64ByteOffset ?? 0);
          lens.push(col.f64Length ?? rc);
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
  let read = 0;
  while (read < len) {
    const n = fs.readSync(fd, buf, read, len - read, start + read);
    if (n <= 0) break;
    read += n;
  }
  return read === len ? buf : buf.subarray(0, read);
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

    // Fallback to inline core parse if header couldn't be safely split or has multi-line quotes
    if (headerInfo === null || headerInfo.hasMultilineQuotes) {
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
      if (!packed) {
        return coreParse(fullBytes, { ...options, layout: "columns" }) as unknown as ParallelColumnarResult;
      }
      const lineDelim = options?.newline || detectLineDelimiterBytes(headBytes);
      const cellDelim = options?.delimiter || detectCellDelimiterBytes(headBytes, lineDelim);
      if (headerInfo === null) {
        return coreParse(fullBytes, { ...options, layout: "columns" }) as unknown as ParallelColumnarResult;
      }
      const proj =
        options?.columns && headerInfo.headers
          ? createColumnProjection(headerInfo.headers, options.columns)
          : null;
      const outNames = proj ? proj.names : headerInfo.headers;
      const body = fullBytes.subarray(headerInfo.dataStart);
      const sliceRes = parseBytesPackedColumnar(
        body,
        cellDelim.charCodeAt(0),
        headerInfo.colCount,
        cast,
        proj ? proj.sourceIndices : null
      );
      return mergePackedSlices([sliceRes], outNames, packed);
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

    const avgRowBytes = estimateAvgRowBytes(headBytes, headerInfo.dataStart, headerInfo.colCount);

    // Decide worker count and work-stealing granularity:
    // - Below 2 MB (auto): inline fast path
    // - 2–24 MB (auto): cap at 10 P-core-friendly workers 1-to-1 (avoids E-core spillover & extra IPC/merge overhead)
    // - 24–96 MB (auto): 1-to-1 (caps at 11 on Bun >= 16-core systems to avoid JSC background thread E-core contention)
    // - >= 96 MB non-all-numeric (auto): 2x work-stealing tasks + zero-copy directF64
    const autoWorkers = options?.workers === "auto" || options?.workers === undefined;
    const sliceFloor = autoWorkers ? 256 * 1024 : MIN_SLICE_BYTES;
    const rawWorkers =
      maxWorkers <= 1 || bodySize < minParallelBytes
        ? 1
        : Math.min(maxWorkers, Math.max(1, Math.floor(bodySize / sliceFloor)));
    let effectiveWorkers = rawWorkers;
    if (autoWorkers) {
      if (bodySize < 24 * 1024 * 1024) {
        if (effectiveWorkers > 10) effectiveWorkers = 10;
      } else if (IS_BUN && effectiveWorkers >= 12) {
        effectiveWorkers = Math.max(10, effectiveWorkers - 1);
      }
    }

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

    const largeNumericOneToOne =
      cast &&
      bodySize >= 24 * 1024 * 1024 &&
      (sourceIndices === null || sourceIndices.length >= 2) &&
      isFirstDataRowAllNumeric(
        headBytes,
        headerInfo.dataStart,
        headerInfo.delimCode,
        headerInfo.colCount
      );
    const useWorkSteal =
      autoWorkers &&
      bodySize >= 96 * 1024 * 1024 &&
      effectiveWorkers >= 4 &&
      !largeNumericOneToOne;
    const targetTasks = useWorkSteal
      ? Math.min(32, effectiveWorkers * 2)
      : effectiveWorkers;

    // Compute newline-aligned byte slices and per-slice row estimates across `targetTasks`
    const slices: Array<[number, number]> = [];
    const sliceEstAvg: number[] = [avgRowBytes];
    let prev = headerInfo.dataStart;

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
        if (cut > prev && cut < totalSize) {
          slices.push([prev, cut]);
          const localAvg =
            fastRead - (nlIdx + 1) >= 256
              ? estimateAvgRowBytes(probeBuf.subarray(0, fastRead), nlIdx + 1, headerInfo.colCount)
              : avgRowBytes;
          sliceEstAvg.push(localAvg);
          prev = cut;
        }
      }
      fs.closeSync(openFd);
      openFd = null;
    } else {
      const bytes = sharedBytes!;
      for (let w = 1; w < targetTasks; w++) {
        const approx = headerInfo.dataStart + Math.floor((bodySize * w) / targetTasks);
        if (approx <= prev) continue;
        const nlIdx = bytes.indexOf(10, approx);
        if (nlIdx === -1 || nlIdx + 1 >= totalSize) continue;
        const cut = nlIdx + 1;
        if (cut > prev && cut < totalSize) {
          slices.push([prev, cut]);
          sliceEstAvg.push(estimateAvgRowBytes(bytes, cut, headerInfo.colCount));
          prev = cut;
        }
      }
    }
    if (prev < totalSize) {
      slices.push([prev, totalSize]);
    }

    // If input is an in-memory Uint8Array (not SharedArrayBuffer / file), copy once into a reusable SAB for zero-copy fan-out
    let acquiredReusableSAB = false;
    if (filePath === null && inputSAB === null && typeof SharedArrayBuffer !== "undefined") {
      if (!reusableInputSABInUse && totalSize <= MAX_CACHED_INPUT_SAB_BYTES) {
        if (reusableInputSAB === null || reusableInputSAB.byteLength < totalSize) {
          reusableInputSAB = new SharedArrayBuffer(totalSize);
        }
        reusableInputSABInUse = true;
        acquiredReusableSAB = true;
        inputSAB = reusableInputSAB;
      } else {
        inputSAB = new SharedArrayBuffer(totalSize);
      }
      if (HAS_NODE_BUFFER) {
        Buffer.from(sharedBytes!.buffer, sharedBytes!.byteOffset, totalSize).copy(
          Buffer.from(inputSAB, 0, totalSize)
        );
      } else {
        new Uint8Array(inputSAB, 0, totalSize).set(sharedBytes!);
      }
    }

    const poolCount = Math.min(effectiveWorkers, slices.length);
    const workers = getPool(poolCount);
    const idleMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
    const acquiredSabWorkers: PoolWorker[] = [];
    const oneToOne = slices.length <= poolCount;

    const dispatchSliceTask = (
      pw: PoolWorker,
      idx: number,
      allowF64Sab: boolean
    ): Promise<ParseSliceResponse> => {
      const [start, end] = slices[idx]!;
      const localAvg = sliceEstAvg[idx] ?? avgRowBytes;
      const estRows = Math.max(256, Math.ceil(((end - start) / localAvg) * 1.12));
      const id = nextReqId++;
      if (inputSAB !== null) {
        return dispatchWorker<ParseSliceResponse>(pw, {
          id,
          kind: "parse-slice",
          sab: inputSAB,
          start,
          end,
          delimCode: headerInfo.delimCode,
          colCount: headerInfo.colCount,
          cast,
          sourceIndices,
          estimatedRows: estRows,
          allowF64Sab,
        });
      }
      if (filePath !== null) {
        return dispatchWorker<ParseSliceResponse>(pw, {
          id,
          kind: "parse-slice",
          filePath,
          start,
          end,
          delimCode: headerInfo.delimCode,
          colCount: headerInfo.colCount,
          cast,
          sourceIndices,
          estimatedRows: estRows,
          allowF64Sab,
        });
      }
      const copy = sharedBytes!.slice(start, end);
      const ab = copy.buffer as ArrayBuffer;
      return dispatchWorker<ParseSliceResponse>(
        pw,
        {
          id,
          kind: "parse-slice",
          buffer: ab,
          start: 0,
          end: copy.byteLength,
          delimCode: headerInfo.delimCode,
          colCount: headerInfo.colCount,
          cast,
          sourceIndices,
          estimatedRows: estRows,
          allowF64Sab,
        },
        [ab]
      );
    };

    try {
      let results: ParseSliceResponse[];
      if (oneToOne) {
        const promises = slices.map((_, idx) => {
          const pw = workers[idx]!;
          let allowF64Sab = false;
          if (!pw.sabBusy) {
            pw.sabBusy = true;
            allowF64Sab = true;
            acquiredSabWorkers.push(pw);
          }
          return dispatchSliceTask(pw, idx, allowF64Sab);
        });
        results = await Promise.all(promises);
      } else {
        // Dynamic work-stealing queue: keeps reusableF64Sab disabled to prevent cross-task aliasing per worker
        results = new Array<ParseSliceResponse>(slices.length);
        let nextSliceIdx = 0;
        await Promise.all(
          workers.map(async (pw) => {
            while (true) {
              const idx = nextSliceIdx++;
              if (idx >= slices.length) break;
              throwIfAborted(options?.signal);
              results[idx] = await dispatchSliceTask(pw, idx, false);
            }
          })
        );
      }
      throwIfAborted(options?.signal);
      const outColCount = outNames !== null ? outNames.length : results[0]?.columns.length ?? 0;
      const preMerged = await mergeF64ColumnsParallel(
        results,
        outColCount,
        workers,
        options?.signal
      );
      throwIfAborted(options?.signal);
      return mergePackedSlices(results, outNames, packed, preMerged);
    } finally {
      for (let i = 0; i < acquiredSabWorkers.length; i++) {
        acquiredSabWorkers[i]!.sabBusy = false;
      }
      if (acquiredReusableSAB) reusableInputSABInUse = false;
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
