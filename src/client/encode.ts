import { extractObjectKeys } from "../encode-fields";
import {
  type EncodeRangeSession,
  createEncodeSession,
  DEFAULT_SERIALIZE,
  isColumnarInput,
  resolveEncodeOptions,
  extractColumnarLayout,
  createColumnarEncodeSession,
} from "../stringify";
import type { CSVOptions, ResolvedEncodeOptions } from "../types";
import {
  MAX_POOL_SIZE,
  usingBundledWorkers,
  activeStreams,
  poolIsIdle,
  scheduleIdleTerminate,
  pendingRequests,
  createAbortError,
  terminateWorker,
  allocateRequestId,
  throwIfAborted,
  mainThreadUtf8Encoder,
  yieldMacrotask,
  extractCoreOptions,
  workersAvailable,
  DEFAULT_IDLE_TIMEOUT_MS,
  resolveWorkerUrl,
  getOrCreateWorkerPool,
} from "./pool";
import type {
  ClientCSVOptions,
  ClientCSVEncodeProgress,
  ClientCSVEncodeRow,
  ClientCSVEncodeInput,
} from "./types";
import type { EncodePayload, ClientToWorkerMessage, EncodeColumnSlice } from "./worker";

const ENCODE_INLINE_ROWS = 1000;
const ENCODE_SLICE_ROWS = 1000;
const ENCODE_AUTO_WORKER_ROWS = 4000;
const ENCODE_AUTO_WORKER_BYTES = 512 * 1024;
const ENCODE_WORKER_CHUNK_ROWS = 2000;
const ENCODE_INITIAL_CHUNK_ROWS = 3000;
const ENCODE_MIN_CHUNK_ROWS = 500;
const ENCODE_MAX_CHUNK_ROWS = 8000;
const ENCODE_WORKER_MAX_CHUNK_ROWS = 3000;
const ENCODE_NUMERIC_SLICE_BYTES = 512 * 1024;
const ENCODE_ADAPTIVE_TARGET_MS = 4.0;
const ENCODE_FRAME_BUDGET_MS = 8.0;
let nextEncodeConfigId = 1;

function getEncodePoolSize(batches: number): number {
  const hw = globalThis.navigator?.hardwareConcurrency ?? 4;
  // Reserve 1 core for the main thread (structured-clone dispatch) and compositor on low-core devices.
  return Math.max(1, Math.min(MAX_POOL_SIZE, hw - 1, batches));
}

type EncodePart = Blob | ArrayBuffer;

interface EncodeOutput {
  blobResult: boolean;
  write(part: EncodePart, index: number): void;
}

// Always include the last row. An evenly spaced integer stride can otherwise miss it.
function sampleRows(len: number): number[] {
  if (len <= 5) return Array.from({ length: len }, (_, i) => i);
  const step = Math.floor((len - 1) / 4);
  return [0, step, 2 * step, 3 * step, len - 1];
}

function progress(completedRows: number, encodedBytes: number, totalRows?: number): ClientCSVEncodeProgress {
  return totalRows === undefined
    ? { completedRows, encodedBytes }
    : { completedRows, encodedBytes, totalRows, ratio: completedRows / totalRows };
}

function reportChunks(onProgress: ClientCSVOptions["onProgress"], totalRows?: number) {
  if (!onProgress) return;
  let rows = 0;
  let bytes = 0;
  return (count: number, part: EncodePart) => {
    rows += count;
    bytes += part instanceof Blob ? part.size : part.byteLength;
    onProgress(progress(rows, bytes, totalRows));
  };
}

// Sampling an accessor would change the value later observed by the encoder.
function sampleDataProperty(row: object, key: PropertyKey): unknown {
  try {
    return Object.getOwnPropertyDescriptor(row, key)?.value;
  } catch {
    return undefined;
  }
}

function sampleBytes(value: unknown): number {
  return typeof value === "string" ? value.length + 3 : 8;
}

function estimateEncodeByteSize(data: readonly unknown[], keys?: readonly string[], columnRows?: number): number {
  const len = columnRows ?? data.length;
  const samples = sampleRows(len);
  let total = 0;
  if (columnRows !== undefined) {
    for (const column of data as readonly (Float64Array | readonly unknown[])[]) {
      if (column instanceof Float64Array) total += 8 * samples.length;
      else for (const r of samples) total += sampleBytes(column[r]);
    }
  } else {
    for (const r of samples) {
      const row = data[r];
      if (row === null || typeof row !== "object") continue;
      const fields = Array.isArray(row) ? Array.prototype.keys.call(row) : keys ?? Object.keys(row);
      for (const key of fields) total += sampleBytes(sampleDataProperty(row, key));
    }
  }
  return Math.ceil(total / samples.length * len);
}

// A leading low surrogate can pair with the preceding row's final code unit.
// Splitting just after it makes the two chunks independently UTF-8 encodable.
function splitEncodeLineDelimiter(nl: string) {
  return /^[\uDC00-\uDFFF]/.test(nl)
    ? { prefix: nl.slice(1), suffix: nl[0]! }
    : { prefix: nl, suffix: "" };
}

interface BatchSchema {
  keys?: readonly string[];
  colMap?: readonly number[];
  tags?: string;
  stride?: number;
}

interface EncodeBatch {
  schema: BatchSchema;
  payload: EncodePayload;
}

type PostEncodeSlice = (batch: EncodeBatch, last: boolean, transfer?: Transferable[]) => void;

/** One completion promise covers dispatch, all worker replies, and the ordered Blob. */
function runWorkerEncode(
  workers: Worker[],
  options: CSVOptions,
  output: EncodeOutput,
  totalRows: number | undefined,
  signal: AbortSignal | undefined,
  onProgress: ClientCSVOptions["onProgress"],
  produce: (post: PostEncodeSlice, checkActive: () => void) => Promise<void>,
): Promise<void> {
  return new Promise((resolve, reject) => {
    const nl = options.newline || "\r\n";
    const { prefix, suffix } = splitEncodeLineDelimiter(nl);
    const waiting = new Set<number>();
    const bundled = usingBundledWorkers(workers) && !suffix;
    let previousSchema: BatchSchema | undefined;
    let configId = 0;
    const workerConfigIds: number[] = [];
    let sent = 0;
    const report = reportChunks(onProgress, totalRows);
    let endOfInput = false;
    let stopped = false;
    let failure: unknown;

    const release = () => {
      stopped = true;
      signal?.removeEventListener("abort", abort);
      activeStreams.delete(fail);
      scheduleIdleTerminate();
    };
    const fail = (error: unknown) => {
      if (stopped) return;
      failure = error;
      for (const id of waiting) pendingRequests.delete(id);
      release();
      reject(error);
    };
    const abort = () => {
      fail(createAbortError(signal));
      if (poolIsIdle()) terminateWorker();
    };
    const checkActive = () => {
      if (stopped) throw failure;
    };
    const finish = () => {
      if (stopped || !endOfInput || waiting.size) return;
      release();
      resolve();
    };

    const post: PostEncodeSlice = ({ schema, payload }, last, transfer) => {
      checkActive();
      const id = allocateRequestId();
      const index = sent++;
      const count = "data" in payload ? payload.data.length : payload.rowCount;
      waiting.add(id);
      pendingRequests.set(id, {
        reject: fail,
        receive(reply) {
          if (reply.type !== "encode-result") return;
          pendingRequests.delete(id);
          waiting.delete(id);
          const part = "blob" in reply ? reply.blob : reply.buffer;
          if (!(part instanceof Blob || part instanceof ArrayBuffer)) {
            fail(new TypeError("Expected a Blob or ArrayBuffer from the CSV encode worker"));
            return;
          }
          try {
            output.write(part, index);
            report?.(count, part);
          } catch (err) {
            fail(err);
            return;
          }
          finish();
        },
      });
      const message = payload as Extract<ClientToWorkerMessage, EncodePayload>;
      message.id = id;
      message.prefixNewline = message.omitHeader = index > 0;
      message.blobResult = output.blobResult;
      const workerIdx = index % workers.length;
      const worker = workers[workerIdx]!;

      if (bundled && schema !== previousSchema) {
        previousSchema = schema;
        configId = nextEncodeConfigId++;
      }
      // Custom workers get a self-contained request. Bundled workers reuse the schema.
      if (bundled) message.configId = configId;
      if (!bundled || workerConfigIds[workerIdx] !== configId) {
        Object.assign(message, schema);
        message.options = options;
        if (suffix) message.boundary = { prefix: index > 0 ? prefix : "", suffix: last ? "" : suffix };
        workerConfigIds[workerIdx] = configId;
      }
      worker.postMessage(message, transfer ?? []);
    };

    // A slow iterable can have no outstanding requests between batches.
    activeStreams.add(fail);
    signal?.addEventListener("abort", abort, { once: true });
    if (signal?.aborted) {
      abort();
      return;
    }
    produce(post, checkActive).then(() => {
      endOfInput = true;
      finish();
    }, fail);
  });
}

function sliceEncodeColumn(
  column: Float64Array | readonly unknown[],
  start: number,
  end: number,
  transfer: Transferable[],
  packColumns: boolean
): EncodeColumnSlice {
  if (column instanceof Float64Array) {
    const slice = column.slice(start, end);
    const numbers = slice.buffer === column.buffer ? new Float64Array(slice) : slice;
    transfer.push(numbers.buffer);
    return numbers;
  }
  const values = column.slice(start, end);
  if (
    !packColumns || values.length < 128 || Object.getPrototypeOf(column) !== Array.prototype ||
    Object.hasOwn(column, "slice") || Object.hasOwn(column, "constructor")
  ) return values;
  if (typeof values[0] === "number") {
    const numbers = new Float64Array(values.length);
    for (let i = 0; i < values.length; i++) {
      const v = values[i];
      if (typeof v !== "number") return values;
      numbers[i] = v;
    }
    transfer.push(numbers.buffer);
    return numbers;
  }
  if (typeof values[0] !== "string") return values;
  // UTF-16 lengths preserve cell boundaries, even between two unpaired surrogates.
  const lengths = new Uint8Array(values.length);
  for (let i = 0; i < values.length; i++) {
    const text = values[i];
    if (typeof text !== "string" || text.length > 255) return values;
    lengths[i] = text.length;
  }
  transfer.push(lengths.buffer);
  return { text: values.join(""), lengths };
}

async function encodeSessionOnMainThread(
  session: EncodeRangeSession,
  output: EncodeOutput,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void,
): Promise<void> {
  throwIfAborted(signal);
  const len = session.totalRows;
  if (len === 0) return;
  const { prefix, suffix } = splitEncodeLineDelimiter(session.lineDelimiter);
  let partIdx = 0;
  const report = reportChunks(onProgress, len);
  await postEncodeRanges(len, ENCODE_MAX_CHUNK_ROWS, () => throwIfAborted(signal), (start, end) => {
    const chunk = session.encodeRange(start, end, start === 0);
    const text = (start > 0 ? prefix : "") + chunk + (end < len ? suffix : "");
    const part = output.blobResult && len <= ENCODE_INLINE_ROWS
      ? new Blob([text]) : mainThreadUtf8Encoder.encode(text).buffer;
    output.write(part, partIdx++);
    report?.(end - start, part);
  }, ENCODE_SLICE_ROWS);
}

async function postEncodeRanges(
  len: number,
  maxRows: number,
  checkActive: () => void,
  postRange: (start: number, end: number) => void,
  initialRows = ENCODE_INITIAL_CHUNK_ROWS,
  targetMs = ENCODE_ADAPTIVE_TARGET_MS
): Promise<void> {
  const minRows = Math.min(maxRows, ENCODE_MIN_CHUNK_ROWS);
  const clampRows = (count: number) => Math.max(minRows, Math.min(maxRows, count));
  let chunkRows = clampRows(initialRows);
  let rowsPerMs = 0;
  let sliceStart = performance.now();
  for (let start = 0; start < len; ) {
    const end = Math.min(start + chunkRows, len);
    const before = performance.now();
    postRange(start, end);
    const now = performance.now();
    const rate = (end - start) / Math.max(0.1, now - before);
    rowsPerMs = rowsPerMs === 0 ? rate : 0.7 * rowsPerMs + 0.3 * rate;
    chunkRows = clampRows(Math.round(rowsPerMs * targetMs));
    start = end;
    if (start < len && now - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
      await yieldMacrotask();
      checkActive();
      sliceStart = performance.now();
    }
  }
}

type EncodeScratchColumn = unknown[] | Float64Array;
type EncodeRowBatch = (
  rows: readonly ClientCSVEncodeRow[], start: number, end: number
) => EncodeBatch;

function encodeCellPrimitive(value: unknown): unknown {
  // Convert objects before structured clone can reject them or discard their prototype.
  const type = typeof value;
  return value != null && type !== "boolean" && type !== "number" && type !== "string" ? String(value) : value;
}

function promoteEncodeColumn(column: EncodeScratchColumn, index: number, value: unknown): unknown[] {
  const mixed = column instanceof Float64Array ? Array.from(column.subarray(0, index)) : column;
  mixed[index] = encodeCellPrimitive(value);
  return mixed;
}

function sampleColumnTags(
  rowCount: number,
  width: number,
  read: (column: number, row: number) => unknown,
  knownTag?: (column: number) => string
): string {
  const samples = sampleRows(rowCount);
  let tags = "";
  for (let c = 0; c < width; c++) {
    let tag = knownTag?.(c) ?? "";
    if (!tag) {
      let quoted = false;
      for (const row of samples) {
        const value = read(c, row);
        const kind = typeof value === "string" ? "s" : typeof value === "number" ? "n" : typeof value === "boolean" ? "b" : "x";
        if (kind === "x" || (tag && kind !== tag)) {
          tag = "x";
          break;
        }
        tag = kind;
        if (typeof value === "string" && value.includes('"')) quoted = true;
      }
      if (tag === "s" && quoted) tag = "q";
    }
    tags += tag;
  }
  return tags;
}

function createEncodeRowBatch(
  rows: readonly ClientCSVEncodeRow[],
  header: ResolvedEncodeOptions["header"],
  maxRows: number,
  project: boolean,
  materialized = false
): EncodeRowBatch {
  const sample = rows[0]!;
  const keys = extractObjectKeys(sample, header) ?? undefined;
  const schema = { keys };
  const cloneRows: EncodeRowBatch = (rows, start, end) => ({
    schema,
    payload: { type: "encode", data: start === 0 && end === rows.length ? rows : rows.slice(start, end) },
  });
  const width = keys?.length ?? (Array.isArray(sample) ? sample.length : undefined);
  if (!project || width === undefined) return cloneRows;

  // The array header labels have no bearing on the width of an array row.
  const tags = materialized ? sampleColumnTags(rows.length, width, (c, r) => {
    const row = rows[r]!;
    if (keys) return sampleDataProperty(row, keys[c]!);
    return Array.isArray(row) && row.length === width ? row[c] : undefined;
  }) : "";
  const fields = keys ?? Array.from({ length: width }, (_, index) => index);
  const projectBatch = createProjectedEncodeBatch(sample, fields, keys, maxRows, tags, materialized ? rows : undefined);
  return (rows, start, end) => {
    if (!keys) {
      for (let r = start; r < end; r++) {
        const row = rows[r];
        if (!Array.isArray(row) || row.length !== width) {
          // Core chooses array mode once from the first input row and preserves each row's width.
          const data = rows.slice(start, end).map(row => {
            const source = row as readonly unknown[];
            if (source.length === 0) return [];
            const cells = [encodeCellPrimitive(source[0])];
            for (let c = 1; c < source.length; c++) cells.push(encodeCellPrimitive(source[c]));
            return cells;
          });
          return { schema, payload: { type: "encode", data } };
        }
      }
    }
    return projectBatch(rows, start, end);
  };
}

function createProjectedEncodeBatch(
  sample: ClientCSVEncodeRow,
  fields: readonly (string | number)[],
  keys: readonly string[] | undefined,
  maxRows: number,
  tags: string,
  allRows?: readonly ClientCSVEncodeRow[]
): EncodeRowBatch {
  const width = fields.length;
  const names = keys ?? [];
  const genericSchema = { keys: names, tags: tags || undefined };
  const generic: EncodeRowBatch = (rows, start, end) => {
    const columns = fields.map(() => [] as unknown[]);
    for (let r = start; r < end; r++) {
      const row = rows[r] as Record<string, unknown>;
      for (let c = 0; c < width; c++) columns[c]!.push(encodeCellPrimitive(row[fields[c]!]));
    }
    return { schema: genericSchema, payload: { type: "encode-columnar", columns, rowCount: end - start } };
  };
  if (!width || width > 64) return generic;

  // A descriptor probe must never read a getter. Numeric columns use typed arrays
  // until an actual cell requires another type.
  const last = (allRows?.length ?? 0) - 1;
  const probes = last >= 3
    ? [1, 2, 3, Math.min(last, 17), Math.min(last, 200), ...[0.25, 0.5, 0.75].map(n => Math.floor((last + 1) * n)), last]
    : [];
  const firstNumeric = fields.map(key => typeof sampleDataProperty(sample, key) === "number");
  const sampledNumeric = fields.map((key, c) => tags[c] === "n" && firstNumeric[c] &&
    probes.every(i => typeof sampleDataProperty(allRows![i]!, key) === "number"));
  const flat = tags.length === width && sampledNumeric.filter(number => !number).length >= 2;
  const numeric = flat ? sampledNumeric : firstNumeric;
  const reads = fields.map((key, c) => `const v${c} = row[${JSON.stringify(key)}];`).join("\n");
  const columns: EncodeScratchColumn[] = [];
  let stride = 0;
  const colMap = numeric.map(number => {
    if (flat && !number) return -1 - stride++;
    columns.push(number ? new Float64Array(maxRows) : []);
    return columns.length - 1;
  });
  const cells = flat ? new Array<unknown>(maxRows * stride).fill("") : [];
  const load = columns.map((_, i) => `let c${i} = columns[${i}];`).join("\n");
  const writes = colMap.map((index, c) => {
    const value = `v${c}`;
    if (numeric[c]) {
      return `if (typeof ${value} === "number") c${index}[i] = ${value}; else c${index} = columns[${index}] = promote(c${index}, i, ${value});`;
    }
    const dest = flat ? `cells[si + ${-1 - index}]` : `c${index}[i]`;
    return `${dest} = typeof ${value} === "string" ? ${value} : primitive(${value});`;
  }).join("\n");
  let write: (rows: readonly ClientCSVEncodeRow[], start: number, end: number) => void;
  try {
    // Each writer owns its scratch columns. Only promotion changes a column reference.
    write = new Function("columns", "cells", "primitive", "promote", `
      ${load}
      return function(rows, start, end) {
        for (let r = start, i = 0, si = 0; r < end; r++, i++, si += ${stride}) {
          const row = rows[r];
          ${reads}
          ${writes}
        }
      };`)(columns, cells, encodeCellPrimitive, promoteEncodeColumn);
  } catch {
    return generic;
  }

  const schema = flat ? { ...genericSchema, colMap, stride } : genericSchema;
  return (rows, start, end) => {
    write(rows, start, end);
    const rowCount = end - start;
    const slices = columns.map(column => {
      if (column instanceof Float64Array) return column.subarray(0, rowCount);
      column.length = rowCount;
      return column;
    });
    return flat
      ? { schema, payload: { type: "encode-flat", numCols: slices,
          cells: rowCount === maxRows ? cells : cells.slice(0, rowCount * stride), rowCount } }
      : { schema, payload: { type: "encode-columnar", columns: slices, rowCount } };
  };
}

function postRowRanges(
  data: readonly ClientCSVEncodeRow[], header: ResolvedEncodeOptions["header"], project: boolean,
  workers: number, post: PostEncodeSlice, check: () => void
): Promise<void> {
  const len = data.length;
  const maxRows = Math.max(
    ENCODE_MIN_CHUNK_ROWS,
    Math.min(ENCODE_WORKER_MAX_CHUNK_ROWS, Math.ceil(len / (workers * 4)))
  );
  // Core samples selected cells before it encodes materialized rows. Preserve those reads for getters.
  const batch = createEncodeRowBatch(data, header, maxRows, project, true);
  return postEncodeRanges(len, maxRows, check, (start, end) => {
    post(batch(data, start, end), end === len);
  }, maxRows, 16);
}

function postColumnRanges(
  { columns, keys, rowCount }: ReturnType<typeof extractColumnarLayout>,
  workers: number, packColumns: boolean, hasCasts: boolean, post: PostEncodeSlice, check: () => void
): Promise<void> {
  const isNumeric = columns.every(col => col instanceof Float64Array);
  const bytesPerRow = Float64Array.BYTES_PER_ELEMENT * columns.length;
  const maxRows = isNumeric
    ? Math.max(1, Math.min(Math.ceil(rowCount / workers), Math.floor(ENCODE_NUMERIC_SLICE_BYTES / bytesPerRow)))
    : Math.max(ENCODE_MIN_CHUNK_ROWS, Math.min(ENCODE_MAX_CHUNK_ROWS, Math.ceil(rowCount / (workers * 4))));
  let columnarTags: string | undefined;
  if (packColumns && !hasCasts && columns.length > 0 && columns.length <= 64) {
    columnarTags = sampleColumnTags(rowCount, columns.length, (c, r) => columns[c]![r], c => {
      const col = columns[c]!;
      if (col.length < rowCount) return "x";
      return col instanceof Float64Array && ArrayBuffer.isView(col) ? "f" : "";
    });
  }
  const schema = { keys, tags: columnarTags };
  return postEncodeRanges(
    rowCount, maxRows, check,
    (start, end) => {
      const transfer: Transferable[] = [];
      const sliced = columns.map(col => sliceEncodeColumn(col, start, end, transfer, packColumns));
      post(
        { schema, payload: { type: "encode-columnar", columns: sliced, rowCount: end - start } },
        end === rowCount,
        transfer
      );
    },
    isNumeric ? maxRows : ENCODE_INITIAL_CHUNK_ROWS
  );
}

async function forEachEncodeBatch(
  input: Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
  size: number,
  carryRow: boolean,
  check: () => void,
  emit: (batch: ClientCSVEncodeRow[], length: number, last: boolean) => void
): Promise<void> {
  const batch: ClientCSVEncodeRow[] = [];
  let sliceStart = performance.now();
  const length = carryRow ? size - 1 : size;
  const add = (row: ClientCSVEncodeRow): boolean => {
    check();
    batch.push(row);
    if (batch.length < size) return false;
    // A leading low surrogate in the separator must stay with the preceding row.
    emit(batch, length, false);
    if (carryRow) batch[0] = batch[length]!;
    batch.length = size - length;
    return performance.now() - sliceStart >= ENCODE_FRAME_BUDGET_MS;
  };
  const yieldTurn = async () => {
    await yieldMacrotask();
    check();
    sliceStart = performance.now();
  };
  if (typeof (input as AsyncIterable<ClientCSVEncodeRow>)[Symbol.asyncIterator] === "function") {
    for await (const row of input) if (add(row)) await yieldTurn();
  } else {
    for (const row of input as Iterable<ClientCSVEncodeRow>) if (add(row)) await yieldTurn();
  }
  if (batch.length) emit(batch, batch.length, true);
}

async function encodeIterableOnMainThread(
  input: Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
  resolvedOpts: ResolvedEncodeOptions,
  output: EncodeOutput,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void
): Promise<void> {
  throwIfAborted(signal);
  const { prefix, suffix } = splitEncodeLineDelimiter(resolvedOpts.lineDelimiter);
  const parts: ArrayBuffer[] = [];
  let objectKeys: string[] | null | undefined;
  const report = reportChunks(onProgress);

  await forEachEncodeBatch(input, ENCODE_SLICE_ROWS, !!suffix, () => throwIfAborted(signal), (batch, length, last) => {
    const isFirstBatch = parts.length === 0;
    if (isFirstBatch) objectKeys = extractObjectKeys(batch[0], resolvedOpts.header);
    const session = createEncodeSession(batch, resolvedOpts, DEFAULT_SERIALIZE, objectKeys);
    const chunk = session.encodeRange(0, length, isFirstBatch);
    const text = (isFirstBatch ? "" : prefix) + chunk + (last ? "" : suffix);
    const buf = mainThreadUtf8Encoder.encode(text).buffer;
    parts.push(buf);
    report?.(length, buf);
  });
  output.write(new Blob(parts), 0);
}

async function encode(
  data: ClientCSVEncodeInput,
  options: ClientCSVOptions | undefined,
  output: EncodeOutput
): Promise<void> {
  const signal = options?.signal;
  const onProgress = options?.onProgress;
  throwIfAborted(signal);

  const isArray = Array.isArray(data);
  const isColumnar = !isArray && isColumnarInput(data);
  if (!isArray && !isColumnar &&
      (data == null || typeof data !== "object" ||
        (typeof (data as AsyncIterable<ClientCSVEncodeRow>)[Symbol.asyncIterator] !== "function" &&
         typeof (data as Iterable<ClientCSVEncodeRow>)[Symbol.iterator] !== "function"))) {
    throw new Error("Incompatible format!");
  }

  const coreOptions = extractCoreOptions(options);
  const resolvedOpts = resolveEncodeOptions(data, coreOptions);

  const columnarLayout = isColumnar ? extractColumnarLayout(data, resolvedOpts.header) : null;
  const rowCount = isArray ? data.length : columnarLayout?.rowCount;
  if (rowCount === 0) return;

  const mode = options?.worker ?? "auto";
  let useWorker = workersAvailable(mode, options?.cast);
  if (useWorker && mode !== true && !(mode === "auto" && (rowCount ?? 0) >= ENCODE_AUTO_WORKER_ROWS)) {
    const threshold = typeof mode === "number" ? mode : ENCODE_AUTO_WORKER_BYTES;
    if (isArray) {
      const keys = mode === "auto" ? extractObjectKeys(data[0], resolvedOpts.header) : null;
      useWorker = estimateEncodeByteSize(data, keys ?? undefined) >= threshold;
    } else if (columnarLayout) {
      useWorker = estimateEncodeByteSize(columnarLayout.columns, undefined, columnarLayout.rowCount) >= threshold;
    }
  }

  if (useWorker) {
    const idleTimeoutMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
    const workerUrl = resolveWorkerUrl(options?.workerUrl);
    const batches = rowCount === undefined ? MAX_POOL_SIZE :
      Math.ceil(rowCount / (isArray ? ENCODE_WORKER_CHUNK_ROWS : ENCODE_INITIAL_CHUNK_ROWS));
    const targetWorkers = getEncodePoolSize(batches);

    let workers: Worker[];
    try {
      workers = getOrCreateWorkerPool(workerUrl, idleTimeoutMs, targetWorkers);
    } catch (err) {
      if (mode === true) throw err;
      workers = [];
    }

    if (workers.length) {
      const bundled = usingBundledWorkers(workers);
      const hasCasts = Array.isArray(resolvedOpts.cast);
      const project = mode === "auto" && !hasCasts && bundled;
      return runWorkerEncode(workers, { ...coreOptions, header: resolvedOpts.header }, output, rowCount, signal, onProgress, async (post, check) => {
        if (columnarLayout) return postColumnRanges(columnarLayout, workers.length, bundled, hasCasts, post, check);
        if (isArray) return postRowRanges(data, resolvedOpts.header, project, workers.length, post, check);
        const { suffix } = splitEncodeLineDelimiter(resolvedOpts.lineDelimiter);
        let encodeBatch: EncodeRowBatch | undefined;
        await forEachEncodeBatch(data as Iterable<ClientCSVEncodeRow>, ENCODE_WORKER_CHUNK_ROWS, !!suffix, check, (batch, length, last) => {
          encodeBatch ??= createEncodeRowBatch(batch, resolvedOpts.header, ENCODE_WORKER_CHUNK_ROWS, project);
          post(encodeBatch(batch, 0, length), last);
        });
      });
    }
  }

  if (!columnarLayout && !isArray) {
    return encodeIterableOnMainThread(data as Iterable<ClientCSVEncodeRow>, resolvedOpts, output, signal, onProgress);
  }
  const session = columnarLayout
    ? createColumnarEncodeSession(columnarLayout.columns, columnarLayout.keys, columnarLayout.rowCount, resolvedOpts)
    : createEncodeSession(data as ClientCSVEncodeRow[], resolvedOpts);
  if (!columnarLayout || output.blobResult) return encodeSessionOnMainThread(session, output, signal, onProgress);

  // The inline columnar stream delivers one completed chunk.
  const parts: EncodePart[] = [];
  await encodeSessionOnMainThread(session, collectParts(parts), signal, onProgress);
  output.write(new Blob(parts), 0);
}

function collectParts(parts: EncodePart[]): EncodeOutput {
  return { blobResult: true, write(part, index) { parts[index] = part; } };
}

async function encodeBuffer(data: ClientCSVEncodeInput, options?: ClientCSVOptions): Promise<ArrayBuffer> {
  const parts: EncodePart[] = [];
  await encode(data, options, collectParts(parts));
  return new Blob(parts).arrayBuffer();
}

// Avoid V8->Blink WebIDL crossing for small pure-ASCII inline payloads.
function encodeUTF8Inline(text: string): Uint8Array {
  const len = text.length;
  if (len === 0) return new Uint8Array(0);
  if (len <= 65536) {
    const out = new Uint8Array(len);
    for (let i = 0; i < len; i++) {
      const c = text.charCodeAt(i);
      if (c >= 0x80) return mainThreadUtf8Encoder.encode(text);
      out[i] = c;
    }
    return out;
  }
  return mainThreadUtf8Encoder.encode(text);
}

function tryEncodeInlineArrayText(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): { text: string; len: number } | null {
  if (!Array.isArray(data) || data.length > ENCODE_INLINE_ROWS) return null;
  const mode = options?.worker ?? "auto";
  if (mode === true) return null;
  throwIfAborted(options?.signal);
  const len = data.length;
  if (len === 0) return { text: "", len: 0 };

  const resolvedOpts = resolveEncodeOptions(data, options);
  const keys = extractObjectKeys(data[0], resolvedOpts.header);
  if (workersAvailable(mode, options?.cast) &&
      estimateEncodeByteSize(data, keys ?? undefined) >= (typeof mode === "number" ? mode : ENCODE_AUTO_WORKER_BYTES)) {
    return null;
  }

  const session = createEncodeSession(data, resolvedOpts, DEFAULT_SERIALIZE, keys);
  const text = session.encodeRange(0, len, true);
  return { text, len };
}

export async function stringify(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): Promise<string> {
  const inline = tryEncodeInlineArrayText(data, options);
  if (inline !== null) {
    if (options?.onProgress && inline.len > 0) {
      options.onProgress(progress(inline.len, mainThreadUtf8Encoder.encode(inline.text).byteLength, inline.len));
    }
    return inline.text;
  }
  return new TextDecoder("utf-8", { ignoreBOM: true }).decode(await encodeBuffer(data, options));
}

export async function bytes(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): Promise<Uint8Array> {
  const inline = tryEncodeInlineArrayText(data, options);
  if (inline !== null) {
    const encoded = inline.text.length > 0 ? encodeUTF8Inline(inline.text) : new Uint8Array(0);
    if (options?.onProgress && inline.len > 0) {
      options.onProgress(progress(inline.len, encoded.byteLength, inline.len));
    }
    return encoded;
  }
  return new Uint8Array(await encodeBuffer(data, options));
}

export function streamEncodeBytes(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): AsyncIterableIterator<Uint8Array> {
  if (
    Array.isArray(data) &&
    data.length <= ENCODE_INLINE_ROWS &&
    (options?.worker ?? "auto") !== true &&
    !options?.signal?.aborted
  ) {
    let inline: { text: string; len: number } | null;
    try {
      inline = tryEncodeInlineArrayText(data, options);
    } catch (err) {
      let thrown = false;
      const errIter: AsyncIterableIterator<Uint8Array> = {
        [Symbol.asyncIterator]() {
          return errIter;
        },
        next() {
          if (!thrown) {
            thrown = true;
            return Promise.reject(err);
          }
          return Promise.resolve({ value: undefined, done: true });
        },
        return() {
          thrown = true;
          return Promise.resolve({ value: undefined, done: true });
        },
      };
      return errIter;
    }
    if (inline !== null) {
      let emitted = false;
      const encoded =
        inline.text.length > 0 ? encodeUTF8Inline(inline.text) : null;
      if (options?.onProgress && inline.len > 0) {
        options.onProgress(progress(inline.len, encoded ? encoded.byteLength : 0, inline.len));
      }
      const iter: AsyncIterableIterator<Uint8Array> = {
        [Symbol.asyncIterator]() {
          return iter;
        },
        next() {
          if (!emitted && encoded !== null) {
            emitted = true;
            return Promise.resolve({ value: encoded, done: false });
          }
          emitted = true;
          return Promise.resolve({ value: undefined, done: true });
        },
        return() {
          emitted = true;
          return Promise.resolve({ value: undefined, done: true });
        },
      };
      return iter;
    }
  }
  return streamEncodeBytesSlow(data, options);
}

async function* streamEncodeBytesSlow(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): AsyncIterableIterator<Uint8Array> {
  const ready = new Map<number, EncodePart>();
  let nextIndex = 0;
  let done = false;
  let failure: unknown;
  let hasFailure = false;
  let wake: (() => void) | null = null;

  const notify = () => {
    const fn = wake;
    wake = null;
    fn?.();
  };

  const completion = encode(data, options, {
    blobResult: false,
    write(part, index) {
      ready.set(index, part);
      if (index === nextIndex) notify();
    },
  }).then(
    () => {
      done = true;
      notify();
    },
    (err) => {
      failure = err;
      hasFailure = true;
      done = true;
      notify();
    }
  );
  completion.catch(() => {});

  for (;;) {
    while (ready.has(nextIndex)) {
      const part = ready.get(nextIndex)!;
      const chunk = new Uint8Array(part instanceof Blob ? await part.arrayBuffer() : part);
      ready.delete(nextIndex++);
      if (chunk.byteLength > 0) yield chunk;
    }
    if (hasFailure) throw failure;
    if (done) {
      if (ready.size > 0) {
        const remaining = [...ready.keys()].sort((a, b) => a - b);
        for (const k of remaining) {
          const part = ready.get(k)!;
          const chunk = new Uint8Array(part instanceof Blob ? await part.arrayBuffer() : part);
          ready.delete(k);
          if (chunk.byteLength > 0) yield chunk;
        }
      }
      return;
    }
    await new Promise<void>((resolve) => {
      wake = resolve;
    });
  }
}
