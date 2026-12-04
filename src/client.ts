import { CSV } from "./index";
import { createStringStreamState, parseStringChunk } from "./parser-string";
import { parseBytesJS, skipRowsBytes } from "./parser-bytes";
import { getWASMSIMDScanner, WASM_CROSSOVER_BYTES } from "./wasm-simd";
import { createObjectRowBuilder } from "./row-builder";
import { detectCellDelimiterBytes, detectLineDelimiterBytes } from "./detect";
import {
  createColumnarEncodeSession,
  createEncodeSession,
  DEFAULT_SERIALIZE,
  extractColumnarLayout,
  isColumnarInput,
  type CSVColumnarEncodeInput,
} from "./encoder";
import type {
  ClientToWorkerMessage,
  ColumnPart,
  PackedRows,
  EncodeColumnSlice,
  EncodePayload,
  WorkerToClientMessage,
} from "./client-worker";
import type {
  CSVCastOption,
  CSVColumnData,
  CSVColumnarResult,
  CSVOptions,
  ResolvedEncodeOptions,
} from "./types";

export type ClientCSVInput = File | Blob | Uint8Array | string;
export type ClientCSVEncodeRow = readonly unknown[] | Record<string, unknown>;
export type ClientCSVEncodeInput =
  | readonly ClientCSVEncodeRow[]
  | CSVColumnarEncodeInput
  | Iterable<ClientCSVEncodeRow>
  | AsyncIterable<ClientCSVEncodeRow>;

export interface ClientCSVEncodeProgress {
  completedRows: number;
  totalRows?: number;
  encodedBytes: number;
  ratio?: number;
}

export interface ClientCSVOptions extends CSVOptions {
  worker?: "auto" | boolean | number;
  idleTimeoutMs?: number;
  signal?: AbortSignal;
  workerUrl?: string | URL;
  onProgress?: (progress: ClientCSVEncodeProgress) => void;
}

const DEFAULT_WORKER_THRESHOLD = 3 * 1024 * 1024;
const DEFAULT_IDLE_TIMEOUT_MS = 10_000;
const STREAM_BATCH_SIZE = 2000;
const STREAM_WORKERS = 4;
const MAX_POOL_SIZE = 8;
const MIN_SLICE_BYTES = 512 * 1024;
const HEAD_SAMPLE_BYTES = 64 * 1024;
const BOUNDARY_PROBE_BYTES = 4096;
// V8's string parser avoids the WASM setup cost on small ASCII file uploads.
const INLINE_TEXT_MAX_BYTES = 64 * 1024;
const INLINE_QUOTED_MIN_BYTES = 256 * 1024;
const ENCODE_INLINE_ROWS = 1000;
const ENCODE_SLICE_ROWS = 1000;
const ENCODE_AUTO_WORKER_ROWS = 4000;
const ENCODE_AUTO_WORKER_BYTES = 512 * 1024;
const ENCODE_WORKER_CHUNK_ROWS = 2000;
const ENCODE_INITIAL_CHUNK_ROWS = 1500;
const ENCODE_MIN_CHUNK_ROWS = 500;
const ENCODE_MAX_CHUNK_ROWS = 8000;
const ENCODE_WORKER_MAX_CHUNK_ROWS = 3000;
const ENCODE_NUMERIC_SLICE_BYTES = 512 * 1024;
const ENCODE_ADAPTIVE_TARGET_MS = 4.0;
const ENCODE_MAX_WORKERS = 4;
const ENCODE_FRAME_BUDGET_MS = 5.0;

const mainThreadUtf8Encoder = new TextEncoder();
const inlineUTF8Decoder = new TextDecoder();

interface PendingParseRequest {
  kind: "parse";
  resolve: (value: unknown) => void;
  reject: (err: unknown) => void;
  onUnsafe?: () => void;
  cleanup: () => void;
}

interface PendingStreamRequest {
  kind: "stream";
  onBatch: (rows: unknown[] | PackedRows, startIndex: number) => void;
  onEnd: () => void;
  onUnsafe?: () => void;
  onError: (err: unknown) => void;
  cleanup: () => void;
}

type PendingRequest = PendingParseRequest | PendingStreamRequest;

let workerPool: Worker[] = [];
const workerURLs = new WeakMap<Worker, string>();
let workerPoolUrl: string | null = null;
let idleTimer: ReturnType<typeof setTimeout> | null = null;
let lastIdleTimeoutMs = DEFAULT_IDLE_TIMEOUT_MS;
let nextRequestId = 1;
const pendingRequests = new Map<number, PendingRequest>();
// A consumer can pause between slices after every in-flight worker has replied.
const activeStreams = new Set<(error: Error) => void>();

class WorkerStartupError extends Error {}

function getTargetPoolSize(): number {
  const hw =
    typeof navigator !== "undefined" && typeof navigator.hardwareConcurrency === "number"
      ? navigator.hardwareConcurrency
      : 4;
  return Math.max(2, Math.min(MAX_POOL_SIZE, hw));
}

function getEncodePoolSize(): number {
  const hw =
    typeof navigator !== "undefined" && typeof navigator.hardwareConcurrency === "number"
      ? navigator.hardwareConcurrency
      : 4;
  // Reserve 1 core for the main thread (structured-clone dispatch) and compositor on low-core devices.
  return Math.max(1, Math.min(ENCODE_MAX_WORKERS, hw - 1));
}

function getColumnarEncodePoolSize(): number {
  const hw =
    typeof navigator !== "undefined" && typeof navigator.hardwareConcurrency === "number"
      ? navigator.hardwareConcurrency
      : 4;
  // Columnar encoding transfers Float64Array slices zero-copy, so up to 8 workers stay saturated.
  return Math.max(1, Math.min(MAX_POOL_SIZE, hw - 1));
}

function createAbortError(signal?: AbortSignal): Error {
  if (signal?.reason instanceof Error) {
    return signal.reason;
  }
  if (typeof DOMException !== "undefined") {
    return new DOMException("The operation was aborted.", "AbortError");
  }
  const err = new Error("The operation was aborted.");
  err.name = "AbortError";
  return err;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw createAbortError(signal);
  }
}

function isBlobInput(input: ClientCSVInput): input is Blob {
  return typeof Blob !== "undefined" && input instanceof Blob;
}

function estimateByteSize(input: ClientCSVInput): number {
  if (isBlobInput(input)) {
    return input.size;
  }
  if (input instanceof Uint8Array) {
    return input.byteLength;
  }
  return input.length * 2;
}

function hasCustomCastFunctions(cast: CSVCastOption | undefined): boolean {
  if (!Array.isArray(cast)) return false;
  for (let i = 0; i < cast.length; i++) {
    if (typeof cast[i] === "function") return true;
  }
  return false;
}

function extractCoreOptions(options?: ClientCSVOptions): CSVOptions {
  if (!options) return {};
  const core: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(options)) {
    if (
      key === "worker" ||
      key === "idleTimeoutMs" ||
      key === "signal" ||
      key === "workerUrl" ||
      key === "onProgress" ||
      value === undefined
    ) {
      continue;
    }
    core[key] = value;
  }
  return core as CSVOptions;
}

function resolveWorkerUrl(workerUrl?: string | URL): URL {
  if (workerUrl instanceof URL) return workerUrl;
  if (typeof workerUrl === "string") return new URL(workerUrl, import.meta.url);
  return new URL("./client-worker.mjs", import.meta.url);
}

function clearIdleTimer(): void {
  if (idleTimer !== null) {
    clearTimeout(idleTimer);
    idleTimer = null;
  }
}

function scheduleIdleTerminate(timeoutMs: number): void {
  clearIdleTimer();
  if (pendingRequests.size > 0 || activeStreams.size > 0 || workerPool.length === 0) return;
  if (timeoutMs <= 0) {
    terminateWorker();
    return;
  }
  idleTimer = setTimeout(() => {
    idleTimer = null;
    if (pendingRequests.size === 0 && activeStreams.size === 0) {
      terminateWorker();
    }
  }, timeoutMs);
  (idleTimer as unknown as { unref?: () => void }).unref?.();
}

function failAllPending(err: Error): void {
  for (const fail of activeStreams) fail(err);
  activeStreams.clear();
  if (pendingRequests.size === 0) return;
  const entries = Array.from(pendingRequests.values());
  pendingRequests.clear();
  for (let i = 0; i < entries.length; i++) {
    const req = entries[i]!;
    req.cleanup();
    if (req.kind === "parse") {
      req.reject(err);
    } else {
      req.onError(err);
    }
  }
}

function reconstructWorkerError(msg: {
  message: string;
  name?: string;
  stack?: string;
}): Error {
  const err = new Error(msg.message);
  if (msg.name) err.name = msg.name;
  if (msg.stack) err.stack = msg.stack;
  return err;
}

function handleWorkerMessage(event: MessageEvent<WorkerToClientMessage>): void {
  const msg = event.data;
  if (!msg) return;

  const req = pendingRequests.get(msg.id);
  if (!req) return;

  if (msg.type === "parse-result") {
    pendingRequests.delete(msg.id);
    req.cleanup();
    if (req.kind === "parse") {
      req.resolve(msg.rows);
    }
    scheduleIdleTerminate(lastIdleTimeoutMs);
    return;
  }

  if (msg.type === "encode-result") {
    pendingRequests.delete(msg.id);
    req.cleanup();
    if (req.kind === "parse") {
      req.resolve("blob" in msg ? msg.blob : msg.buffer);
    }
    scheduleIdleTerminate(lastIdleTimeoutMs);
    return;
  }

  if (msg.type === "slice-unsafe") {
    pendingRequests.delete(msg.id);
    req.cleanup();
    if (req.onUnsafe) {
      req.onUnsafe();
    } else if (req.kind === "parse") {
      req.reject(new Error("Unsafe parallel slice boundary"));
    } else {
      req.onError(new Error("Unsafe parallel slice boundary"));
    }
    scheduleIdleTerminate(lastIdleTimeoutMs);
    return;
  }

  if (msg.type === "stream-batch") {
    if (req.kind === "stream") {
      req.onBatch(msg.rows, msg.startIndex);
    }
    return;
  }

  if (msg.type === "stream-end") {
    pendingRequests.delete(msg.id);
    req.cleanup();
    if (req.kind === "stream") {
      req.onEnd();
    }
    scheduleIdleTerminate(lastIdleTimeoutMs);
    return;
  }

  if (msg.type === "error") {
    pendingRequests.delete(msg.id);
    req.cleanup();
    const err = reconstructWorkerError(msg);
    if (req.kind === "parse") {
      req.reject(err);
    } else {
      req.onError(err);
    }
    scheduleIdleTerminate(lastIdleTimeoutMs);
  }
}

function spawnWorker(workerUrl: URL): Worker {
  const worker = new Worker(workerUrl, { type: "module" });
  workerURLs.set(worker, workerUrl.href);
  let started = false;
  worker.onmessage = (event) => {
    started = true;
    handleWorkerMessage(event);
  };
  const failPool = (error: Error) => {
    // Several blocked workers can report errors after a replacement pool starts.
    if (!workerPool.includes(worker)) return;
    const failedWorkers = workerPool;
    workerPool = [];
    workerPoolUrl = null;
    clearIdleTimer();
    for (const failed of failedWorkers) failed.terminate();
    failAllPending(error);
  };
  worker.onerror = (event: ErrorEvent) => {
    const message = event.message || "CSV worker error";
    failPool(started ? new Error(message) : new WorkerStartupError(message));
  };
  worker.onmessageerror = () => failPool(new Error("CSV worker message deserialization failed"));
  return worker;
}

function getOrCreateWorkerPool(
  workerUrl: URL,
  idleTimeoutMs: number,
  targetSize: number
): Worker[] {
  const urlStr = workerUrl.href;
  lastIdleTimeoutMs = idleTimeoutMs;
  clearIdleTimer();

  if (workerPool.length > 0 && workerPoolUrl !== urlStr) {
    if (pendingRequests.size === 0 && activeStreams.size === 0) {
      terminateWorker();
    }
  }

  while (workerPool.length < targetSize) {
    workerPool.push(spawnWorker(workerUrl));
  }
  workerPoolUrl = urlStr;
  return workerPool.slice(0, targetSize);
}

export function terminateWorker(): void {
  clearIdleTimer();
  const toKill = workerPool;
  workerPool = [];
  workerPoolUrl = null;
  for (let i = 0; i < toKill.length; i++) {
    toKill[i]!.terminate();
  }
  failAllPending(createAbortError());
}

type RoutingDecision =
  | { useWorker: false }
  | { useWorker: true; strict: boolean };

function decideRouting(
  input: ClientCSVInput,
  options?: ClientCSVOptions
): RoutingDecision {
  const mode = options?.worker ?? "auto";
  if (mode === false) {
    return { useWorker: false };
  }

  const hasWorkerGlobal = typeof Worker !== "undefined";
  const hasFnCast = hasCustomCastFunctions(options?.cast);

  if (mode === true) {
    if (!hasWorkerGlobal) {
      throw new Error("Web Workers are not available in this environment.");
    }
    if (hasFnCast) {
      throw new Error(
        "Custom cast functions cannot be used with worker: true because functions cannot be cloned across postMessage."
      );
    }
    return { useWorker: true, strict: true };
  }

  const threshold =
    typeof mode === "number" ? mode : DEFAULT_WORKER_THRESHOLD;
  if (!hasWorkerGlobal || hasFnCast || estimateByteSize(input) < threshold) {
    return { useWorker: false };
  }

  return { useWorker: true, strict: false };
}

async function readByteRange(
  input: Blob | Uint8Array,
  start: number,
  end: number,
  signal?: AbortSignal
): Promise<Uint8Array> {
  throwIfAborted(signal);
  if (input instanceof Uint8Array) {
    return input.subarray(start, end);
  }
  const ab = await input.slice(start, end).arrayBuffer();
  throwIfAborted(signal);
  return new Uint8Array(ab);
}

function hasContent(bytes: Uint8Array, start = 0, end = bytes.length): boolean {
  for (let i = start; i < end; i++) {
    if (bytes[i]! > 32) return true;
  }
  return false;
}

function isStandardNewline(line: string | undefined): boolean {
  return !line || line === "\n" || line === "\r\n" || line === "\r";
}

function hasStandardDelimiters(options: CSVOptions): boolean {
  const cell = options.cellDelimiter ?? options.delimiter;
  const line = options.lineDelimiter ?? options.line;
  return (!cell || (cell.length === 1 && cell.charCodeAt(0) < 128)) &&
    isStandardNewline(line);
}

function matchesBytes(bytes: Uint8Array, offset: number, token: Uint8Array): boolean {
  for (let i = 0; i < token.length; i++) {
    if (bytes[offset + i] !== token[i]) return false;
  }
  return true;
}

/** Locate complete records without treating quoted separators or escaped quotes as boundaries. */
function createRecordFramer(cell: string, line: string) {
  const delimiter = mainThreadUtf8Encoder.encode(cell);
  const newline = isStandardNewline(line) ? null : mainThreadUtf8Encoder.encode(line);
  const lineLength = (bytes: Uint8Array, i: number): number => {
    if (newline) return matchesBytes(bytes, i, newline) ? newline.length : 0;
    if (bytes[i] === 10) return 1;
    if (bytes[i] === 13 && i + 1 < bytes.length) return bytes[i + 1] === 10 ? 2 : 1;
    return 0;
  };
  const recordEnd = (bytes: Uint8Array, start: number, first: boolean): number => {
    let atFieldStart = true;
    let quoted = false;
    let end = -1;
    for (let i = start; i < bytes.length; i++) {
      if (quoted) {
        const quote = bytes.indexOf(34, i);
        if (quote === -1) break;
        if (bytes[quote + 1] === 34) i = quote + 1;
        else {
          quoted = false;
          i = quote;
        }
      } else if (atFieldStart && bytes[i] === 34) {
        quoted = true;
        atFieldStart = false;
      } else if (bytes[i] === delimiter[0] && matchesBytes(bytes, i, delimiter)) {
        atFieldStart = true;
        i += delimiter.length - 1;
      } else {
        const length = lineLength(bytes, i);
        atFieldStart = length !== 0;
        if (!length) continue;
        i += length - 1;
        // An interior BOM must stay with the preceding record in the same parse.
        if (!first && (i + 1 === bytes.length || bytes[i + 1] === 0xef)) continue;
        end = i + 1;
        if (first) return end;
      }
    }
    return end;
  };
  return { lineLength, recordEnd };
}

interface ParallelSlicePlan {
  slices: Array<[number, number]>;
  workerOptions: CSVOptions;
  delimCode: number;
}

async function readSliceHeader(
  input: Blob | Uint8Array,
  coreOptions: CSVOptions,
  totalSize: number,
  signal?: AbortSignal,
  allowLongHeader = false
) {
  const explicitLine = coreOptions.lineDelimiter ?? coreOptions.line;
  const explicitCell = coreOptions.cellDelimiter ?? coreOptions.delimiter;

  let headEnd = Math.min(totalSize, HEAD_SAMPLE_BYTES);
  let headBytes = await readByteRange(input, 0, headEnd, signal);

  const bomOffset =
    headBytes.length >= 3 &&
    headBytes[0] === 0xef &&
    headBytes[1] === 0xbb &&
    headBytes[2] === 0xbf
      ? 3
      : 0;

  if (bomOffset >= headBytes.length) return null;

  const lineDelim = explicitLine || detectLineDelimiterBytes(headBytes);
  const cellDelim = explicitCell || detectCellDelimiterBytes(headBytes, lineDelim);
  const framer = createRecordFramer(cellDelim, lineDelim);
  const hasLeadingBlanks = framer.lineLength(headBytes, bomOffset) > 0;

  let dataStart = bomOffset;
  let header = coreOptions.header;
  if (header === true) {
    let headerStart = bomOffset;
    let headerEnd: number;
    for (;;) {
      while (headerStart < headBytes.length) {
        const blank = framer.lineLength(headBytes, headerStart);
        if (!blank) break;
        headerStart += blank;
      }
      headerEnd = framer.recordEnd(headBytes, headerStart, true);
      if (headerEnd >= 0) break;
      if (!allowLongHeader || headEnd === totalSize) return null;
      headEnd = Math.min(totalSize, 2 * headEnd);
      headBytes = await readByteRange(input, 0, headEnd, signal);
    }
    if (headerEnd >= totalSize) return null;
    // Use the full file's byte semantics even if the header alone is under 8 KiB.
    const parsedHeaderRows = parseBytesJS(headBytes.subarray(0, headerEnd), {
      header: false, cast: false, cellDelimiter: cellDelim, lineDelimiter: lineDelim,
    }, CSV.prototype.deserialize) as string[][];
    const parsedHeaders = parsedHeaderRows[0];
    if (!parsedHeaders || parsedHeaders.length === 0) {
      return null;
    }
    dataStart = headerEnd;
    header = parsedHeaders;
  }
  return {
    dataStart,
    bomOffset,
    framer,
    // Starting a slice at an interior BOM changes whether a following quote opens a field.
    canSplit: !hasLeadingBlanks && lineDelim !== "\r" && (dataStart === 0 || headBytes[dataStart] !== 0xef) && hasContent(headBytes, dataStart),
    workerOptions: { ...coreOptions, header, cellDelimiter: cellDelim, lineDelimiter: lineDelim },
    delimCode: cellDelim.charCodeAt(0),
  };
}

/**
 * Plans newline-aligned byte slices for multi-worker File.slice() / Uint8Array parsing.
 * Returns null if the input or options should use the single-worker sequential path.
 */
async function planParallelSlices(
  input: ClientCSVInput,
  coreOptions: CSVOptions,
  signal?: AbortSignal
): Promise<ParallelSlicePlan | null> {
  if (!isBlobInput(input) && !(input instanceof Uint8Array)) {
    return null;
  }

  const totalSize = isBlobInput(input) ? input.size : input.byteLength;
  if (totalSize < DEFAULT_WORKER_THRESHOLD || !hasStandardDelimiters(coreOptions)) {
    return null;
  }

  // Defer skip/limit to the sequential path for exact row-offset semantics without wasted work.
  if (
    (coreOptions.skip !== undefined && coreOptions.skip > 0) ||
    coreOptions.limit !== undefined
  ) {
    return null;
  }

  const header = await readSliceHeader(input, coreOptions, totalSize, signal);
  if (!header?.canSplit) return null;
  const { dataStart, workerOptions, delimCode } = header;
  const bodySize = totalSize - dataStart;
  const maxSlices = Math.min(
    getTargetPoolSize(),
    Math.floor(bodySize / MIN_SLICE_BYTES)
  );
  if (maxSlices < 2) {
    return null;
  }

  // Probe candidate newline boundaries in parallel across the file.
  const probePromises: Array<Promise<number>> = [];
  for (let w = 1; w < maxSlices; w++) {
    const approx = dataStart + Math.floor((bodySize * w) / maxSlices);
    const probeEnd = Math.min(totalSize, approx + BOUNDARY_PROBE_BYTES);
    probePromises.push(
      readByteRange(input, approx, probeEnd, signal).then((probe) => {
        const idx = probe.indexOf(10);
        // Each standalone worker must see some content. A whitespace-only range
        // in a nonblank file can contain real one-column or TSV records.
        if (idx < 0 || probe[idx + 1] === 0xef || !hasContent(probe, idx + 1)) return -1;
        return approx + idx + 1;
      })
    );
  }

  const cuts = await Promise.all(probePromises);
  throwIfAborted(signal);

  const slices: Array<[number, number]> = [];
  let prev = dataStart;
  for (let i = 0; i < cuts.length; i++) {
    const cut = cuts[i]!;
    if (cut === -1) {
      // Line exceeds probe window; fall back to single-worker sequential parse.
      return null;
    }
    if (cut > prev && cut < totalSize) {
      slices.push([prev, cut]);
      prev = cut;
    }
  }
  if (prev < totalSize) {
    slices.push([prev, totalSize]);
  }
  if (slices.length < 2) {
    return null;
  }

  return {
    slices,
    workerOptions,
    delimCode,
  };
}

function columnLength(vector: ColumnPart): number {
  if ("lengths" in vector) return vector.lengths.length;
  if ("indices" in vector) return vector.indices.length;
  return vector.length;
}

type ColumnarPart = ColumnPart[] | Record<string, ColumnPart>;
type ClientColumns = CSVColumnarResult | CSVColumnData[];

async function mergeColumnarResults(
  parts: ColumnarPart[],
  signal?: AbortSignal
): Promise<ClientColumns> {
  const first = parts[0]!;
  const keys = Array.isArray(first) ? undefined : Object.keys(first);
  // A headerless ragged file can introduce a column in a later slice.
  const width = keys?.length ?? Math.max(...parts.map(part => (part as ColumnPart[]).length));
  const counts = parts.map(part => {
    const vector = Array.isArray(part) ? part[0] : part[keys![0]!];
    return vector ? columnLength(vector) : 0;
  });
  const total = counts.reduce((n, count) => n + count, 0);
  const columns = new Array<CSVColumnData>(width);
  let deadline = performance.now() + 4;
  for (let c = 0; c < width; c++) {
    const vectors = parts.map(part => Array.isArray(part) ? part[c] : part[keys![c]!]);
    const numeric = total > 0 && vectors.every((v, i) => !counts[i] || v instanceof Float64Array);
    const out = numeric ? new Float64Array(total) : new Array<unknown>(total);
    let offset = 0;
    for (let part = 0; part < vectors.length; part++) {
      const vector = vectors[part];
      const count = counts[part]!;
      let textOffset = 0;
      // Bound each main-thread turn even for a single very long string column.
      for (let start = 0; start < count; start += 4096) {
        if (performance.now() >= deadline) {
          await yieldMacrotask();
          throwIfAborted(signal);
          deadline = performance.now() + 4;
        }
        const end = Math.min(start + 4096, count);
        if (out instanceof Float64Array) {
          out.set((vector as Float64Array).subarray(start, end), offset + start);
        } else if (!vector) {
          out.fill(undefined, offset + start, offset + end);
        } else if ("indices" in vector) {
          for (let i = start; i < end; i++) out[offset + i] = vector.dictionary[vector.indices[i]!];
        } else if ("lengths" in vector) {
          for (let i = start; i < end; i++) {
            const next = textOffset + vector.lengths[i]!;
            out[offset + i] = vector.text.slice(textOffset, next);
            textOffset = next;
          }
        } else {
          for (let i = start; i < end; i++) out[offset + i] = vector[i];
        }
      }
      offset += count;
    }
    columns[c] = out;
  }
  // fromEntries also defines "__proto__" as an ordinary own property.
  return keys ? Object.fromEntries(keys.map((key, c) => [key, columns[c]!])) : columns;
}

function prepareWorkerPayload(
  input: ClientCSVInput,
  signal?: AbortSignal
): { payload: string | ArrayBuffer | Blob; transfer: Transferable[] } {
  throwIfAborted(signal);
  if (input instanceof Uint8Array) {
    // Buffer.slice() can alias a caller-owned allocation. Copy the view exactly.
    const copy = new Uint8Array(input).buffer;
    return { payload: copy, transfer: [copy] };
  }
  return { payload: input, transfer: [] };
}

function makeSlicePayload(
  input: Blob | Uint8Array,
  start: number,
  end: number
): { payload: Blob | ArrayBuffer; transfer: Transferable[] } {
  if (input instanceof Uint8Array) {
    const ab = new Uint8Array(input.subarray(start, end)).buffer;
    return { payload: ab, transfer: [ab] };
  }
  return { payload: input.slice(start, end), transfer: [] };
}

async function parseOnMainThread<T>(
  input: ClientCSVInput,
  coreOptions: CSVOptions,
  signal?: AbortSignal
): Promise<T[]> {
  throwIfAborted(signal);
  if (!isBlobInput(input)) return CSV.parse<T>(input, coreOptions);
  const bytes = new Uint8Array(await input.arrayBuffer());
  throwIfAborted(signal);

  const length = bytes.length;
  if (length < WASM_CROSSOVER_BYTES || length >= DEFAULT_WORKER_THRESHOLD ||
      (length > INLINE_TEXT_MAX_BYTES && length < INLINE_QUOTED_MIN_BYTES) ||
      (length >= INLINE_QUOTED_MIN_BYTES && coreOptions.header === true && coreOptions.cast === false)) {
    return CSV.parse<T>(bytes, coreOptions);
  }
  const cell = coreOptions.cellDelimiter ?? coreOptions.delimiter;
  const standardRows = coreOptions.layout !== "columns" && coreOptions.skip === undefined &&
    coreOptions.limit === undefined && coreOptions.columns === undefined && !Array.isArray(coreOptions.cast) &&
    (!cell || cell === "," || cell === "\t") && hasStandardDelimiters(coreOptions);
  if (!standardRows) return CSV.parse<T>(bytes, coreOptions);

  if (length <= INLINE_TEXT_MAX_BYTES) {
    const text = inlineUTF8Decoder.decode(bytes);
    // Equal lengths exclude multibyte input and a consumed BOM. U+FFFD excludes malformed bytes.
    if (text.length === length && !text.includes("\uFFFD")) return CSV.parse<T>(text, coreOptions);
  } else if (bytes.subarray(0, HEAD_SAMPLE_BYTES).includes(34) && getWASMSIMDScanner() !== null) {
    if (coreOptions.header === true) {
      // Providing the keys lets the first SIMD block use the compiled object reader.
      const head = await readSliceHeader(bytes, coreOptions, length, signal);
      throwIfAborted(signal);
      if (head?.canSplit && length - head.dataStart >= WASM_CROSSOVER_BYTES) {
        return CSV.parse<T>(bytes.subarray(head.dataStart), head.workerOptions);
      }
    } else if (!coreOptions.header) {
      // Callback mode enables the compiled quoted-array reader once it knows the row width.
      const rows: T[] = [];
      new CSV(bytes, coreOptions).parse<T>(row => rows.push(row));
      return rows;
    }
  }
  return CSV.parse<T>(bytes, coreOptions);
}

function parseInWorker<T>(
  worker: Worker,
  payload: string | ArrayBuffer | Blob,
  transfer: Transferable[],
  coreOptions: CSVOptions,
  signal?: AbortSignal
): Promise<T[]> {
  return new Promise<T[]>((resolve, reject) => {
    if (signal?.aborted) {
      reject(createAbortError(signal));
      return;
    }

    const id = nextRequestId++;

    const onAbort = () => {
      if (!pendingRequests.delete(id)) return;
      cleanup();
      reject(createAbortError(signal));
      terminateWorker();
    };

    const cleanup = () => {
      signal?.removeEventListener("abort", onAbort);
    };

    signal?.addEventListener("abort", onAbort, { once: true });

    pendingRequests.set(id, {
      kind: "parse",
      resolve: resolve as (value: unknown) => void,
      reject,
      cleanup,
    });

    const message: ClientToWorkerMessage = {
      type: "parse",
      id,
      payload,
      options: coreOptions,
    };

    try {
      if (transfer.length > 0) {
        worker.postMessage(message, transfer);
      } else {
        worker.postMessage(message);
      }
    } catch (err) {
      pendingRequests.delete(id);
      cleanup();
      scheduleIdleTerminate(lastIdleTimeoutMs);
      reject(err);
    }
  });
}

function getParseWorkers(url: URL, timeout: number, count: number): Worker[] {
  try {
    return getOrCreateWorkerPool(url, timeout, count);
  } catch (cause) {
    scheduleIdleTerminate(timeout);
    throw new WorkerStartupError(cause instanceof Error ? cause.message : String(cause), { cause });
  }
}

const SLICE_UNSAFE_SENTINEL = Symbol("slice-unsafe");

async function parseColumnsInWorkerPool(
  workers: Worker[],
  input: Blob | Uint8Array,
  plan: ParallelSlicePlan,
  signal?: AbortSignal
): Promise<ClientColumns | typeof SLICE_UNSAFE_SENTINEL> {
  const { slices, workerOptions, delimCode } = plan;
  const count = slices.length;

  return new Promise<ClientColumns | typeof SLICE_UNSAFE_SENTINEL>((resolve, reject) => {
    if (signal?.aborted) {
      reject(createAbortError(signal));
      return;
    }

    const ids = new Array<number>(count);
    const results = new Array<ColumnarPart>(count);
    let completed = 0;
    let settled = false;

    const cancelOthers = (exceptIdx: number) => {
      for (let i = 0; i < count; i++) {
        if (i === exceptIdx) continue;
        const reqId = ids[i];
        if (reqId !== undefined && pendingRequests.delete(reqId)) {
          try {
            workers[i]!.postMessage({ type: "cancel", id: reqId } as ClientToWorkerMessage);
          } catch {
            // Worker may already be terminated.
          }
        }
      }
    };

    const cleanupAll = () => {
      signal?.removeEventListener("abort", onAbort);
    };

    const onAbort = () => {
      if (settled) return;
      settled = true;
      for (let i = 0; i < count; i++) {
        const reqId = ids[i];
        if (reqId !== undefined) pendingRequests.delete(reqId);
      }
      cleanupAll();
      reject(createAbortError(signal));
      terminateWorker();
    };

    signal?.addEventListener("abort", onAbort, { once: true });

    for (let i = 0; i < count; i++) {
      const id = nextRequestId++;
      ids[i] = id;
      const [start, end] = slices[i]!;
      const { payload, transfer } = makeSlicePayload(input, start, end);
      const worker = workers[i]!;

      pendingRequests.set(id, {
        kind: "parse",
        resolve: (value) => {
          if (settled) return;
          results[i] = value as ColumnarPart;
          completed++;
          if (completed === count) {
            settled = true;
            cleanupAll();
            resolve(mergeColumnarResults(results, signal));
          }
        },
        onUnsafe: () => {
          if (settled) return;
          settled = true;
          cancelOthers(i);
          cleanupAll();
          resolve(SLICE_UNSAFE_SENTINEL);
        },
        reject: (err) => {
          if (settled) return;
          settled = true;
          cancelOthers(i);
          cleanupAll();
          reject(err);
        },
        cleanup: () => {
          // Shared cleanup runs once when the entire pool request settles.
        },
      });

      const msg: ClientToWorkerMessage = {
        type: "parse",
        id,
        payload,
        options: workerOptions,
        packColumns: true,
        checkBoundary: i < count - 1,
        delimCode,
      };

      try {
        if (transfer.length > 0) {
          worker.postMessage(msg, transfer);
        } else {
          worker.postMessage(msg);
        }
      } catch (err) {
        if (!settled) {
          settled = true;
          pendingRequests.delete(id);
          cancelOthers(i);
          cleanupAll();
          scheduleIdleTerminate(lastIdleTimeoutMs);
          reject(err);
        }
        return;
      }
    }
  });
}

export async function parse<T = Record<string, any>>(
  input: ClientCSVInput,
  options: ClientCSVOptions & { header: true | readonly string[] }
): Promise<T[]>;
export async function parse<T = any[]>(
  input: ClientCSVInput,
  options?: ClientCSVOptions & { header?: false }
): Promise<T[]>;
export async function parse<T = any>(
  input: ClientCSVInput,
  options?: ClientCSVOptions
): Promise<T[]>;
export async function parse<T = any>(
  input: ClientCSVInput,
  options?: ClientCSVOptions
): Promise<T[]> {
  const signal = options?.signal;
  throwIfAborted(signal);

  const routing = decideRouting(input, options);
  const coreOptions = extractCoreOptions(options);

  if (!routing.useWorker) {
    return parseOnMainThread<T>(input, coreOptions, signal);
  }

  const idleTimeoutMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
  const workerUrl = resolveWorkerUrl(options?.workerUrl);

  try {
    const plan = await planParallelSlices(input, coreOptions, signal);
    if (plan && (isBlobInput(input) || input instanceof Uint8Array)) {
      const columnar = coreOptions.layout === "columns";
      const count = columnar ? plan.slices.length : Math.min(plan.slices.length, STREAM_WORKERS);
      const workers = getParseWorkers(workerUrl, idleTimeoutMs, count);
      if (columnar) {
        const columns = await parseColumnsInWorkerPool(workers, input, plan, signal);
        if (columns !== SLICE_UNSAFE_SENTINEL) return columns as T[];
      } else {
        const rows: T[] = [];
        for await (const batch of streamInWorkerPool<T>(workers, input, plan, workerUrl, idleTimeoutMs, signal)) {
          for (const row of batch) rows.push(row);
        }
        return rows;
      }
    }
    const worker = getParseWorkers(workerUrl, idleTimeoutMs, 1)[0]!;
    const { payload, transfer } = prepareWorkerPayload(input, signal);
    return await parseInWorker<T>(worker, payload, transfer, coreOptions, signal);
  } catch (error) {
    if (routing.strict || !(error instanceof WorkerStartupError)) throw error;
    return parseOnMainThread<T>(input, coreOptions, signal);
  }
}

async function* inlineChunks(input: ClientCSVInput, signal?: AbortSignal) {
  const size = isBlobInput(input) ? input.size : input.length;
  const chunkSize = 64 * 1024;
  let startTime = performance.now();
  for (let offset = 0; offset < size; offset += chunkSize) {
    throwIfAborted(signal);
    const end = offset + chunkSize;
    if (isBlobInput(input)) {
      const buffer = await input.slice(offset, end).arrayBuffer();
      throwIfAborted(signal);
      yield new Uint8Array(buffer);
    } else {
      yield typeof input === "string" ? input.slice(offset, end) : input.subarray(offset, end);
    }
    if (performance.now() - startTime >= 4) {
      await yieldMacrotask();
      startTime = performance.now();
    }
  }
}

async function* streamInWorker<T>(
  worker: Worker,
  input: ClientCSVInput,
  coreOptions: CSVOptions,
  signal?: AbortSignal
): AsyncIterableIterator<T[]> {
  const { payload, transfer } = prepareWorkerPayload(input, signal);
  const id = nextRequestId++;

  const batchQueue: T[][] = [];
  let done = false;
  let streamError: unknown = null;
  let hasError = false;
  let waiter: (() => void) | null = null;
  let finished = false;

  const wake = () => {
    if (waiter !== null) {
      const fn = waiter;
      waiter = null;
      fn();
    }
  };

  const onAbort = () => {
    if (finished) return;
    finished = true;
    pendingRequests.delete(id);
    cleanup();
    streamError = createAbortError(signal);
    hasError = true;
    done = true;
    wake();
    terminateWorker();
  };

  const cleanup = () => {
    signal?.removeEventListener("abort", onAbort);
  };

  signal?.addEventListener("abort", onAbort, { once: true });

  pendingRequests.set(id, {
    kind: "stream",
    onBatch: (rows) => {
      batchQueue.push(rows as T[]);
      wake();
    },
    onEnd: () => {
      finished = true;
      done = true;
      wake();
    },
    onError: (err) => {
      finished = true;
      streamError = err;
      hasError = true;
      done = true;
      wake();
    },
    cleanup,
  });

  const message: ClientToWorkerMessage = {
    type: "stream",
    id,
    payload,
    options: coreOptions,
    batchSize: STREAM_BATCH_SIZE,
  };

  try {
    if (transfer.length > 0) {
      worker.postMessage(message, transfer);
    } else {
      worker.postMessage(message);
    }
  } catch (err) {
    finished = true;
    pendingRequests.delete(id);
    cleanup();
    scheduleIdleTerminate(lastIdleTimeoutMs);
    throw err;
  }

  try {
    while (true) {
      while (batchQueue.length > 0) {
        const batch = batchQueue.shift()!;
        throwIfAborted(signal);
        yield batch;
      }

      if (hasError) {
        throw streamError;
      }
      if (done) {
        return;
      }

      await new Promise<void>((resolve) => {
        waiter = resolve;
      });
    }
  } finally {
    if (!finished) {
      finished = true;
      pendingRequests.delete(id);
      cleanup();
      try {
        const cancelMsg: ClientToWorkerMessage = { type: "cancel", id };
        worker.postMessage(cancelMsg);
      } catch {
        // Worker may already be terminated.
      }
      scheduleIdleTerminate(lastIdleTimeoutMs);
    }
  }
}

interface SliceStreamSlot<T> {
  id: number;
  worker: Worker;
  batches: (T[] | PackedRows)[];
  done: boolean;
  unsafe: boolean;
  hasError: boolean;
  error: unknown;
}

type UnpackRows = (batch: PackedRows) => unknown[];
const packedReaders = new Map<string, UnpackRows | null>();

function compilePackedReader(width: number, mixed: boolean, headers?: readonly string[]): UnpackRows | null {
  if (width > 32 || (headers && (headers.length !== width || headers.includes("__proto__")))) return null;
  const key = JSON.stringify([width, mixed, headers]);
  const cached = packedReaders.get(key);
  if (cached !== undefined) return cached;
  const reads: string[] = [];
  const values: string[] = [];
  for (let c = 0; c < width; c++) {
    const len = "n" + c;
    // Argument evaluation keeps the old start and advances the offset only for a text cell.
    const span = `text.slice(offset, offset += ${len})`;
    reads.push(`const ${len} = lengths[i+${c}];`);
    const value = mixed ? `(${len} === 65535 ? other[next++] : ${span})` : span;
    values.push(headers ? `${JSON.stringify(headers[c])}: ${value}` : value);
  }
  const row = headers ? `{${values.join(",")}}` : `[${values.join(",")}]`;
  let reader: UnpackRows | null = null;
  try {
    reader = new Function("batch", `
      const {text, lengths, other} = batch;
      const count = lengths.length / ${width};
      const out = new Array(count);
      let offset = 0, next = 0;
      for (let r = 0, i = 0; r < count; r++, i += ${width}) {
        ${reads.join("\n")}
        out[r] = ${row};
      }
      return out;
    `) as UnpackRows;
  } catch {
    // Dynamic compilation may be blocked by the page's Content Security Policy.
  }
  if (packedReaders.size >= 64) packedReaders.delete(packedReaders.keys().next().value!);
  packedReaders.set(key, reader);
  return reader;
}

function unpackRows<T>(batch: PackedRows, buildRow?: (values: unknown[]) => unknown, headers?: readonly string[]): T[] {
  const reader = compilePackedReader(batch.width, batch.other.length > 0, headers);
  if (reader) return reader(batch) as T[];
  const { text, lengths, width, other } = batch;
  const count = lengths.length / width;
  const out = new Array<T>(count);
  const scratch = buildRow ? new Array<unknown>(width) : undefined;
  let index = 0;
  let offset = 0;
  let nextOther = 0;
  for (let r = 0; r < count; r++) {
    const row = scratch ?? new Array<unknown>(width);
    for (let c = 0; c < width; c++) {
      const length = lengths[index++]!;
      if (length === 65535) row[c] = other[nextOther++];
      else {
        const end = offset + length;
        row[c] = length ? text.slice(offset, end) : "";
        offset = end;
      }
    }
    out[r] = (buildRow ? buildRow(row) : row) as T;
  }
  return out;
}

async function* streamInWorkerPool<T>(
  workers: Worker[],
  input: Blob | Uint8Array,
  plan: ParallelSlicePlan,
  workerUrl: URL,
  idleTimeoutMs: number,
  signal?: AbortSignal
): AsyncIterableIterator<T[]> {
  const { slices, workerOptions, delimCode } = plan;
  const headers = Array.isArray(workerOptions.header) && workerOptions.columns === undefined
    ? Array.from(workerOptions.header) : undefined;
  const buildRow = headers && createObjectRowBuilder(headers);
  const transportOptions = buildRow ? { ...workerOptions, header: false } : workerOptions;
  const count = slices.length;
  const totalSize = isBlobInput(input) ? input.size : input.byteLength;

  const slots: SliceStreamSlot<T>[] = new Array(count);
  let waiter: (() => void) | null = null;
  let poolError: Error | undefined;

  const wake = () => {
    if (waiter !== null) {
      const fn = waiter;
      waiter = null;
      fn();
    }
  };

  const cancelRange = (fromIdx: number) => {
    for (let i = fromIdx; i < count; i++) {
      const slot = slots[i];
      if (!slot || slot.done) continue;
      slot.done = true;
      pendingRequests.delete(slot.id);
      try {
        slot.worker.postMessage({ type: "cancel", id: slot.id } as ClientToWorkerMessage);
      } catch {
        // Worker may already be terminated.
      }
    }
  };

  const onAbort = () => terminateWorker();
  const cleanup = () => {
    signal?.removeEventListener("abort", onAbort);
  };

  signal?.addEventListener("abort", onAbort, { once: true });

  // Limit concurrent in-flight stream workers so worker postMessage bursts don't
  // saturate the main thread and drop 60fps frames, while keeping the next slice
  // parsing ahead in parallel.
  const concurrency = Math.min(workers.length, count);
  let nextToLaunch = 0;

  const launchSlice = (i: number): void => {
    const id = nextRequestId++;
    const worker = workers[i % workers.length]!;
    const slot: SliceStreamSlot<T> = {
      id,
      worker,
      batches: [],
      done: false,
      unsafe: false,
      hasError: false,
      error: null,
    };
    slots[i] = slot;

    pendingRequests.set(id, {
      kind: "stream",
      onBatch: (rows) => {
        slot.batches.push(rows as T[] | PackedRows);
        wake();
      },
      onEnd: () => {
        slot.done = true;
        wake();
      },
      onUnsafe: () => {
        slot.unsafe = true;
        slot.done = true;
        wake();
      },
      onError: (err) => {
        slot.hasError = true;
        slot.error = err;
        slot.done = true;
        wake();
      },
      cleanup: () => {
        // Shared abort listener cleaned up in finally.
      },
    });

    const [start, end] = slices[i]!;
    const { payload, transfer } = makeSlicePayload(input, start, end);
    const msg: ClientToWorkerMessage = {
      type: "stream",
      id,
      payload,
      options: transportOptions,
      batchSize: STREAM_BATCH_SIZE,
      compactRows: workerURLs.get(worker) === resolveWorkerUrl().href,
      rowWidth: headers?.length,
      checkBoundary: i < count - 1,
      delimCode,
    };

    try {
      if (transfer.length > 0) {
        worker.postMessage(msg, transfer);
      } else {
        worker.postMessage(msg);
      }
    } catch (err) {
      slot.done = true;
      pendingRequests.delete(id);
      cancelRange(0);
      cleanup();
      scheduleIdleTerminate(lastIdleTimeoutMs);
      throw err;
    }
  };

  const fail = (error: Error) => {
    poolError = signal?.aborted ? createAbortError(signal) : error;
    wake();
  };
  activeStreams.add(fail);
  let fallbackFromOffset = -1;
  try {
    throwIfAborted(signal);
    while (nextToLaunch < concurrency) launchSlice(nextToLaunch++);

    // Yield slices strictly in file order (0, 1, ..., count - 1).
    for (let i = 0; i < count; i++) {
      const slot = slots[i]!;
      while (true) {
        if (poolError) throw poolError;
        const batch = slot.batches.shift();
        if (batch) {
          throwIfAborted(signal);
          if (!Array.isArray(batch)) {
            yield unpackRows<T>(batch, buildRow, headers);
            continue;
          }
          if (buildRow) {
            for (let j = 0; j < batch.length; j++) {
              batch[j] = buildRow(batch[j] as unknown[]) as T;
            }
          }
          yield batch;
          continue;
        }

        if (slot.hasError) {
          throw slot.error;
        }
        if (slot.unsafe) {
          // Slices 0..i-1 were already verified safe and yielded; stream [slices[i][0]..EOF) sequentially.
          cancelRange(i + 1);
          fallbackFromOffset = slices[i]![0];
          break;
        }
        if (slot.done) {
          if (nextToLaunch < count) {
            launchSlice(nextToLaunch++);
          }
          break;
        }

        await new Promise<void>((resolve) => {
          waiter = resolve;
        });
      }

      if (fallbackFromOffset >= 0) {
        break;
      }
    }
  } finally {
    activeStreams.delete(fail);
    cancelRange(0);
    cleanup();
    scheduleIdleTerminate(lastIdleTimeoutMs);
  }

  if (fallbackFromOffset >= 0) {
    throwIfAborted(signal);
    const remainder = isBlobInput(input)
      ? input.slice(fallbackFromOffset, totalSize)
      : input.subarray(fallbackFromOffset, totalSize);
    const fallbackWorker = getParseWorkers(workerUrl, idleTimeoutMs, 1)[0]!;
    const options = headers ? { ...workerOptions, header: headers } : workerOptions;
    yield* streamInWorker<T>(fallbackWorker, remainder, options, signal);
  }
}

async function* streamBatches<T>(
  input: ClientCSVInput, options?: ClientCSVOptions
): AsyncIterableIterator<T[]> {
  const signal = options?.signal;
  throwIfAborted(signal);
  const core = extractCoreOptions(options);
  const routing = decideRouting(input, options);
  if (routing.useWorker) {
    const timeout = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
    const url = resolveWorkerUrl(options?.workerUrl);
    let emitted = false;
    try {
      const plan = await planParallelSlices(input, core, signal);
      let batches: AsyncIterableIterator<T[]>;
      if (plan && (isBlobInput(input) || input instanceof Uint8Array)) {
        const count = Math.min(plan.slices.length, STREAM_WORKERS);
        batches = streamInWorkerPool<T>(getParseWorkers(url, timeout, count), input, plan, url, timeout, signal);
      } else {
        batches = streamInWorker<T>(getParseWorkers(url, timeout, 1)[0]!, input, core, signal);
      }
      for await (const batch of batches) {
        emitted = true;
        yield batch;
      }
      return;
    } catch (error) {
      if (routing.strict || emitted || !(error instanceof WorkerStartupError)) throw error;
    }
  }
  yield* fallbackBatches<T>(input, core, signal);
}

async function* fallbackBatches<T>(
  input: ClientCSVInput, core: CSVOptions, signal?: AbortSignal
): AsyncIterableIterator<T[]> {
  throwIfAborted(signal);
  if (typeof input !== "string" && estimateByteSize(input) < WASM_CROSSOVER_BYTES) {
    // A complete small byte input uses the core text decoder, including its BOM rules.
    yield await parseOnMainThread<T>(input, { ...core, layout: "rows" }, signal);
    return;
  }
  if (typeof input !== "string" && core.limit === undefined &&
      (!hasStandardDelimiters(core) || getWASMSIMDScanner() === null)) {
    const size = estimateByteSize(input);
    const skip = Math.floor(core.skip ?? 0);
    if (skip > 0) {
      // Resolve the skip against the original bytes before sampling the new header.
      let end = Math.min(size, HEAD_SAMPLE_BYTES);
      while (end > 0) {
        const prefix = await readByteRange(input, 0, end, signal);
        const skipped = skipRowsBytes(prefix, skip, false, false, core.lineDelimiter ?? core.line);
        if (skipped.remaining === 0 && (!skipped.pendingCR || end === size)) {
          const remaining = isBlobInput(input) ? input.slice(skipped.offset) : input.subarray(skipped.offset);
          yield* fallbackBatches<T>(remaining, { ...core, skip: 0 }, signal);
          return;
        }
        if (end === size) return;
        end = Math.min(size, end * 2);
      }
      return;
    }
    const header = await readSliceHeader(input, core, size, signal, true);
    if (header) {
      // The no-WASM byte parser handles field-leading BOMs differently from
      // decoding a whole text stream. Parse complete records with that same engine.
      const options = new CSV("", { ...header.workerOptions, layout: "rows" }).options;
      let startTime = performance.now();
      const firstOptions = { ...options, header: core.header ?? false };
      let seenContent = false;
      for (let offset = 0; offset < size;) {
        let end = Math.min(size, Math.max(offset + HEAD_SAMPLE_BYTES, header.dataStart + 1));
        let bytes = await readByteRange(input, offset, end, signal);
        while (end < size) {
          const cut = header.framer.recordEnd(bytes, offset === 0 ? header.bomOffset : 0, false);
          if (cut > 0 && (offset > 0 || (cut >= header.dataStart && hasContent(bytes, 0, cut)))) {
            bytes = bytes.subarray(0, cut);
            break;
          }
          end = Math.min(size, offset + 2 * (end - offset));
          bytes = await readByteRange(input, offset, end, signal);
        }
        const chunkOptions = offset === 0 ? firstOptions : options;
        if (hasContent(bytes)) {
          seenContent = true;
          yield parseBytesJS(bytes, chunkOptions, CSV.prototype.deserialize) as T[];
        } else if (seenContent) {
          // The file is nonblank, so whitespace records in this ASCII chunk count.
          // The core chunk reader has no whole-file blank-input shortcut.
          const rows: T[] = [];
          const state = createStringStreamState(chunkOptions, row => rows.push(row as T));
          parseStringChunk(new TextDecoder().decode(bytes), chunkOptions, CSV.prototype.deserialize, state);
          yield rows;
        }
        offset += bytes.length;
        if (performance.now() - startTime >= 4) {
          await yieldMacrotask();
          startTime = performance.now();
        }
      }
      return;
    }
    // A header-only or whitespace-only input needs the full byte parser to classify it.
    yield await parseOnMainThread<T>(input, { ...core, layout: "rows" }, signal);
    return;
  }
  for await (const row of CSV.stream<T>(inlineChunks(input, signal), core)) {
    throwIfAborted(signal);
    yield [row];
  }
}

async function* iterateRows<T>(batches: AsyncIterableIterator<T[]>, signal?: AbortSignal): AsyncIterableIterator<T> {
  for await (const batch of batches) {
    for (const row of batch) {
      throwIfAborted(signal);
      yield row;
    }
  }
}

async function consumeStreamWithCallback<T>(
  batches: AsyncIterableIterator<T[]>, callback: (row: T, index: number) => void, signal?: AbortSignal
): Promise<void> {
  let index = 0;
  for await (const batch of batches) {
    for (const row of batch) {
      throwIfAborted(signal);
      callback(row, index++);
    }
  }
}

export function stream<T = Record<string, any>>(
  input: ClientCSVInput,
  options: ClientCSVOptions & { header: true | readonly string[] }
): AsyncIterableIterator<T>;
export function stream<T = any[]>(
  input: ClientCSVInput,
  options?: ClientCSVOptions & { header?: false }
): AsyncIterableIterator<T>;
export function stream<T = any>(
  input: ClientCSVInput,
  callback: (record: T, index: number) => void
): Promise<void>;
export function stream<T = Record<string, any>>(
  input: ClientCSVInput,
  options: ClientCSVOptions & { header: true | readonly string[] },
  callback: (record: T, index: number) => void
): Promise<void>;
export function stream<T = any>(
  input: ClientCSVInput,
  options: ClientCSVOptions,
  callback: (record: T, index: number) => void
): Promise<void>;
export function stream<T = any>(
  input: ClientCSVInput,
  options?: ClientCSVOptions
): AsyncIterableIterator<T>;
export function stream<T = any>(
  input: ClientCSVInput,
  optionsOrCallback?: ClientCSVOptions | ((record: T, index: number) => void),
  callback?: (record: T, index: number) => void
): AsyncIterableIterator<T> | Promise<void> {
  const options = typeof optionsOrCallback === "function" ? undefined : optionsOrCallback;
  const onRow = typeof optionsOrCallback === "function" ? optionsOrCallback : callback;
  if (options?.worker !== true && !decideRouting(input, options).useWorker) {
    const core = extractCoreOptions(options);
    const signal = options?.signal;
    const smallBytes = typeof input !== "string" && estimateByteSize(input) < WASM_CROSSOVER_BYTES;
    if (smallBytes && onRow) {
      return readByteRange(input, 0, estimateByteSize(input), signal).then(bytes => {
        throwIfAborted(signal);
        new CSV(bytes, { ...core, layout: "rows" }).parse<T>(signal ? (row, index) => {
          throwIfAborted(signal);
          onRow(row, index);
        } : onRow);
      });
    }
    if (!signal && !smallBytes &&
        (typeof input === "string" || (hasStandardDelimiters(core) && getWASMSIMDScanner() !== null))) {
      const source = isBlobInput(input) ? input.stream() : inlineChunks(input);
      return onRow ? CSV.stream<T>(source, core, onRow) : CSV.stream<T>(source, core);
    }
  }
  const batches = streamBatches<T>(input, options);
  return onRow
    ? consumeStreamWithCallback(batches, onRow, options?.signal)
    : iterateRows(batches, options?.signal);
}

function getEncodeMimeType(cellDelimiter: string): string {
  return cellDelimiter === "\t"
    ? "text/tab-separated-values;charset=utf-8"
    : "text/csv;charset=utf-8";
}

function resolveEncodeOptions(options?: CSVOptions): ResolvedEncodeOptions {
  return {
    header: options?.header != null ? options.header : false,
    cast: options?.cast != null ? options.cast : true,
    lineDelimiter: (options?.lineDelimiter ?? options?.line) || "\r\n",
    cellDelimiter: (options?.cellDelimiter ?? options?.delimiter) || ",",
  };
}

function yieldMacrotask(): Promise<void> {
  if (typeof MessageChannel !== "undefined") {
    return new Promise<void>((resolve) => {
      const ch = new MessageChannel();
      ch.port1.onmessage = () => {
        ch.port1.close();
        ch.port2.close();
        resolve();
      };
      ch.port2.postMessage(null);
    });
  }
  return new Promise<void>((resolve) => setTimeout(resolve, 0));
}

function extractObjectKeys(
  sample: unknown,
  headerOpt: boolean | readonly string[]
): string[] | null {
  if (Array.isArray(sample) || sample == null || typeof sample !== "object") {
    return null;
  }
  return Array.isArray(headerOpt)
    ? (headerOpt as readonly string[]).slice()
    : Object.keys(sample as Record<string, unknown>);
}

function estimateEncodeByteSize(data: readonly unknown[], keys?: readonly string[]): number {
  const len = data.length;
  if (len === 0) return 0;
  const sampleCount = Math.min(len, 5);
  const step = sampleCount > 1 ? Math.floor((len - 1) / (sampleCount - 1)) : 1;
  let totalSampleBytes = 0;
  for (let s = 0; s < sampleCount; s++) {
    const row = data[s === sampleCount - 1 ? len - 1 : s * step];
    if (row != null && typeof row === "object") {
      // Sizing is advisory. Sampling an accessor would change the value seen by the encoder.
      const fields = Array.isArray(row) ? Array.prototype.keys.call(row) : keys ?? Object.keys(row);
      for (const key of fields) {
        let value: unknown;
        try {
          value = Object.getOwnPropertyDescriptor(row, key)?.value;
        } catch {
          // A proxy can expose a field through get without exposing its descriptor.
        }
        totalSampleBytes += typeof value === "string" ? value.length + 3 : 8;
      }
    }
  }
  return Math.ceil((totalSampleBytes / sampleCount) * len);
}

// A leading low surrogate can pair with the preceding row's final code unit.
// Splitting just after it makes the two chunks independently UTF-8 encodable.
function splitEncodeLineDelimiter(nl: string) {
  const first = nl.charCodeAt(0);
  return first >= 0xdc00 && first <= 0xdfff
    ? { prefix: nl.slice(1), suffix: nl[0]! }
    : { prefix: nl, suffix: "" };
}

type PostEncodeSlice = (payload: EncodePayload, last: boolean, transfer?: Transferable[]) => void;

/** One completion promise covers dispatch, all worker replies, and the ordered Blob. */
function runWorkerEncode(
  workers: Worker[],
  options: CSVOptions,
  mimeType: string,
  totalRows: number | undefined,
  signal: AbortSignal | undefined,
  onProgress: ClientCSVOptions["onProgress"],
  produce: (post: PostEncodeSlice, checkActive: () => void) => Promise<void>
): Promise<Blob> {
  return new Promise((resolve, reject) => {
    const nl = (options.lineDelimiter ?? options.line) || "\r\n";
    const { prefix, suffix } = splitEncodeLineDelimiter(nl);
    const waiting = new Set<number>();
    const parts: (Blob | ArrayBuffer)[] = [];
    let sent = 0;
    let completedRows = 0;
    let encodedBytes = 0;
    let endOfInput = false;
    let stopped = false;
    let failure: unknown;

    const release = () => {
      stopped = true;
      signal?.removeEventListener("abort", abort);
      activeStreams.delete(fail);
      scheduleIdleTerminate(lastIdleTimeoutMs);
    };
    const fail = (error: unknown) => {
      if (stopped) return;
      failure = error;
      for (const id of waiting) pendingRequests.delete(id);
      waiting.clear();
      parts.length = 0;
      release();
      reject(error);
    };
    const abort = () => {
      fail(createAbortError(signal));
      if (pendingRequests.size === 0 && activeStreams.size === 0) terminateWorker();
    };
    const checkActive = () => {
      if (stopped) throw failure;
    };
    const finish = () => {
      if (stopped || !endOfInput || waiting.size) return;
      try {
        const blob = new Blob(parts, { type: mimeType });
        release();
        resolve(blob);
      } catch (err) {
        fail(err);
      }
    };

    const post: PostEncodeSlice = (payload, last, transfer) => {
      checkActive();
      const id = nextRequestId++;
      const index = sent++;
      const count = payload.type === "encode" ? payload.data.length : payload.rowCount;
      waiting.add(id);
      pendingRequests.set(id, {
        kind: "parse",
        cleanup: () => waiting.delete(id),
        reject: fail,
        resolve(part) {
          if (!(part instanceof Blob || part instanceof ArrayBuffer)) {
            fail(new TypeError("Expected a Blob or ArrayBuffer from the CSV encode worker"));
            return;
          }
          parts[index] = part;
          if (onProgress) {
            completedRows += count;
            encodedBytes += part instanceof Blob ? part.size : part.byteLength;
            try {
              onProgress(
                totalRows === undefined
                  ? { completedRows, encodedBytes }
                  : { completedRows, encodedBytes, totalRows, ratio: completedRows / totalRows }
              );
            } catch (err) {
              fail(err);
              return;
            }
          }
          finish();
        },
      });
      const message: ClientToWorkerMessage = {
        ...payload,
        options,
        id,
        omitHeader: index > 0,
        prefixNewline: index > 0,
        blobResult: true,
      };
      if (suffix) {
        message.boundary = { prefix: index > 0 ? prefix : "", suffix: last ? "" : suffix };
      }
      const worker = workers[index % workers.length]!;
      if (transfer?.length) worker.postMessage(message, transfer);
      else worker.postMessage(message);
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

interface AdaptiveChunkSizer {
  nextSize(): number;
  record(rows: number, elapsedMs: number): void;
}

function createAdaptiveChunkSizer(
  initialRows: number,
  minRows: number,
  maxRows: number,
  targetMs: number
): AdaptiveChunkSizer {
  let chunkRows = Math.max(minRows, Math.min(maxRows, initialRows));
  let ewmaRowsPerMs = 0;

  return {
    nextSize(): number {
      return chunkRows;
    },
    record(rows: number, elapsedMs: number): void {
      if (rows <= 0) return;
      const dt = elapsedMs >= 0.1 ? elapsedMs : 0.1;
      const instRate = rows / dt;
      ewmaRowsPerMs = ewmaRowsPerMs === 0 ? instRate : 0.7 * ewmaRowsPerMs + 0.3 * instRate;
      const target = Math.round(ewmaRowsPerMs * targetMs);
      chunkRows = Math.max(minRows, Math.min(maxRows, target));
    },
  };
}

function estimateColumnarByteSize(
  columns: readonly (Float64Array | readonly unknown[])[],
  rowCount: number
): number {
  if (rowCount === 0 || columns.length === 0) return 0;
  const sampleCount = Math.min(rowCount, 5);
  const step = sampleCount > 1 ? Math.floor((rowCount - 1) / (sampleCount - 1)) : 1;
  let totalSampleBytes = 0;
  for (let c = 0; c < columns.length; c++) {
    const col = columns[c]!;
    if (col instanceof Float64Array) {
      totalSampleBytes += 8 * sampleCount;
      continue;
    }
    for (let s = 0; s < sampleCount; s++) {
      const idx = s === sampleCount - 1 ? rowCount - 1 : s * step;
      const v = col[idx];
      totalSampleBytes += typeof v === "string" ? v.length + 3 : 8;
    }
  }
  return Math.ceil((totalSampleBytes / sampleCount) * rowCount);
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

async function encodeArrayOnMainThread(
  data: readonly ClientCSVEncodeRow[],
  resolvedOpts: ResolvedEncodeOptions,
  mimeType: string,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void
): Promise<Blob> {
  throwIfAborted(signal);
  const len = data.length;
  if (len === 0) {
    return new Blob([], { type: mimeType });
  }

  const session = createEncodeSession(data, resolvedOpts, DEFAULT_SERIALIZE);
  if (len <= ENCODE_INLINE_ROWS) {
    const blob = new Blob([session.encodeRange(0, len, true)], { type: mimeType });
    if (onProgress) {
      onProgress({
        completedRows: len,
        totalRows: len,
        encodedBytes: blob.size,
        ratio: 1,
      });
    }
    return blob;
  }

  const { prefix, suffix } = splitEncodeLineDelimiter(session.lineDelimiter);
  const parts: ArrayBuffer[] = [];
  const sizer = createAdaptiveChunkSizer(
    ENCODE_SLICE_ROWS,
    ENCODE_MIN_CHUNK_ROWS,
    ENCODE_MAX_CHUNK_ROWS,
    ENCODE_ADAPTIVE_TARGET_MS
  );
  let sliceStart = performance.now();
  let encodedBytes = 0;

  for (let start = 0; start < len; ) {
    const end = Math.min(start + sizer.nextSize(), len);
    const t0 = performance.now();
    const chunk = session.encodeRange(start, end, start === 0);
    const text = (start > 0 ? prefix : "") + chunk + (end < len ? suffix : "");
    const buf = mainThreadUtf8Encoder.encode(text).buffer;
    parts.push(buf);
    const now = performance.now();
    sizer.record(end - start, now - t0);
    start = end;

    if (onProgress) {
      encodedBytes += buf.byteLength;
      onProgress({
        completedRows: start,
        totalRows: len,
        encodedBytes,
        ratio: start / len,
      });
    }

    if (start < len && now - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
      await yieldMacrotask();
      throwIfAborted(signal);
      sliceStart = performance.now();
    }
  }

  return new Blob(parts, { type: mimeType });
}

async function postEncodeRanges(
  len: number,
  maxRows: number,
  checkActive: () => void,
  postRange: (start: number, end: number) => void,
  initialRows = ENCODE_INITIAL_CHUNK_ROWS
): Promise<void> {
  const sizer = createAdaptiveChunkSizer(
    initialRows,
    Math.min(maxRows, ENCODE_MIN_CHUNK_ROWS),
    maxRows,
    ENCODE_ADAPTIVE_TARGET_MS
  );
  let sliceStart = performance.now();
  for (let start = 0; start < len; ) {
    const end = Math.min(start + sizer.nextSize(), len);
    const before = performance.now();
    postRange(start, end);
    const now = performance.now();
    sizer.record(end - start, now - before);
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
) => EncodePayload;

function needsEncodeCoercion(value: unknown): boolean {
  return value != null && typeof value !== "boolean" && typeof value !== "number" && typeof value !== "string";
}

function encodeCellPrimitive(value: unknown): unknown {
  // The default encoder quotes String(value) for objects, functions, symbols and bigints.
  // Convert them before structured clone can reject them or discard their prototype.
  return needsEncodeCoercion(value) ? String(value) : value;
}

function promoteEncodeColumn(column: EncodeScratchColumn, index: number, value: unknown): unknown[] {
  const mixed = column instanceof Float64Array ? Array.from(column.subarray(0, index)) : column;
  mixed[index] = encodeCellPrimitive(value);
  return mixed;
}

function createEncodeRowBatch(
  sample: ClientCSVEncodeRow,
  header: ResolvedEncodeOptions["header"],
  maxRows: number,
  project: boolean
): EncodeRowBatch {
  const keys = extractObjectKeys(sample, header) ?? undefined;
  const cloneRows: EncodeRowBatch = (rows, start, end) => ({
    type: "encode",
    data: start === 0 && end === rows.length ? rows : rows.slice(start, end),
    keys,
  });
  const arrayRows = Array.isArray(sample);
  const width = arrayRows ? sample.length : keys?.length;
  if (!project || width === undefined) return cloneRows;

  // The array header labels have no bearing on the width of an array row.
  const fields = keys ?? Array.from({ length: width }, (_, index) => index);
  const projectBatch = createProjectedEncodeBatch(sample, fields, keys, maxRows);
  return (rows, start, end) => {
    if (arrayRows) {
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
          return { type: "encode", data };
        }
      }
    }
    return projectBatch(rows, start, end);
  };
}

function createProjectedEncodeBatch(
  sample: ClientCSVEncodeRow, fields: readonly (string | number)[], keys: readonly string[] | undefined, maxRows: number
): EncodeRowBatch {
  const genericBatch: EncodeRowBatch = (rows, start, end) => {
    const columns = fields.map(() => [] as unknown[]);
    for (let r = start; r < end; r++) {
      const row = rows[r] as Record<string, unknown>;
      for (let c = 0; c < fields.length; c++) columns[c]!.push(encodeCellPrimitive(row[fields[c]!]));
    }
    return { type: "encode-columnar", keys: keys ?? [], columns, rowCount: end - start };
  };
  if (fields.length > 64) return genericBatch;
  let columns: EncodeScratchColumn[];
  try {
    columns = fields.map(key =>
      typeof Object.getOwnPropertyDescriptor(sample, key)?.value === "number" ? new Float64Array(maxRows) : []
    );
  } catch {
    // A proxy may allow field access while rejecting descriptor inspection.
    columns = fields.map(() => []);
  }
  const load = fields.map((_, c) => `let c${c} = columns[${c}];`).join("\n");
  const read = fields.map((key, c) => `const v${c} = row[${JSON.stringify(key)}];`).join("\n");
  const copy = fields.map((_, c) => {
    // Keep numeric reads and writes in the same loop so V8 can copy an unboxed double.
    return columns[c] instanceof Float64Array
      ? `if (typeof v${c} === "number") c${c}[i] = v${c}; else c${c} = promote(c${c}, i, v${c});`
      : `c${c}[i] = typeof v${c} === "string" ? v${c} : primitive(v${c});`;
  }).join("\n");
  const save = fields.map((_, c) => `columns[${c}] = c${c};`).join("\n");
  let write: (
    rows: readonly ClientCSVEncodeRow[], start: number, end: number, columns: EncodeScratchColumn[],
    primitive: typeof encodeCellPrimitive, promote: typeof promoteEncodeColumn
  ) => void;
  try {
    write = new Function(
      "rows", "start", "end", "columns", "primitive", "promote",
      `${load}\nfor (let r = start, i = 0; r < end; r++, i++) { const row = rows[r]; ${read} ${copy} }\n${save}`
    ) as typeof write;
  } catch {
    return genericBatch;
  }
  return (rows, start, end) => {
    write(rows, start, end, columns, encodeCellPrimitive, promoteEncodeColumn);
    const rowCount = end - start;
    // postMessage snapshots these vectors synchronously. Reuse their storage for the next batch.
    const slices = columns.map(column => {
      if (column instanceof Float64Array) return column.subarray(0, rowCount);
      column.length = rowCount;
      return column;
    });
    return { type: "encode-columnar", keys: keys ?? [], columns: slices, rowCount };
  };
}

function encodeArrayInWorkerPool(
  workers: Worker[],
  data: readonly ClientCSVEncodeRow[],
  coreOptions: CSVOptions,
  resolvedOpts: ResolvedEncodeOptions,
  mimeType: string,
  project: boolean,
  signal?: AbortSignal,
  onProgress?: ClientCSVOptions["onProgress"]
): Promise<Blob> {
  const len = data.length;
  const maxRows = Math.max(
    ENCODE_MIN_CHUNK_ROWS,
    Math.min(ENCODE_WORKER_MAX_CHUNK_ROWS, Math.ceil(len / (workers.length * 8)))
  );
  // Core samples selected cells before it encodes materialized rows. Preserve those reads for getters.
  const keys = project ? createEncodeSession(data, resolvedOpts, DEFAULT_SERIALIZE).objectKeys : null;
  const batch = createEncodeRowBatch(data[0]!, keys ?? resolvedOpts.header, maxRows, project);
  return runWorkerEncode(workers, coreOptions, mimeType, len, signal, onProgress, (post, check) =>
    postEncodeRanges(len, maxRows, check, (start, end) => {
      post(batch(data, start, end), end === len);
    })
  );
}

async function encodeColumnarOnMainThread(
  columns: readonly (Float64Array | readonly unknown[])[],
  keys: readonly string[],
  rowCount: number,
  resolvedOpts: ResolvedEncodeOptions,
  mimeType: string,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void
): Promise<Blob> {
  throwIfAborted(signal);
  if (rowCount === 0) {
    return new Blob([], { type: mimeType });
  }

  const session = createColumnarEncodeSession(
    columns,
    keys,
    rowCount,
    resolvedOpts,
    DEFAULT_SERIALIZE
  );
  if (rowCount <= ENCODE_INLINE_ROWS) {
    const blob = new Blob([session.encodeRange(0, rowCount, true)], { type: mimeType });
    if (onProgress) {
      onProgress({
        completedRows: rowCount,
        totalRows: rowCount,
        encodedBytes: blob.size,
        ratio: 1,
      });
    }
    return blob;
  }

  const { prefix, suffix } = splitEncodeLineDelimiter(session.lineDelimiter);
  const parts: ArrayBuffer[] = [];
  const sizer = createAdaptiveChunkSizer(
    ENCODE_SLICE_ROWS,
    ENCODE_MIN_CHUNK_ROWS,
    ENCODE_MAX_CHUNK_ROWS,
    ENCODE_ADAPTIVE_TARGET_MS
  );
  let sliceStart = performance.now();
  let encodedBytes = 0;

  for (let start = 0; start < rowCount; ) {
    const end = Math.min(start + sizer.nextSize(), rowCount);
    const t0 = performance.now();
    const chunk = session.encodeRange(start, end, start === 0);
    const text = (start > 0 ? prefix : "") + chunk + (end < rowCount ? suffix : "");
    const buf = mainThreadUtf8Encoder.encode(text).buffer;
    parts.push(buf);
    const now = performance.now();
    sizer.record(end - start, now - t0);
    start = end;

    if (onProgress) {
      encodedBytes += buf.byteLength;
      onProgress({
        completedRows: start,
        totalRows: rowCount,
        encodedBytes,
        ratio: start / rowCount,
      });
    }

    if (start < rowCount && now - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
      await yieldMacrotask();
      throwIfAborted(signal);
      sliceStart = performance.now();
    }
  }

  return new Blob(parts, { type: mimeType });
}

function usingBundledWorkers(workers: Worker[]): boolean {
  // Custom worker URLs can share the pool with a concurrent caller.
  const bundledURL = resolveWorkerUrl().href;
  return workers.every(worker => workerURLs.get(worker) === bundledURL);
}

function encodeColumnarInWorkerPool(
  workers: Worker[],
  columns: readonly (Float64Array | readonly unknown[])[],
  keys: readonly string[],
  rowCount: number,
  coreOptions: CSVOptions,
  mimeType: string,
  signal?: AbortSignal,
  onProgress?: ClientCSVOptions["onProgress"]
): Promise<Blob> {
  // Custom worker URLs can share the pool with a concurrent caller.
  const bundledURL = resolveWorkerUrl().href;
  const packColumns = workers.every(worker => workerURLs.get(worker) === bundledURL);
  const isNumeric = columns.every(col => col instanceof Float64Array);
  const bytesPerRow = Float64Array.BYTES_PER_ELEMENT * columns.length;
  const maxRows = isNumeric
    ? Math.max(1, Math.min(Math.ceil(rowCount / workers.length), Math.floor(ENCODE_NUMERIC_SLICE_BYTES / bytesPerRow)))
    : Math.max(ENCODE_MIN_CHUNK_ROWS, Math.min(ENCODE_MAX_CHUNK_ROWS, Math.ceil(rowCount / (workers.length * 4))));
  return runWorkerEncode(workers, coreOptions, mimeType, rowCount, signal, onProgress, (post, check) =>
    postEncodeRanges(
      rowCount, maxRows, check,
      (start, end) => {
        const transfer: Transferable[] = [];
        const sliced = columns.map(col => sliceEncodeColumn(col, start, end, transfer, packColumns));
        post(
          { type: "encode-columnar", columns: sliced, keys, rowCount: end - start },
          end === rowCount,
          transfer
        );
      },
      isNumeric ? maxRows : ENCODE_INITIAL_CHUNK_ROWS
    )
  );
}

async function encodeIterableOnMainThread(
  input: Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
  resolvedOpts: ResolvedEncodeOptions,
  mimeType: string,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void
): Promise<Blob> {
  throwIfAborted(signal);
  const { prefix, suffix } = splitEncodeLineDelimiter(resolvedOpts.lineDelimiter);
  const parts: ArrayBuffer[] = [];
  let batch: ClientCSVEncodeRow[] = [];
  let objectKeys: string[] | null | undefined;
  let isFirstBatch = true;
  let sliceStart = performance.now();
  let completedRows = 0;
  let encodedBytes = 0;

  const flushBatch = (last = false) => {
    // Keep one row when a non-final chunk needs the next separator's leading code unit.
    const keep = !last && suffix ? 1 : 0;
    const batchLen = batch.length - keep;
    if (batchLen === 0) return;
    if (objectKeys === undefined) {
      objectKeys = extractObjectKeys(batch[0], resolvedOpts.header);
    }
    const session = createEncodeSession(batch, resolvedOpts, DEFAULT_SERIALIZE, objectKeys);
    const chunk = session.encodeRange(0, batchLen, isFirstBatch);
    const text = (isFirstBatch ? "" : prefix) + chunk + (last ? "" : suffix);
    const buf = mainThreadUtf8Encoder.encode(text).buffer;
    isFirstBatch = false;
    parts.push(buf);
    if (onProgress) {
      completedRows += batchLen;
      encodedBytes += buf.byteLength;
      onProgress({
        completedRows,
        encodedBytes,
      });
    }
    batch = keep ? [batch[batchLen]!] : [];
  };

  if (typeof (input as AsyncIterable<ClientCSVEncodeRow>)[Symbol.asyncIterator] === "function") {
    for await (const row of input as AsyncIterable<ClientCSVEncodeRow>) {
      throwIfAborted(signal);
      batch.push(row);
      if (batch.length >= ENCODE_SLICE_ROWS) {
        flushBatch();
        if (performance.now() - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
          await yieldMacrotask();
          throwIfAborted(signal);
          sliceStart = performance.now();
        }
      }
    }
  } else {
    for (const row of input as Iterable<ClientCSVEncodeRow>) {
      throwIfAborted(signal);
      batch.push(row);
      if (batch.length >= ENCODE_SLICE_ROWS) {
        flushBatch();
        if (performance.now() - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
          await yieldMacrotask();
          throwIfAborted(signal);
          sliceStart = performance.now();
        }
      }
    }
  }

  flushBatch(true);
  return new Blob(parts, { type: mimeType });
}

function encodeIterableInWorkerPool(
  workers: Worker[],
  input: Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
  coreOptions: CSVOptions,
  resolvedOpts: ResolvedEncodeOptions,
  mimeType: string,
  project: boolean,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void
): Promise<Blob> {
  return runWorkerEncode(workers, coreOptions, mimeType, undefined, signal, onProgress, async (post, check) => {
    const { suffix } = splitEncodeLineDelimiter(resolvedOpts.lineDelimiter);
    const batch: ClientCSVEncodeRow[] = [];
    let batchLen = 0;
    let encodeBatch: EncodeRowBatch | undefined;
    let sliceStart = performance.now();
    const dispatchBatch = (last = false) => {
      if (batchLen === 0) return;
      const keep = !last && suffix ? 1 : 0;
      const next = batch[batchLen - 1]!;
      batch.length = batchLen - keep;
      encodeBatch ??= createEncodeRowBatch(batch[0]!, resolvedOpts.header, ENCODE_WORKER_CHUNK_ROWS, project);
      post(encodeBatch(batch, 0, batch.length), last);
      if (keep) batch[0] = next;
      batchLen = keep;
    };

    if (typeof (input as AsyncIterable<ClientCSVEncodeRow>)[Symbol.asyncIterator] === "function") {
      for await (const row of input as AsyncIterable<ClientCSVEncodeRow>) {
        check();
        batch[batchLen++] = row;
        if (batchLen >= ENCODE_WORKER_CHUNK_ROWS) {
          dispatchBatch();
          if (performance.now() - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
            await yieldMacrotask();
            check();
            sliceStart = performance.now();
          }
        }
      }
    } else {
      for (const row of input as Iterable<ClientCSVEncodeRow>) {
        check();
        batch[batchLen++] = row;
        if (batchLen >= ENCODE_WORKER_CHUNK_ROWS) {
          dispatchBatch();
          if (performance.now() - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
            await yieldMacrotask();
            check();
            sliceStart = performance.now();
          }
        }
      }
    }

    dispatchBatch(true);
  });
}

export async function encode(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): Promise<Blob> {
  const signal = options?.signal;
  const onProgress = options?.onProgress;
  throwIfAborted(signal);

  const isArray = Array.isArray(data);
  const isColumnar = !isArray && isColumnarInput(data);
  const isAsyncIter =
    !isArray &&
    !isColumnar &&
    data != null &&
    typeof data === "object" &&
    typeof (data as AsyncIterable<ClientCSVEncodeRow>)[Symbol.asyncIterator] === "function";
  const isSyncIter =
    !isArray &&
    !isColumnar &&
    !isAsyncIter &&
    data != null &&
    typeof data === "object" &&
    typeof (data as Iterable<ClientCSVEncodeRow>)[Symbol.iterator] === "function";

  if (!isArray && !isColumnar && !isAsyncIter && !isSyncIter) {
    throw new Error("Incompatible format!");
  }

  const coreOptions = extractCoreOptions(options);
  const resolvedOpts = resolveEncodeOptions(coreOptions);
  const mimeType = getEncodeMimeType(resolvedOpts.cellDelimiter);

  if (isArray && data.length === 0) {
    return new Blob([], { type: mimeType });
  }

  const columnarLayout = isColumnar
    ? extractColumnarLayout(data, resolvedOpts.header)
    : null;
  if (columnarLayout !== null && columnarLayout.rowCount === 0) {
    return new Blob([], { type: mimeType });
  }

  const mode = options?.worker ?? "auto";
  const hasWorkerGlobal = typeof Worker !== "undefined";
  const hasFnCast = hasCustomCastFunctions(options?.cast);

  if (mode === true) {
    if (!hasWorkerGlobal) {
      throw new Error("Web Workers are not available in this environment.");
    }
    if (hasFnCast) {
      throw new Error(
        "Custom cast functions cannot be used with worker: true because functions cannot be cloned across postMessage."
      );
    }
  }

  let useWorker = false;
  let strict = false;
  if (mode === true) {
    useWorker = true;
    strict = true;
  } else if (mode === "auto") {
    if (hasWorkerGlobal && !hasFnCast) {
      if (isArray) {
        useWorker =
          data.length >= ENCODE_AUTO_WORKER_ROWS ||
          estimateEncodeByteSize(data, extractObjectKeys(data[0], resolvedOpts.header) ?? undefined) >= ENCODE_AUTO_WORKER_BYTES;
      } else if (columnarLayout !== null) {
        useWorker =
          columnarLayout.rowCount >= ENCODE_AUTO_WORKER_ROWS ||
          estimateColumnarByteSize(columnarLayout.columns, columnarLayout.rowCount) >=
            ENCODE_AUTO_WORKER_BYTES;
      } else {
        useWorker = true;
      }
    }
  } else if (typeof mode === "number") {
    if (hasWorkerGlobal && !hasFnCast) {
      if (isArray) {
        useWorker = estimateEncodeByteSize(data) >= mode;
      } else if (columnarLayout !== null) {
        useWorker =
          estimateColumnarByteSize(columnarLayout.columns, columnarLayout.rowCount) >= mode;
      } else {
        useWorker = true;
      }
    }
  }

  if (useWorker) {
    const idleTimeoutMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
    const workerUrl = resolveWorkerUrl(options?.workerUrl);
    const targetWorkers =
      columnarLayout !== null
        ? Math.max(
            1,
            Math.min(
              getColumnarEncodePoolSize(),
              Math.ceil(columnarLayout.rowCount / ENCODE_INITIAL_CHUNK_ROWS)
            )
          )
        : Math.max(
            1,
            Math.min(
              getEncodePoolSize(),
              isArray ? Math.ceil(data.length / ENCODE_WORKER_CHUNK_ROWS) : ENCODE_MAX_WORKERS
            )
          );

    let workers: Worker[];
    try {
      workers = getOrCreateWorkerPool(workerUrl, idleTimeoutMs, targetWorkers);
    } catch (err) {
      if (strict) throw err;
      if (columnarLayout !== null) {
        return encodeColumnarOnMainThread(
          columnarLayout.columns,
          columnarLayout.keys,
          columnarLayout.rowCount,
          resolvedOpts,
          mimeType,
          signal,
          onProgress
        );
      }
      return isArray
        ? encodeArrayOnMainThread(data, resolvedOpts, mimeType, signal, onProgress)
        : encodeIterableOnMainThread(
            data as Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
            resolvedOpts,
            mimeType,
            signal,
            onProgress
          );
    }

    if (columnarLayout !== null) {
      return encodeColumnarInWorkerPool(
        workers,
        columnarLayout.columns,
        columnarLayout.keys,
        columnarLayout.rowCount,
        coreOptions,
        mimeType,
        signal,
        onProgress
      );
    }
    const project = mode === "auto" && !Array.isArray(resolvedOpts.cast) && usingBundledWorkers(workers);
    return isArray
      ? encodeArrayInWorkerPool(workers, data, coreOptions, resolvedOpts, mimeType, project, signal, onProgress)
      : encodeIterableInWorkerPool(
          workers,
          data as Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
          coreOptions,
          resolvedOpts,
          mimeType,
          project,
          signal,
          onProgress
        );
  }

  if (columnarLayout !== null) {
    return encodeColumnarOnMainThread(
      columnarLayout.columns,
      columnarLayout.keys,
      columnarLayout.rowCount,
      resolvedOpts,
      mimeType,
      signal,
      onProgress
    );
  }
  return isArray
    ? encodeArrayOnMainThread(data, resolvedOpts, mimeType, signal, onProgress)
    : encodeIterableOnMainThread(
        data as Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
        resolvedOpts,
        mimeType,
        signal,
        onProgress
      );
}
