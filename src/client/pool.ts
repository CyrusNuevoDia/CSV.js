import { BooleanColumn } from "../parallel/boolean-column";
import { StringColumn } from "../parallel/string-column";
import { parse as coreParse } from "../parse/index";
import { parse as coreStreamParse } from "../stream";
import { DEFAULT_DESERIALIZE } from "../parse/cast";
import { createStringStreamState, parseStringChunk } from "../parse/string";
import { parseBytesJS, skipRowsBytes } from "../parse/bytes";
import { getWASMSIMDScanner, WASM_CROSSOVER_BYTES } from "../parse/wasm-simd";
import { createObjectRowBuilder } from "../parse/row-builder";
import { detectCellDelimiterBytes, detectLineDelimiterBytes } from "../parse/detect";
import {
  createColumnarEncodeSession,
  createEncodeSession,
  defaultEncodeHeader,
  DEFAULT_SERIALIZE,
  extractColumnarLayout,
  isColumnarInput,
  type CSVColumnarEncodeInput,
} from "../stringify";
import type {
  ClientToWorkerMessage,
  ColumnPart,
  PackedRows,
  SpanBatch,
  EncodeColumnSlice,
  EncodePayload,
  WorkerToClientMessage,
} from "./worker";
import type {
  CSVCastOption,
  CSVColumnData,
  CSVColumnarResult,
  CSVOptions,
  ResolvedEncodeOptions,
  ResolvedParseOptions,
} from "../types";

// Keep span sentinel constants identical to ./client-worker without importing runtime worker code into client.mjs.
const SPAN_FALSE = 0x3ffc;
const SPAN_TRUE = 0x3ffd;
const SPAN_NUM = 0x3ffe;
const SPAN_OTHER_LEN = 0x3fff;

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
  packed?: boolean;
  idleTimeoutMs?: number;
  signal?: AbortSignal;
  workerUrl?: string | URL;
  onProgress?: (progress: ClientCSVEncodeProgress) => void;
}

const DEFAULT_WORKER_THRESHOLD = 3 * 1024 * 1024;
const DEFAULT_IDLE_TIMEOUT_MS = 10_000;
const STREAM_BATCH_SIZE = 2000;
const MAX_POOL_SIZE = 8;
const STREAM_WORKERS = MAX_POOL_SIZE;
const STREAM_FRAME_BUDGET_MS = 7.0;
const EMPTY_STRINGS: readonly string[] = [];
const MIN_SLICE_BYTES = 512 * 1024;
const HEAD_SAMPLE_BYTES = 64 * 1024;
const BOUNDARY_PROBE_BYTES = 4096;
// V8's string parser avoids the WASM setup cost on small ASCII file uploads.
const INLINE_TEXT_MAX_BYTES = 64 * 1024;
const INLINE_QUOTED_MIN_BYTES = 256 * 1024;
const INLINE_SPLIT_MIN_BYTES = 1.5 * 1024 * 1024;
const INLINE_ADAPTIVE_SPLIT_MS = 5.0;
const INLINE_FRAME_BUDGET_MS = 9.0;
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
const ENCODE_MAX_WORKERS = 8;
const ENCODE_FRAME_BUDGET_MS = 8.0;

const mainThreadUtf8Encoder = new TextEncoder();
const inlineUTF8Decoder = new TextDecoder();

interface PendingParseRequest {
  kind: "parse";
  resolve: (value: unknown) => void;
  reject: (err: unknown) => void;
  onUnsafe?: () => void;
  cleanup: () => void;
}

interface StreamMetaInfo {
  canSplit: boolean;
  options?: CSVOptions;
  delimCode?: number;
  headers?: string[];
}

interface PendingStreamRequest {
  kind: "stream";
  onBatch: (rows: unknown[] | PackedRows | SpanBatch, startIndex: number, headOffset?: number) => void;
  onMeta?: (meta: StreamMetaInfo) => void;
  onEnd: () => void;
  onUnsafe?: (offset?: number) => void;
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
let nextEncodeConfigId = 1;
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

function getPreloadPoolWorkerCount(
  input: ClientCSVInput,
  coreOptions: CSVOptions,
  workerUrl: URL
): number {
  if (!isBlobInput(input) || workerUrl.href !== resolveWorkerUrl().href) return 0;
  const totalSize = input.size;
  if (
    totalSize < DEFAULT_WORKER_THRESHOLD ||
    !hasStandardDelimiters(coreOptions) ||
    (coreOptions.skip !== undefined && coreOptions.skip > 0) ||
    coreOptions.limit !== undefined
  ) {
    return 0;
  }
  const maxSlices = Math.min(getTargetPoolSize(), Math.floor(totalSize / MIN_SLICE_BYTES));
  return maxSlices >= 2 ? maxSlices : 0;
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
      key === "packed" ||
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
      req.onUnsafe(msg.offset);
    } else if (req.kind === "parse") {
      req.reject(new Error("Unsafe parallel slice boundary"));
    } else {
      req.onError(new Error("Unsafe parallel slice boundary"));
    }
    scheduleIdleTerminate(lastIdleTimeoutMs);
    return;
  }

  if (msg.type === "stream-meta") {
    if (req.kind === "stream") {
      req.onMeta?.(msg);
    }
    return;
  }

  if (msg.type === "stream-batch") {
    if (req.kind === "stream") {
      req.onBatch(msg.rows, msg.startIndex, msg.headOffset);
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
  const cell = options.delimiter;
  const line = options.newline;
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
  const explicitLine = coreOptions.newline;
  const explicitCell = coreOptions.delimiter;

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
  let header = coreOptions.header ?? true;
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
    }, DEFAULT_DESERIALIZE) as string[][];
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
    workerOptions: { ...coreOptions, header, delimiter: cellDelim, newline: lineDelim },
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
    // Keep cross-slice mixed primitive columns strictly column-typed as string[]
    if (!(out instanceof Float64Array) && total > 0) {
      let hasStr = false;
      let hasNum = false;
      let hasBool = false;
      let hasOther = false;
      for (let i = 0; i < total; i++) {
        const t = typeof out[i];
        if (t === "string") hasStr = true;
        else if (t === "number") hasNum = true;
        else if (t === "boolean") hasBool = true;
        else if (t !== "undefined") {
          hasOther = true;
          break;
        }
      }
      if (!hasOther && (hasNum || (hasStr && hasBool))) {
        for (let i = 0; i < total; i++) {
          const v = out[i];
          if (v !== undefined && typeof v !== "string") out[i] = String(v);
        }
      }
    }
    columns[c] = out;
  }
  // fromEntries also defines "__proto__" as an ordinary own property.
  return keys ? Object.fromEntries(keys.map((key, c) => [key, columns[c]!])) : columns;
}

function packStringArray(arr: readonly string[]): StringColumn {
  const len = arr.length;
  const offsets = new Uint32Array(len + 1);
  let totalBytes = 0;
  for (let i = 0; i < len; i++) {
    const s = arr[i];
    if (s) totalBytes += s.length * 3;
  }
  const encodedParts: Uint8Array[] = [];
  let buf = new Uint8Array(Math.min(totalBytes || 16, 4 * 1024 * 1024));
  let pos = 0;
  for (let i = 0; i < len; i++) {
    const s = arr[i] ?? "";
    const bytes = mainThreadUtf8Encoder.encode(s);
    if (pos + bytes.byteLength > buf.length) {
      const next = new Uint8Array(Math.max(buf.length * 2, pos + bytes.byteLength));
      next.set(buf.subarray(0, pos), 0);
      buf = next;
    }
    buf.set(bytes, pos);
    pos += bytes.byteLength;
    offsets[i + 1] = pos;
  }
  void encodedParts;
  return new StringColumn([{ data: buf.subarray(0, pos), offsets, startRow: 0, length: len }]);
}

function packBooleanArray(arr: readonly boolean[]): BooleanColumn {
  const len = arr.length;
  const bits = new Uint8Array((len + 7) >>> 3);
  for (let i = 0; i < len; i++) {
    if (arr[i]) bits[i >>> 3]! |= 1 << (i & 7);
  }
  return new BooleanColumn([{ bits, startRow: 0, length: len }]);
}

function maybePackColumnarStrings<T>(result: T, options?: ClientCSVOptions): T {
  if (options?.layout !== "columns" || !options?.packed) return result;
  const convert = (col: unknown): unknown => {
    if (!Array.isArray(col) || col.length === 0) return col;
    const first = col[0];
    if (typeof first === "string") {
      for (let i = 1; i < col.length; i++) {
        if (typeof col[i] !== "string") return col;
      }
      return packStringArray(col as string[]);
    }
    if (typeof first === "boolean") {
      for (let i = 1; i < col.length; i++) {
        if (typeof col[i] !== "boolean") return col;
      }
      return packBooleanArray(col as boolean[]);
    }
    return col;
  };
  if (Array.isArray(result)) {
    return result.map(convert) as unknown as T;
  }
  if (result && typeof result === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(result as Record<string, unknown>)) {
      if (k === "__proto__") {
        Object.defineProperty(out, "__proto__", {
          value: convert(v),
          enumerable: true,
          writable: true,
          configurable: true,
        });
      } else {
        out[k] = convert(v);
      }
    }
    return out as T;
  }
  return result;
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

function peelInlineHeader(bytes: Uint8Array, coreOptions: CSVOptions) {
  const length = bytes.length;
  const head = bytes.subarray(0, Math.min(length, HEAD_SAMPLE_BYTES));
  const bomOffset =
    head.length >= 3 && head[0] === 0xef && head[1] === 0xbb && head[2] === 0xbf ? 3 : 0;
  if (bomOffset >= head.length) return null;

  const explicitLine = coreOptions.newline;
  const explicitCell = coreOptions.delimiter;
  const lineDelim = explicitLine || detectLineDelimiterBytes(head);
  if (lineDelim === "\r") return null;
  const cellDelim = explicitCell || detectCellDelimiterBytes(head, lineDelim);
  if (cellDelim.length !== 1 || cellDelim.charCodeAt(0) >= 128) return null;

  const first = head[bomOffset]!;
  if (first === 10 || first === 13) return null;

  const delimByte = cellDelim.charCodeAt(0);
  if (delimByte === 34) return null;

  let quoted = false;
  let atFieldStart = true;
  let headerEnd = -1;
  for (let i = bomOffset; i < head.length; i++) {
    const b = head[i]!;
    if (quoted) {
      if (b === 34) {
        if (i + 1 < head.length && head[i + 1] === 34) i++;
        else quoted = false;
      }
      continue;
    }
    if (atFieldStart && b === 34) {
      quoted = true;
      atFieldStart = false;
    } else if (b === delimByte) {
      atFieldStart = true;
    } else if (b === 10) {
      headerEnd = i + 1;
      break;
    } else if (b === 13) {
      headerEnd = i + 1 < head.length && head[i + 1] === 10 ? i + 2 : i + 1;
      break;
    } else {
      atFieldStart = false;
    }
  }
  if (headerEnd < 0 || headerEnd >= length || bytes[headerEnd] === 0xef) return null;
  if (length - headerEnd < WASM_CROSSOVER_BYTES || !hasContent(head, headerEnd)) return null;

  const parsedHeaders = (
    parseBytesJS(
      bytes.subarray(0, headerEnd),
      { header: false, cast: false, cellDelimiter: cellDelim, lineDelimiter: lineDelim },
      DEFAULT_DESERIALIZE
    ) as string[][]
  )[0];
  if (!parsedHeaders || parsedHeaders.length === 0) return null;

  return {
    dataStart: headerEnd,
    options: { ...coreOptions, header: parsedHeaders, delimiter: cellDelim, newline: lineDelim },
  };
}

function isInlineBoundarySafe(bytes: Uint8Array, start: number, end: number, delimCode: number): boolean {
  const firstQuote = bytes.indexOf(34, start);
  if (firstQuote < 0 || firstQuote >= end) return true;
  let lastQuote = -1;
  for (let i = end - 1; i >= firstQuote; i--) {
    if (bytes[i] === 34) {
      lastQuote = i;
      break;
    }
  }
  if (lastQuote > start) {
    const prev = bytes[lastQuote - 1]!;
    if (prev !== delimCode && prev !== 34 && prev !== 10 && prev !== 13) return true;
  }
  let state = 0;
  for (let i = start; i < end; i++) {
    const b = bytes[i]!;
    if (state === 2) {
      if (b === 34) {
        if (i + 1 < end && bytes[i + 1] === 34) i++;
        else state = 3;
      }
      continue;
    }
    if (b === delimCode || b === 10 || b === 13) {
      state = 0;
      continue;
    }
    if (state === 0) state = b === 34 ? 2 : 1;
    else if (b === 34) return false;
  }
  return state !== 2;
}

async function parseLargeInlineBytes<T>(
  bytes: Uint8Array,
  bodyStart: number,
  options: CSVOptions,
  delimCode: number,
  signal?: AbortSignal
): Promise<T[]> {
  const length = bytes.length;
  const span = length - bodyStart;
  const crlf = options.newline === "\r\n";
  const validCut = (c: number, prev: number) =>
    c > prev &&
    c < length &&
    (!crlf || (c >= 2 && bytes[c - 2] === 13)) &&
    bytes[c] !== 0xef &&
    bytes[c] !== 10 &&
    bytes[c] !== 13;

  const c1 = bytes.indexOf(10, bodyStart + Math.floor(span * 0.25)) + 1;
  const canQuarter =
    validCut(c1, bodyStart) &&
    hasContent(bytes, c1) &&
    isInlineBoundarySafe(bytes, bodyStart, c1, delimCode);

  const rows: T[] = [];
  if (!canQuarter) {
    const target = bodyStart > 0 ? bytes.subarray(bodyStart) : bytes;
    coreStreamParse<T>(target, options, row => rows.push(row));
    return rows;
  }

  let turnStart = performance.now();
  coreStreamParse<T>(bytes.subarray(bodyStart, c1), options, row => rows.push(row));
  const dt0 = performance.now() - turnStart;
  if (dt0 < INLINE_ADAPTIVE_SPLIT_MS) {
    coreStreamParse<T>(bytes.subarray(c1), options, row => rows.push(row));
    return rows;
  }

  // Slow/throttled CPU: yield cleanly after the first quarter, then split the rest to stay within 16ms rAF.
  await yieldMacrotask();
  throwIfAborted(signal);
  turnStart = performance.now();

  const c2 = bytes.indexOf(10, bodyStart + Math.floor(span * 0.5)) + 1;
  const c3 = c2 > c1 ? bytes.indexOf(10, bodyStart + Math.floor(span * 0.75)) + 1 : 0;
  const canSplitTail =
    validCut(c2, c1) &&
    validCut(c3, c2) &&
    hasContent(bytes, c3) &&
    isInlineBoundarySafe(bytes, c1, c2, delimCode) &&
    isInlineBoundarySafe(bytes, c2, c3, delimCode);

  if (!canSplitTail) {
    coreStreamParse<T>(bytes.subarray(c1), options, row => rows.push(row));
    return rows;
  }

  const tailCuts = [c1, c2, c3, length];
  for (let k = 0; k < 3; k++) {
    coreStreamParse<T>(bytes.subarray(tailCuts[k]!, tailCuts[k + 1]!), options, row => rows.push(row));
    if (k < 2 && performance.now() - turnStart >= INLINE_FRAME_BUDGET_MS) {
      await yieldMacrotask();
      throwIfAborted(signal);
      turnStart = performance.now();
    }
  }
  return rows;
}

async function parseOnMainThread<T>(
  input: ClientCSVInput,
  coreOptions: CSVOptions,
  signal?: AbortSignal
): Promise<T[]> {
  throwIfAborted(signal);
  if (!isBlobInput(input)) return coreParse<T>(input, coreOptions);

  const cell = coreOptions.delimiter;
  const standardRows = coreOptions.layout !== "columns" && coreOptions.skip === undefined &&
    coreOptions.limit === undefined && coreOptions.columns === undefined && !Array.isArray(coreOptions.cast) &&
    (!cell || cell === "," || cell === "\t") && hasStandardDelimiters(coreOptions);

  if (standardRows && input.size <= INLINE_TEXT_MAX_BYTES) {
    const text = await input.text();
    throwIfAborted(signal);
    // Equal lengths exclude multibyte input and a consumed BOM. U+FFFD excludes malformed bytes.
    if (text.length === input.size && !text.includes("\uFFFD")) {
      return coreParse<T>(text, coreOptions);
    }
  }

  const bytes = new Uint8Array(await input.arrayBuffer());
  throwIfAborted(signal);

  const length = bytes.length;
  if (!standardRows || length < WASM_CROSSOVER_BYTES || length >= DEFAULT_WORKER_THRESHOLD) {
    return coreParse<T>(bytes, coreOptions);
  }
  if (length <= INLINE_TEXT_MAX_BYTES) {
    const text = inlineUTF8Decoder.decode(bytes);
    if (text.length === length && !text.includes("\uFFFD")) return coreParse<T>(text, coreOptions);
  } else if (
    (length >= INLINE_SPLIT_MIN_BYTES ||
      (length >= INLINE_QUOTED_MIN_BYTES && bytes.subarray(0, HEAD_SAMPLE_BYTES).indexOf(34) !== -1)) &&
    getWASMSIMDScanner() !== null
  ) {
    if ((coreOptions.header ?? true) === true) {
      // Providing the keys lets the first SIMD block use the compiled object reader.
      const head = peelInlineHeader(bytes, coreOptions);
      if (head) {
        if (length >= INLINE_SPLIT_MIN_BYTES) {
          const delimCode = (head.options.delimiter as string).charCodeAt(0);
          return parseLargeInlineBytes<T>(bytes, head.dataStart, head.options, delimCode, signal);
        }
        return coreParse<T>(bytes.subarray(head.dataStart), head.options);
      }
    } else if (coreOptions.header === false) {
      if (length >= INLINE_SPLIT_MIN_BYTES) {
        const sample = bytes.subarray(0, Math.min(length, HEAD_SAMPLE_BYTES));
        const explicitLine = coreOptions.newline;
        const explicitCell = coreOptions.delimiter;
        const lineDelim = explicitLine || detectLineDelimiterBytes(sample);
        const cellDelim = explicitCell || detectCellDelimiterBytes(sample, lineDelim);
        if (lineDelim !== "\r" && cellDelim.length === 1 && cellDelim.charCodeAt(0) < 128 && cellDelim.charCodeAt(0) !== 34) {
          return parseLargeInlineBytes<T>(
            bytes,
            0,
            { ...coreOptions, delimiter: cellDelim, newline: lineDelim },
            cellDelim.charCodeAt(0),
            signal
          );
        }
      }
      // Callback mode enables the compiled quoted-array reader once it knows the row width.
      const rows: T[] = [];
      coreStreamParse<T>(bytes, coreOptions, row => rows.push(row));
      return rows;
    }
  }
  return coreParse<T>(bytes, coreOptions);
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
    return maybePackColumnarStrings(
      await parseOnMainThread<T>(input, coreOptions, signal),
      options
    );
  }

  const idleTimeoutMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
  const workerUrl = resolveWorkerUrl(options?.workerUrl);

  try {
    if (coreOptions.layout !== "columns") {
      const preloadCount = getPreloadPoolWorkerCount(input, coreOptions, workerUrl);
      if (preloadCount > 0) {
        const workers = getParseWorkers(workerUrl, idleTimeoutMs, preloadCount);
        if (usingBundledWorkers(workers)) {
          const rows: T[] = [];
          await streamPreloadBlobCallback<T>(
            workers,
            input as Blob,
            coreOptions,
            workerUrl,
            idleTimeoutMs,
            signal,
            (row) => rows.push(row)
          );
          return rows;
        }
      }
    }

    const plan = await planParallelSlices(input, coreOptions, signal);
    if (plan && (isBlobInput(input) || input instanceof Uint8Array)) {
      const columnar = coreOptions.layout === "columns";
      const count = columnar ? plan.slices.length : Math.min(plan.slices.length, STREAM_WORKERS);
      const workers = getParseWorkers(workerUrl, idleTimeoutMs, count);
      if (columnar) {
        const columns = await parseColumnsInWorkerPool(workers, input, plan, signal);
        if (columns !== SLICE_UNSAFE_SENTINEL) {
          return maybePackColumnarStrings(columns as T[], options);
        }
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
    return maybePackColumnarStrings(
      await parseInWorker<T>(worker, payload, transfer, coreOptions, signal),
      options
    );
  } catch (error) {
    if (routing.strict || !(error instanceof WorkerStartupError)) throw error;
    return maybePackColumnarStrings(
      await parseOnMainThread<T>(input, coreOptions, signal),
      options
    );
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
  batches: (T[] | PackedRows | SpanBatch | undefined)[];
  batchHead: number;
  done: boolean;
  unsafe: boolean;
  unsafeOffset: number;
  headOffset: number;
  hasError: boolean;
  error: unknown;
}

function takeSlotBatch<T>(slot: SliceStreamSlot<T>): T[] | PackedRows | SpanBatch | undefined {
  const { batches } = slot;
  if (slot.batchHead >= batches.length) return undefined;
  const batch = batches[slot.batchHead]!;
  batches[slot.batchHead++] = undefined;
  if (slot.batchHead === batches.length) {
    batches.length = 0;
    slot.batchHead = 0;
  }
  return batch;
}

type UnpackRows = (batch: PackedRows) => unknown[];
type UnpackRowsCb = (batch: PackedRows, cb: (row: unknown, idx: number) => void, idx: number) => number;
type UnpackSpans = (batch: SpanBatch) => unknown[];
type UnpackSpansCb = (batch: SpanBatch, cb: (row: unknown, idx: number) => void, idx: number) => number;

const packedReaders = new Map<string, UnpackRows | null>();
const packedCbReaders = new Map<string, UnpackRowsCb | null>();
const spanReaders = new Map<string, UnpackSpans | null>();
const spanCbReaders = new Map<string, UnpackSpansCb | null>();
const spanHdrReaders = new WeakMap<readonly string[], Map<string, UnpackSpans | null>>();
const spanHdrCbReaders = new WeakMap<readonly string[], Map<string, UnpackSpansCb | null>>();

function cacheCompiledReader<V>(map: Map<string, V>, key: string, val: V): V {
  if (map.size >= 64) map.delete(map.keys().next().value!);
  map.set(key, val);
  return val;
}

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
  return cacheCompiledReader(packedReaders, key, reader);
}

function compilePackedCallback(width: number, mixed: boolean, headers?: readonly string[]): UnpackRowsCb | null {
  if (width > 32 || (headers && (headers.length !== width || headers.includes("__proto__")))) return null;
  const key = JSON.stringify([width, mixed, headers]);
  const cached = packedCbReaders.get(key);
  if (cached !== undefined) return cached;
  const reads: string[] = [];
  const values: string[] = [];
  for (let c = 0; c < width; c++) {
    const len = "n" + c;
    const span = `text.slice(offset, offset += ${len})`;
    reads.push(`const ${len} = lengths[i+${c}];`);
    const value = mixed ? `(${len} === 65535 ? other[next++] : ${span})` : span;
    values.push(headers ? `${JSON.stringify(headers[c])}: ${value}` : value);
  }
  const row = headers ? `{${values.join(",")}}` : `[${values.join(",")}]`;
  let reader: UnpackRowsCb | null = null;
  try {
    reader = new Function("batch", "cb", "idx", `
      const {text, lengths, other} = batch;
      const count = lengths.length / ${width};
      let offset = 0, next = 0;
      for (let r = 0, i = 0; r < count; r++, i += ${width}) {
        ${reads.join("\n")}
        cb(${row}, idx++);
      }
      return idx;
    `) as UnpackRowsCb;
  } catch {
    // Dynamic compilation may be blocked by CSP.
  }
  return cacheCompiledReader(packedCbReaders, key, reader);
}

function buildSpanExprs(
  width: number,
  otherMask: number,
  numMask: number,
  boolMask: number,
  headers?: readonly string[]
) {
  const reads: string[] = [];
  const values: string[] = [];
  for (let c = 0; c < width; c++) {
    const s = "s" + c;
    const a = "a" + c;
    const bit = 1 << (c < 31 ? c : 31);
    const hasOther = (otherMask & bit) !== 0;
    const hasNum = (numMask & bit) !== 0;
    const hasBool = (boolMask & bit) !== 0;
    reads.push(`const ${s} = spans[i+${c}];`);
    reads.push(`const ${a} = ${s} >>> 14;`);
    const sliceExpr = `text.slice(${a}, ${a} + (${s} & ${SPAN_OTHER_LEN}))`;
    let expr: string;
    if (!hasOther && !hasNum && !hasBool) {
      expr = sliceExpr;
    } else if (!hasBool) {
      expr = sliceExpr;
      if (hasOther) expr = `(${s} === ${SPAN_OTHER_LEN} ? other[next++] : ${expr})`;
      if (hasNum) expr = `(${s} === ${SPAN_NUM} ? nums[numNext++] : ${expr})`;
    } else {
      let special = `${s} === ${SPAN_TRUE}`;
      if (hasOther) special = `${s} === ${SPAN_OTHER_LEN} ? other[next++] : ${special}`;
      if (hasNum) special = `${s} === ${SPAN_NUM} ? nums[numNext++] : ${special}`;
      expr = `((${s} & ${SPAN_OTHER_LEN}) < ${SPAN_FALSE} ? ${sliceExpr} : ${special})`;
    }
    values.push((headers ? `${JSON.stringify(headers[c])}: ` : "") + expr);
  }
  return { reads: reads.join("\n"), row: headers ? `{${values.join(",")}}` : `[${values.join(",")}]` };
}

function compileSpanFn<V>(
  readers: Map<string, V | null>,
  hdrReaders: WeakMap<readonly string[], Map<string, V | null>>,
  width: number,
  otherMask: number,
  numMask: number,
  boolMask: number,
  headers: readonly string[] | undefined,
  buildFn: (reads: string, row: string) => V
): V | null {
  if (width > 32 || (headers && (headers.length !== width || headers.includes("__proto__")))) return null;
  let hdrMap: Map<string, V | null> | undefined;
  let fastKey = "";
  if (headers) {
    hdrMap = hdrReaders.get(headers);
    if (!hdrMap) {
      hdrMap = new Map();
      hdrReaders.set(headers, hdrMap);
    }
    fastKey = `${width}|${otherMask}|${numMask}|${boolMask}`;
    const fast = hdrMap.get(fastKey);
    if (fast !== undefined) return fast;
  }
  const mapKey = headers
    ? JSON.stringify([width, otherMask, numMask, boolMask, headers])
    : `a|${width}|${otherMask}|${numMask}|${boolMask}`;
  const cached = readers.get(mapKey);
  if (cached !== undefined) {
    if (hdrMap) hdrMap.set(fastKey, cached);
    return cached;
  }
  const { reads, row } = buildSpanExprs(width, otherMask, numMask, boolMask, headers);
  let compiled: V | null = null;
  try {
    compiled = buildFn(reads, row);
  } catch {
    // Dynamic compilation may be blocked by CSP.
  }
  const res = cacheCompiledReader(readers, mapKey, compiled);
  if (hdrMap) hdrMap.set(fastKey, res);
  return res;
}

function compileSpanReader(
  width: number,
  otherMask: number,
  numMask: number,
  boolMask: number,
  headers?: readonly string[]
): UnpackSpans | null {
  return compileSpanFn(
    spanReaders,
    spanHdrReaders,
    width,
    otherMask,
    numMask,
    boolMask,
    headers,
    (reads, row) =>
      new Function("batch", `
        const {text, spans, nums, other} = batch;
        const count = spans.length / ${width};
        const out = new Array(count);
        let next = 0, numNext = 0;
        for (let r = 0, i = 0; r < count; r++, i += ${width}) {
          ${reads}
          out[r] = ${row};
        }
        return out;
      `) as UnpackSpans
  );
}

function compileSpanCallback(
  width: number,
  otherMask: number,
  numMask: number,
  boolMask: number,
  headers?: readonly string[]
): UnpackSpansCb | null {
  return compileSpanFn(
    spanCbReaders,
    spanHdrCbReaders,
    width,
    otherMask,
    numMask,
    boolMask,
    headers,
    (reads, row) =>
      new Function("batch", "cb", "idx", `
        const {text, spans, nums, other} = batch;
        const count = spans.length / ${width};
        let next = 0, numNext = 0;
        for (let r = 0, i = 0; r < count; r++, i += ${width}) {
          ${reads}
          cb(${row}, idx++);
        }
        return idx;
      `) as UnpackSpansCb
  );
}

function isSpanBatch(batch: PackedRows | SpanBatch): batch is SpanBatch {
  return "spans" in batch;
}

function decodeSpanFallback<T>(
  batch: SpanBatch,
  buildRow: ((values: unknown[]) => unknown) | undefined,
  onRow: (row: T, index: number) => void,
  startIdx: number
): number {
  const { text, spans, nums, width, other } = batch;
  const count = spans.length / width;
  const scratch = buildRow ? new Array<unknown>(width) : undefined;
  let index = 0;
  let nextNum = 0;
  let nextOther = 0;
  let idx = startIdx;
  for (let r = 0; r < count; r++) {
    const row = scratch ?? new Array<unknown>(width);
    for (let c = 0; c < width; c++) {
      const sp = spans[index++]!;
      if (sp === SPAN_NUM) row[c] = nums![nextNum++];
      else if (sp === SPAN_OTHER_LEN) row[c] = other[nextOther++];
      else if (sp === SPAN_TRUE) row[c] = true;
      else if (sp === SPAN_FALSE) row[c] = false;
      else {
        const start = sp >>> 14;
        const len = sp & SPAN_OTHER_LEN;
        row[c] = len ? text.slice(start, start + len) : "";
      }
    }
    onRow((buildRow ? buildRow(row) : row) as T, idx++);
  }
  return idx;
}

interface SpanMaskState {
  otherMask: number;
  numMask: number;
  boolMask: number;
}

function resolveSpanMasks(
  batch: SpanBatch,
  maskState?: SpanMaskState
): SpanMaskState {
  const otherMask = (batch.otherMask ?? batch.other.length) ? -1 : 0;
  const numMask = batch.numMask ?? (batch.nums ? -1 : 0);
  const boolMask = batch.boolMask ?? 0;
  if (!maskState) return { otherMask, numMask, boolMask };
  if (otherMask) maskState.otherMask = -1;
  if (numMask) maskState.numMask |= numMask;
  if (boolMask) maskState.boolMask |= boolMask;
  return maskState;
}

function unpackSpanBatch<T>(
  batch: SpanBatch,
  buildRow?: (values: unknown[]) => unknown,
  headers?: readonly string[],
  maskState?: SpanMaskState
): T[] {
  const masks = resolveSpanMasks(batch, maskState);
  const reader = compileSpanReader(batch.width, masks.otherMask, masks.numMask, masks.boolMask, headers);
  if (reader) return reader(batch) as T[];
  const out = new Array<T>(batch.spans.length / batch.width);
  decodeSpanFallback<T>(batch, buildRow, (row, r) => {
    out[r] = row;
  }, 0);
  return out;
}

function decodePackedFallback<T>(
  batch: PackedRows,
  buildRow: ((values: unknown[]) => unknown) | undefined,
  onRow: (row: T, index: number) => void,
  startIdx: number
): number {
  const { text, lengths, width, other } = batch;
  const count = lengths.length / width;
  const scratch = buildRow ? new Array<unknown>(width) : undefined;
  let index = 0;
  let offset = 0;
  let nextOther = 0;
  let idx = startIdx;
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
    onRow((buildRow ? buildRow(row) : row) as T, idx++);
  }
  return idx;
}

function unpackRows<T>(
  batch: PackedRows | SpanBatch,
  buildRow?: (values: unknown[]) => unknown,
  headers?: readonly string[],
  maskState?: SpanMaskState
): T[] {
  if (isSpanBatch(batch)) return unpackSpanBatch<T>(batch, buildRow, headers, maskState);
  const reader = compilePackedReader(batch.width, batch.other.length > 0, headers);
  if (reader) return reader(batch) as T[];
  const out = new Array<T>(batch.lengths.length / batch.width);
  decodePackedFallback<T>(batch, buildRow, (row, r) => {
    out[r] = row;
  }, 0);
  return out;
}

function emitBatchWithCallback<T>(
  batch: T[] | PackedRows | SpanBatch,
  cb: (row: T, idx: number) => void,
  startIdx: number,
  buildRow?: (values: unknown[]) => unknown,
  headers?: readonly string[],
  maskState?: SpanMaskState
): number {
  let idx = startIdx;
  if (Array.isArray(batch)) {
    if (buildRow) {
      for (let j = 0; j < batch.length; j++) cb(buildRow(batch[j] as unknown[]) as T, idx++);
    } else {
      for (let j = 0; j < batch.length; j++) cb(batch[j]!, idx++);
    }
    return idx;
  }
  if (isSpanBatch(batch)) {
    const masks = resolveSpanMasks(batch, maskState);
    const runner = compileSpanCallback(batch.width, masks.otherMask, masks.numMask, masks.boolMask, headers);
    if (runner) return runner(batch, cb as (r: unknown, i: number) => void, idx);
    return decodeSpanFallback<T>(batch, buildRow, cb, idx);
  }
  const runner = compilePackedCallback(batch.width, batch.other.length > 0, headers);
  if (runner) return runner(batch, cb as (r: unknown, i: number) => void, idx);
  return decodePackedFallback<T>(batch, buildRow, cb, idx);
}

function streamInWorkerCallback<T>(
  worker: Worker,
  input: ClientCSVInput,
  coreOptions: CSVOptions,
  signal: AbortSignal | undefined,
  onRow: (row: T, index: number) => void,
  startIdx: number
): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    if (signal?.aborted) {
      reject(createAbortError(signal));
      return;
    }
    const { payload, transfer } = prepareWorkerPayload(input, signal);
    const id = nextRequestId++;
    let rowIdx = startIdx;
    let settled = false;

    const cleanup = () => {
      signal?.removeEventListener("abort", onAbort);
    };
    const onAbort = () => {
      if (settled) return;
      settled = true;
      pendingRequests.delete(id);
      cleanup();
      reject(createAbortError(signal));
      terminateWorker();
    };
    signal?.addEventListener("abort", onAbort, { once: true });

    pendingRequests.set(id, {
      kind: "stream",
      onBatch: (rows) => {
        if (settled) return;
        try {
          const arr = rows as T[];
          for (let i = 0; i < arr.length; i++) {
            throwIfAborted(signal);
            onRow(arr[i]!, rowIdx++);
          }
        } catch (err) {
          settled = true;
          pendingRequests.delete(id);
          cleanup();
          try {
            worker.postMessage({ type: "cancel", id } as ClientToWorkerMessage);
          } catch {}
          scheduleIdleTerminate(lastIdleTimeoutMs);
          reject(err);
        }
      },
      onEnd: () => {
        if (settled) return;
        settled = true;
        resolve();
      },
      onError: (err) => {
        if (settled) return;
        settled = true;
        reject(err);
      },
      cleanup,
    });

    const msg: ClientToWorkerMessage = {
      type: "stream",
      id,
      payload,
      options: coreOptions,
      batchSize: STREAM_BATCH_SIZE,
    };
    try {
      if (transfer.length > 0) worker.postMessage(msg, transfer);
      else worker.postMessage(msg);
    } catch (err) {
      settled = true;
      pendingRequests.delete(id);
      cleanup();
      scheduleIdleTerminate(lastIdleTimeoutMs);
      reject(err);
    }
  });
}

function setupPreloadPool<T>(
  workers: Worker[],
  input: Blob,
  coreOptions: CSVOptions,
  signal?: AbortSignal
) {
  const count = workers.length;
  const totalSize = input.size;
  const s1 = MIN_SLICE_BYTES;
  const sliceStarts = new Array<number>(count + 1);
  sliceStarts[0] = 0;
  sliceStarts[1] = s1;
  for (let w = 2; w < count; w++) {
    sliceStarts[w] = s1 + Math.floor(((totalSize - s1) * (w - 1)) / (count - 1));
  }
  sliceStarts[count] = totalSize;

  const slots: SliceStreamSlot<T>[] = new Array(count);
  const preloadIds = new Array<number>(count);
  const state: {
    metaReady: boolean;
    canSplit: boolean;
    headers: string[] | undefined;
    buildRow: ReturnType<typeof createObjectRowBuilder> | undefined;
    workerOptions: CSVOptions | undefined;
    poolError: Error | undefined;
    spanMasks: SpanMaskState;
  } = {
    metaReady: false,
    canSplit: false,
    headers: undefined,
    buildRow: undefined,
    workerOptions: undefined,
    poolError: undefined,
    spanMasks: { otherMask: 0, numMask: 0, boolMask: 0 },
  };
  let delimCode = 44;
  let waiter: (() => void) | null = null;
  let waitingSlot = -2;
  let launchedAll = false;

  const wake = (slotIdx = -2) => {
    if (
      waiter !== null &&
      (slotIdx === -2 || slotIdx === waitingSlot || (waitingSlot === -1 && slotIdx === 0))
    ) {
      const fn = waiter;
      waiter = null;
      waitingSlot = -2;
      fn();
    }
  };

  const cancelPreloads = () => {
    for (let w = 1; w < count; w++) {
      const pid = preloadIds[w];
      if (pid !== undefined) {
        preloadIds[w] = -1;
        if (pid >= 0) {
          try {
            workers[w]!.postMessage({ type: "cancel-preload", id: pid } as ClientToWorkerMessage);
          } catch {}
        }
      }
    }
  };

  const cancelRange = (fromIdx: number) => {
    cancelPreloads();
    for (let i = fromIdx; i < count; i++) {
      const slot = slots[i];
      if (!slot || slot.done) continue;
      slot.done = true;
      pendingRequests.delete(slot.id);
      try {
        slot.worker.postMessage({ type: "cancel", id: slot.id } as ClientToWorkerMessage);
      } catch {}
    }
  };

  const registerSlot = (i: number, id: number): SliceStreamSlot<T> => {
    const slot: SliceStreamSlot<T> = {
      id,
      worker: workers[i]!,
      batches: [],
      batchHead: 0,
      done: false,
      unsafe: false,
      unsafeOffset: 0,
      headOffset: 0,
      hasError: false,
      error: null,
    };
    slots[i] = slot;
    return slot;
  };

  const explicitCell = coreOptions.delimiter;
  const explicitLine = coreOptions.newline;
  const earlyLaunch =
    coreOptions.columns === undefined &&
    !Array.isArray(coreOptions.cast) &&
    explicitLine !== "\r" &&
    explicitCell !== undefined &&
    explicitCell.length === 1 &&
    explicitCell.charCodeAt(0) < 128 &&
    explicitCell.charCodeAt(0) !== 34;

  const launchWorkerSlot = (w: number, pid: number, opts: CSVOptions, code: number, rowWidth?: number) => {
    const id = nextRequestId++;
    const slot = registerSlot(w, id);
    pendingRequests.set(id, {
      kind: "stream",
      onBatch: (rows, _startIndex, headOffset) => {
        if (headOffset !== undefined) slot.headOffset = headOffset;
        slot.batches.push(rows as T[] | PackedRows | SpanBatch);
        wake(w);
      },
      onEnd: () => {
        slot.done = true;
        wake(w);
      },
      onUnsafe: (offset) => {
        slot.unsafe = true;
        slot.unsafeOffset = offset ?? 0;
        slot.done = true;
        wake(w);
      },
      onError: (err) => {
        slot.hasError = true;
        slot.error = err;
        slot.done = true;
        wake(w);
      },
      cleanup: () => {},
    });
    const isLast = w === count - 1;
    const end = isLast ? totalSize : Math.min(totalSize, sliceStarts[w + 1]! + BOUNDARY_PROBE_BYTES);
    const msg: ClientToWorkerMessage = {
      type: "stream",
      id,
      payload: pid < 0 ? input.slice(sliceStarts[w]!, end) : undefined,
      preloadId: pid >= 0 ? pid : undefined,
      nominalEnd: isLast ? undefined : sliceStarts[w + 1]! - sliceStarts[w]!,
      trimHead: true,
      options: opts,
      batchSize: STREAM_BATCH_SIZE,
      compactRows: true,
      rowWidth,
      checkBoundary: !isLast,
      delimCode: code,
    };
    workers[w]!.postMessage(msg);
  };

  const dispatchRemaining = () => {
    if (launchedAll) return;
    launchedAll = true;
    const projectCols = state.workerOptions!.columns === undefined;
    const transportOpts = state.headers && projectCols
      ? { ...state.workerOptions!, header: false }
      : state.workerOptions!;
    const rowWidth = projectCols ? state.headers?.length : undefined;

    for (let w = 1; w < count; w++) {
      const pid = preloadIds[w]!;
      preloadIds[w] = -1;
      launchWorkerSlot(w, pid, transportOpts, delimCode, rowWidth);
    }
  };

  const onAbort = () => terminateWorker();
  const fail = (error: Error) => {
    state.poolError = signal?.aborted ? createAbortError(signal) : error;
    wake();
  };
  activeStreams.add(fail);
  signal?.addEventListener("abort", onAbort, { once: true });

  // Dispatch Slice 0 (head + parse) and preloads/early streams 1..count-1 simultaneously at t=0.
  const id0 = nextRequestId++;
  const slot0 = registerSlot(0, id0);
  pendingRequests.set(id0, {
    kind: "stream",
    onMeta: (meta) => {
      state.metaReady = true;
      state.canSplit = meta.canSplit;
      if (state.canSplit) {
        state.workerOptions = meta.options!;
        delimCode = meta.delimCode ?? 44;
        state.headers = meta.headers;
        if (state.headers && state.workerOptions.columns === undefined) {
          state.buildRow = createObjectRowBuilder(state.headers);
        }
        dispatchRemaining();
      } else {
        cancelRange(1);
        slot0.done = true;
      }
      wake(0);
    },
    onBatch: (rows) => {
      slot0.batches.push(rows as T[] | PackedRows | SpanBatch);
      wake(0);
    },
    onEnd: () => {
      slot0.done = true;
      wake(0);
    },
    onUnsafe: () => {
      slot0.unsafe = true;
      slot0.done = true;
      wake(0);
    },
    onError: (err) => {
      if (!state.metaReady) {
        state.metaReady = true;
        cancelRange(1);
      }
      slot0.hasError = true;
      slot0.error = err;
      slot0.done = true;
      wake(0);
    },
    cleanup: () => {},
  });

  // Post slice 0 first so Chromium's Blob IPC services stream-head before large parallel slices.
  workers[0]!.postMessage({
    type: "stream-head",
    id: id0,
    payload: input.slice(0, Math.min(totalSize, s1 + BOUNDARY_PROBE_BYTES)),
    nominalEnd: s1,
    totalSize,
    options: coreOptions,
    batchSize: STREAM_BATCH_SIZE,
    compactRows: true,
    checkBoundary: true,
  } as ClientToWorkerMessage);

  if (earlyLaunch) {
    launchedAll = true;
    const code = explicitCell!.charCodeAt(0);
    const earlyOpts = { ...coreOptions, header: false as const, delimiter: explicitCell };
    for (let w = 1; w < count; w++) {
      preloadIds[w] = -1;
      launchWorkerSlot(w, -1, earlyOpts, code, undefined);
    }
  } else {
    for (let w = 1; w < count; w++) {
      const pid = nextRequestId++;
      preloadIds[w] = pid;
      const isLast = w === count - 1;
      const end = isLast ? totalSize : Math.min(totalSize, sliceStarts[w + 1]! + BOUNDARY_PROBE_BYTES);
      workers[w]!.postMessage({
        type: "preload",
        id: pid,
        payload: input.slice(sliceStarts[w]!, end),
      } as ClientToWorkerMessage);
    }
  }

  return {
    slots,
    count,
    sliceStarts,
    state,
    waitNext: (targetSlot = -1) =>
      new Promise<void>((resolve) => {
        waitingSlot = targetSlot;
        waiter = resolve;
      }),
    cancelRange,
    cleanupAll: () => {
      activeStreams.delete(fail);
      cancelRange(0);
      signal?.removeEventListener("abort", onAbort);
      scheduleIdleTerminate(lastIdleTimeoutMs);
    },
  };
}

async function streamPreloadBlobCallback<T>(
  workers: Worker[],
  input: Blob,
  coreOptions: CSVOptions,
  workerUrl: URL,
  idleTimeoutMs: number,
  signal: AbortSignal | undefined,
  onRow: (row: T, index: number) => void
): Promise<void> {
  const pool = setupPreloadPool<T>(workers, input, coreOptions, signal);
  const { state: st, slots, sliceStarts, count } = pool;
  let fallbackFromOffset = -1;
  let fallbackMetaFail = false;
  let rowIndex = 0;

  try {
    throwIfAborted(signal);
    while (!st.metaReady) {
      if (st.poolError) throw st.poolError;
      if (slots[0]!.hasError) throw slots[0]!.error;
      await pool.waitNext(-1);
    }
    if (st.poolError) throw st.poolError;
    if (slots[0]!.hasError) throw slots[0]!.error;

    if (!st.canSplit) {
      fallbackMetaFail = true;
    } else {
      let turnStart = performance.now();
      for (let i = 0; i < count; i++) {
        const slot = slots[i]!;
        let isFirstBatch = i > 0;
        while (true) {
          if (st.poolError) throw st.poolError;
          const batch = takeSlotBatch(slot);
          if (batch) {
            throwIfAborted(signal);
            if (isFirstBatch) {
              isFirstBatch = false;
              if (st.headers && !Array.isArray(batch) && batch.width !== st.headers.length) {
                pool.cancelRange(i + 1);
                fallbackFromOffset = sliceStarts[i]! + slot.headOffset;
                break;
              }
            }
            rowIndex = emitBatchWithCallback(batch, onRow, rowIndex, st.buildRow, st.headers, st.spanMasks);
            if (performance.now() - turnStart >= STREAM_FRAME_BUDGET_MS) {
              await yieldMacrotask();
              throwIfAborted(signal);
              turnStart = performance.now();
            }
            continue;
          }
          if (slot.hasError) throw slot.error;
          if (slot.unsafe) {
            pool.cancelRange(i + 1);
            fallbackFromOffset = sliceStarts[i]! + slot.unsafeOffset;
            break;
          }
          if (slot.done) break;
          await pool.waitNext(i);
          turnStart = performance.now();
        }
        if (fallbackFromOffset >= 0) break;
      }
    }
  } finally {
    pool.cleanupAll();
  }

  if (fallbackMetaFail) {
    throwIfAborted(signal);
    const w = getParseWorkers(workerUrl, idleTimeoutMs, 1)[0]!;
    await streamInWorkerCallback<T>(w, input, coreOptions, signal, onRow, 0);
    return;
  }

  if (fallbackFromOffset >= 0) {
    throwIfAborted(signal);
    const fallbackWorker = getParseWorkers(workerUrl, idleTimeoutMs, 1)[0]!;
    const opts = st.headers ? { ...st.workerOptions!, header: st.headers } : st.workerOptions!;
    await streamInWorkerCallback<T>(
      fallbackWorker,
      input.slice(fallbackFromOffset, input.size),
      opts,
      signal,
      onRow,
      rowIndex
    );
  }
}

async function* streamPreloadBlobBatches<T>(
  workers: Worker[],
  input: Blob,
  coreOptions: CSVOptions,
  workerUrl: URL,
  idleTimeoutMs: number,
  signal?: AbortSignal
): AsyncIterableIterator<T[]> {
  const pool = setupPreloadPool<T>(workers, input, coreOptions, signal);
  const { state: st, slots, sliceStarts, count } = pool;
  let fallbackFromOffset = -1;
  let fallbackMetaFail = false;

  try {
    throwIfAborted(signal);
    while (!st.metaReady) {
      if (st.poolError) throw st.poolError;
      if (slots[0]!.hasError) throw slots[0]!.error;
      await pool.waitNext(-1);
    }
    if (st.poolError) throw st.poolError;
    if (slots[0]!.hasError) throw slots[0]!.error;

    if (!st.canSplit) {
      fallbackMetaFail = true;
    } else {
      let turnStart = performance.now();
      for (let i = 0; i < count; i++) {
        const slot = slots[i]!;
        let isFirstBatch = i > 0;
        while (true) {
          if (st.poolError) throw st.poolError;
          const batch = takeSlotBatch(slot);
          if (batch) {
            throwIfAborted(signal);
            if (isFirstBatch) {
              isFirstBatch = false;
              if (st.headers && !Array.isArray(batch) && batch.width !== st.headers.length) {
                pool.cancelRange(i + 1);
                fallbackFromOffset = sliceStarts[i]! + slot.headOffset;
                break;
              }
            }
            if (!Array.isArray(batch)) {
              yield unpackRows<T>(batch, st.buildRow, st.headers, st.spanMasks);
            } else {
              if (st.buildRow) {
                for (let j = 0; j < batch.length; j++) {
                  batch[j] = st.buildRow(batch[j] as unknown[]) as T;
                }
              }
              yield batch;
            }
            if (performance.now() - turnStart >= STREAM_FRAME_BUDGET_MS) {
              await yieldMacrotask();
              throwIfAborted(signal);
              turnStart = performance.now();
            }
            continue;
          }
          if (slot.hasError) throw slot.error;
          if (slot.unsafe) {
            pool.cancelRange(i + 1);
            fallbackFromOffset = sliceStarts[i]! + slot.unsafeOffset;
            break;
          }
          if (slot.done) break;
          await pool.waitNext(i);
          turnStart = performance.now();
        }
        if (fallbackFromOffset >= 0) break;
      }
    }
  } finally {
    pool.cleanupAll();
  }

  if (fallbackMetaFail) {
    throwIfAborted(signal);
    const w = getParseWorkers(workerUrl, idleTimeoutMs, 1)[0]!;
    yield* streamInWorker<T>(w, input, coreOptions, signal);
    return;
  }

  if (fallbackFromOffset >= 0) {
    throwIfAborted(signal);
    const fallbackWorker = getParseWorkers(workerUrl, idleTimeoutMs, 1)[0]!;
    const opts = st.headers ? { ...st.workerOptions!, header: st.headers } : st.workerOptions!;
    yield* streamInWorker<T>(fallbackWorker, input.slice(fallbackFromOffset, input.size), opts, signal);
  }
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

  const concurrency = Math.min(workers.length, count);
  let nextToLaunch = 0;

  const launchSlice = (i: number): void => {
    const id = nextRequestId++;
    const worker = workers[i % workers.length]!;
    const slot: SliceStreamSlot<T> = {
      id,
      worker,
      batches: [],
      batchHead: 0,
      done: false,
      unsafe: false,
      unsafeOffset: 0,
      headOffset: 0,
      hasError: false,
      error: null,
    };
    slots[i] = slot;

    pendingRequests.set(id, {
      kind: "stream",
      onBatch: (rows) => {
        slot.batches.push(rows as T[] | PackedRows | SpanBatch);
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

    let turnStart = performance.now();
    // Yield slices strictly in file order (0, 1, ..., count - 1).
    for (let i = 0; i < count; i++) {
      const slot = slots[i]!;
      while (true) {
        if (poolError) throw poolError;
        const batch = takeSlotBatch(slot);
        if (batch) {
          throwIfAborted(signal);
          if (!Array.isArray(batch)) {
            yield unpackRows<T>(batch, buildRow, headers);
          } else {
            if (buildRow) {
              for (let j = 0; j < batch.length; j++) {
                batch[j] = buildRow(batch[j] as unknown[]) as T;
              }
            }
            yield batch;
          }
          if (performance.now() - turnStart >= STREAM_FRAME_BUDGET_MS) {
            await yieldMacrotask();
            throwIfAborted(signal);
            turnStart = performance.now();
          }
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
        turnStart = performance.now();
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
      const preloadCount = getPreloadPoolWorkerCount(input, core, url);
      if (preloadCount > 0) {
        const workers = getParseWorkers(url, timeout, preloadCount);
        if (usingBundledWorkers(workers)) {
          for await (const batch of streamPreloadBlobBatches<T>(workers, input as Blob, core, url, timeout, signal)) {
            emitted = true;
            yield batch;
          }
          return;
        }
      }

      const plan = await planParallelSlices(input, core, signal);
      let batches: AsyncIterableIterator<T[]>;
      if (plan && (isBlobInput(input) || input instanceof Uint8Array)) {
        const count = Math.min(plan.slices.length, getTargetPoolSize());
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
        const skipped = skipRowsBytes(prefix, skip, false, false, core.newline);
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
      const options: ResolvedParseOptions = {
        header: header.workerOptions.header ?? true,
        cast: header.workerOptions.cast ?? true,
        lineDelimiter: header.workerOptions.newline || "\r\n",
        cellDelimiter: header.workerOptions.delimiter || ",",
        columns: header.workerOptions.columns,
        layout: "rows",
        skip: header.workerOptions.skip,
        limit: header.workerOptions.limit,
      };
      let startTime = performance.now();
      const firstOptions = { ...options, header: core.header ?? true };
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
          yield parseBytesJS(bytes, chunkOptions, DEFAULT_DESERIALIZE) as T[];
        } else if (seenContent) {
          // The file is nonblank, so whitespace records in this ASCII chunk count.
          // The core chunk reader has no whole-file blank-input shortcut.
          const rows: T[] = [];
          const state = createStringStreamState(chunkOptions, row => rows.push(row as T));
          parseStringChunk(new TextDecoder().decode(bytes), chunkOptions, DEFAULT_DESERIALIZE, state);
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
  for await (const row of coreStreamParse<T>(inlineChunks(input, signal), core)) {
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
  const routing = decideRouting(input, options);
  if (options?.worker !== true && !routing.useWorker) {
    const core = extractCoreOptions(options);
    const signal = options?.signal;
    const smallBytes = typeof input !== "string" && estimateByteSize(input) < WASM_CROSSOVER_BYTES;
    if (smallBytes && onRow) {
      return readByteRange(input, 0, estimateByteSize(input), signal).then(bytes => {
        throwIfAborted(signal);
        coreStreamParse<T>(bytes, { ...core, layout: "rows" }, signal ? (row, index) => {
          throwIfAborted(signal);
          onRow(row, index);
        } : onRow);
      });
    }
    if (!signal && !smallBytes &&
        (typeof input === "string" || (hasStandardDelimiters(core) && getWASMSIMDScanner() !== null))) {
      const source = isBlobInput(input) ? input.stream() : inlineChunks(input);
      return onRow ? coreStreamParse<T>(source, core, onRow) : coreStreamParse<T>(source, core);
    }
  }
  if (onRow && routing.useWorker && isBlobInput(input)) {
    const signal = options?.signal;
    const core = extractCoreOptions(options);
    const timeout = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
    const url = resolveWorkerUrl(options?.workerUrl);
    const preloadCount = getPreloadPoolWorkerCount(input, core, url);
    if (preloadCount > 0) {
      return (async () => {
        throwIfAborted(signal);
        try {
          const workers = getParseWorkers(url, timeout, preloadCount);
          if (usingBundledWorkers(workers)) {
            await streamPreloadBlobCallback<T>(workers, input, core, url, timeout, signal, onRow);
            return;
          }
        } catch (error) {
          if (routing.strict || !(error instanceof WorkerStartupError)) throw error;
          await consumeStreamWithCallback(fallbackBatches<T>(input, core, signal), onRow, signal);
          return;
        }
        await consumeStreamWithCallback(streamBatches<T>(input, options), onRow, signal);
      })();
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

function resolveEncodeOptions(data: unknown, options?: CSVOptions): ResolvedEncodeOptions {
  return {
    header: options?.header != null ? options.header : defaultEncodeHeader(data),
    cast: options?.cast != null ? options.cast : true,
    lineDelimiter: options?.newline || "\r\n",
    cellDelimiter: options?.delimiter || ",",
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
  produce: (post: PostEncodeSlice, checkActive: () => void) => Promise<void>,
  onPart?: (chunk: Uint8Array, index: number) => void
): Promise<Blob> {
  return new Promise((resolve, reject) => {
    const nl = options.newline || "\r\n";
    const { prefix, suffix } = splitEncodeLineDelimiter(nl);
    const waiting = new Set<number>();
    const parts: (Blob | ArrayBuffer)[] = [];
    const bundled = usingBundledWorkers(workers) && !suffix;
    const workerConfigEpoch = new Int32Array(workers.length);
    let schemaEpoch = 0;
    let activeConfigId = 0;
    let lastType: string | undefined;
    let lastColMap: readonly number[] | undefined;
    let lastTags: string | undefined;
    let lastKeys: readonly string[] | undefined;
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
          if (onPart) {
            if (part instanceof ArrayBuffer) {
              onPart(new Uint8Array(part), index);
            } else {
              part.arrayBuffer().then((buf) => {
                if (!stopped) onPart(new Uint8Array(buf), index);
              }, fail);
            }
          } else {
            parts[index] = part;
          }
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
      const message = payload as Extract<ClientToWorkerMessage, EncodePayload>;
      message.id = id;
      message.omitHeader = index > 0;
      message.prefixNewline = index > 0;
      message.blobResult = !onPart;
      const workerIdx = index % workers.length;
      const worker = workers[workerIdx]!;

      let sendFullConfig = true;
      if (bundled) {
        const msgColMap = message.type === "encode-flat" ? message.colMap : undefined;
        const msgTags =
          message.type === "encode-flat" || message.type === "encode-columnar" ? message.tags : undefined;
        if (
          schemaEpoch === 0 ||
          message.type !== lastType ||
          msgColMap !== lastColMap ||
          msgTags !== lastTags ||
          message.keys !== lastKeys
        ) {
          schemaEpoch++;
          activeConfigId = nextEncodeConfigId++;
          lastType = message.type;
          lastColMap = msgColMap;
          lastTags = msgTags;
          lastKeys = message.keys;
        }
        message.configId = activeConfigId;
        if (workerConfigEpoch[workerIdx] === schemaEpoch) {
          sendFullConfig = false;
        } else {
          workerConfigEpoch[workerIdx] = schemaEpoch;
        }
      }

      let wireMsg: ClientToWorkerMessage;
      if (sendFullConfig) {
        message.options = options;
        if (suffix) {
          message.boundary = { prefix: index > 0 ? prefix : "", suffix: last ? "" : suffix };
        }
        wireMsg = message;
      } else if (message.type === "encode-flat") {
        wireMsg = {
          type: "encode-flat",
          id,
          configId: activeConfigId,
          numCols: message.numCols,
          cells: message.cells,
          rowCount: message.rowCount,
          omitHeader: index > 0,
          prefixNewline: index > 0,
          blobResult: true,
        };
      } else if (message.type === "encode-columnar") {
        wireMsg = {
          type: "encode-columnar",
          id,
          configId: activeConfigId,
          columns: message.columns,
          rowCount: message.rowCount,
          omitHeader: index > 0,
          prefixNewline: index > 0,
          blobResult: true,
        };
      } else {
        wireMsg = {
          type: "encode",
          id,
          configId: activeConfigId,
          data: message.data,
          omitHeader: index > 0,
          prefixNewline: index > 0,
          blobResult: true,
        };
      }
      if (transfer?.length) worker.postMessage(wireMsg, transfer);
      else worker.postMessage(wireMsg);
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
  onProgress?: (progress: ClientCSVEncodeProgress) => void,
  onPart?: (chunk: Uint8Array, index: number) => void
): Promise<Blob> {
  throwIfAborted(signal);
  const len = data.length;
  if (len === 0) {
    return new Blob([], { type: mimeType });
  }

  const session = createEncodeSession(data, resolvedOpts, DEFAULT_SERIALIZE);
  if (len <= ENCODE_INLINE_ROWS) {
    const text = session.encodeRange(0, len, true);
    if (onPart) {
      const encoded = mainThreadUtf8Encoder.encode(text);
      if (encoded.byteLength > 0) onPart(encoded, 0);
      if (onProgress) {
        onProgress({
          completedRows: len,
          totalRows: len,
          encodedBytes: encoded.byteLength,
          ratio: 1,
        });
      }
      return EMPTY_BLOB;
    }
    const blob = new Blob([text], { type: mimeType });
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
  let partIdx = 0;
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
    const encoded = mainThreadUtf8Encoder.encode(text);
    if (onPart) {
      if (encoded.byteLength > 0) onPart(encoded, partIdx++);
    } else {
      parts.push(encoded.buffer);
    }
    const now = performance.now();
    sizer.record(end - start, now - t0);
    start = end;

    if (onProgress) {
      encodedBytes += encoded.byteLength;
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
  initialRows = ENCODE_INITIAL_CHUNK_ROWS,
  targetMs = ENCODE_ADAPTIVE_TARGET_MS
): Promise<void> {
  const sizer = createAdaptiveChunkSizer(
    initialRows,
    Math.min(maxRows, ENCODE_MIN_CHUNK_ROWS),
    maxRows,
    targetMs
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

function mergeSampledEncodeTag(tag: string, v: unknown): string {
  const t = typeof v;
  const cur =
    t === "string"
      ? (v as string).indexOf('"') !== -1
        ? "q"
        : "s"
      : t === "number"
        ? "n"
        : t === "boolean"
          ? "b"
          : "x";
  if (tag === "" || tag === cur) return cur;
  if ((tag === "s" && cur === "q") || (tag === "q" && cur === "s")) return "q";
  return "x";
}

function extractEncodeSchema(
  data: readonly ClientCSVEncodeRow[],
  headerOpt: ResolvedEncodeOptions["header"],
  sampleTags: boolean
): { keys: string[] | null; tags: string } {
  const sample = data[0];
  const keys = extractObjectKeys(sample, headerOpt);
  if (!sampleTags) return { keys, tags: "" };

  const arrayRows = Array.isArray(sample);
  const fields: readonly (string | number)[] | null = arrayRows
    ? Array.from({ length: sample.length }, (_, i) => i)
    : keys;
  if (!fields || fields.length === 0) return { keys, tags: "" };

  const len = data.length;
  const sampleCount = len < 5 ? len : 5;
  const step = sampleCount > 1 ? Math.floor((len - 1) / (sampleCount - 1)) : 1;
  let tags = "";
  for (let c = 0; c < fields.length; c++) {
    const key = fields[c]!;
    let tag = "";
    for (let s = 0; s < sampleCount; s++) {
      const idx = s === sampleCount - 1 ? len - 1 : s * step;
      const row = data[idx]!;
      if (arrayRows) {
        if (!Array.isArray(row) || row.length !== fields.length) {
          tag = "x";
          break;
        }
        tag = mergeSampledEncodeTag(tag, row[key as number]);
      } else {
        let desc: PropertyDescriptor | undefined;
        try {
          desc = Object.getOwnPropertyDescriptor(row, key);
        } catch {
          tag = "x";
          break;
        }
        if (!desc || !("value" in desc)) {
          tag = "x";
          break;
        }
        tag = mergeSampledEncodeTag(tag, desc.value);
      }
      if (tag === "x") break;
    }
    tags += tag;
  }
  return { keys, tags };
}

function createEncodeRowBatch(
  sample: ClientCSVEncodeRow,
  header: ResolvedEncodeOptions["header"],
  maxRows: number,
  project: boolean,
  precomputedKeys?: string[] | null,
  tags = "",
  allRows?: readonly ClientCSVEncodeRow[]
): EncodeRowBatch {
  const keys = (precomputedKeys !== undefined ? precomputedKeys : extractObjectKeys(sample, header)) ?? undefined;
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
  const projectBatch = createProjectedEncodeBatch(sample, fields, keys, maxRows, tags, allRows);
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

function createColumnarProjectedBatch(
  sample: ClientCSVEncodeRow,
  fields: readonly (string | number)[],
  keys: readonly string[] | undefined,
  maxRows: number,
  tags: string
): EncodeRowBatch {
  const genericBatch: EncodeRowBatch = (rows, start, end) => {
    const columns = fields.map(() => [] as unknown[]);
    for (let r = start; r < end; r++) {
      const row = rows[r] as Record<string, unknown>;
      for (let c = 0; c < fields.length; c++) columns[c]!.push(encodeCellPrimitive(row[fields[c]!]));
    }
    return { type: "encode-columnar", keys: keys ?? EMPTY_STRINGS, columns, rowCount: end - start, tags: tags || undefined };
  };
  if (fields.length > 64 || fields.length === 0) return genericBatch;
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
  const workerTags = tags ? tags.replaceAll("n", "x") : undefined;
  return (rows, start, end) => {
    write(rows, start, end, columns, encodeCellPrimitive, promoteEncodeColumn);
    const rowCount = end - start;
    // postMessage snapshots these vectors synchronously. Reuse their storage for the next batch.
    const slices = columns.map(column => {
      if (column instanceof Float64Array) return column.subarray(0, rowCount);
      column.length = rowCount;
      return column;
    });
    const outTags = workerTags
      ? fields.map((_, c) => (columns[c] instanceof Float64Array ? "f" : workerTags[c]!)).join("")
      : undefined;
    return { type: "encode-columnar", keys: keys ?? EMPTY_STRINGS, columns: slices, rowCount, tags: outTags };
  };
}

function createProjectedEncodeBatch(
  sample: ClientCSVEncodeRow,
  fields: readonly (string | number)[],
  keys: readonly string[] | undefined,
  maxRows: number,
  tags = "",
  allRows?: readonly ClientCSVEncodeRow[]
): EncodeRowBatch {
  const width = fields.length;
  if (width > 64 || width === 0 || !tags || tags.length !== width) {
    return createColumnarProjectedBatch(sample, fields, keys, maxRows, tags);
  }

  const rowLen = allRows?.length ?? 0;
  const colIsNum = new Uint8Array(width);
  const colTagChars = tags.split("");
  for (let c = 0; c < width; c++) {
    let isNum = colTagChars[c] === "n";
    if (isNum) {
      try {
        const k = fields[c]!;
        isNum = typeof Object.getOwnPropertyDescriptor(sample, k)?.value === "number";
        if (isNum && rowLen > 3) {
          const probes = [
            1,
            2,
            3,
            Math.min(rowLen - 1, 17),
            Math.min(rowLen - 1, 200),
            Math.floor(rowLen * 0.25),
            Math.floor(rowLen * 0.5),
            Math.floor(rowLen * 0.75),
            rowLen - 1,
          ];
          for (const idx of probes) {
            const desc = Object.getOwnPropertyDescriptor(allRows![idx]!, k);
            if (!desc || typeof desc.value !== "number") {
              isNum = false;
              colTagChars[c] = "x";
              break;
            }
          }
        }
      } catch {
        isNum = false;
      }
    }
    colIsNum[c] = isNum ? 1 : 0;
  }

  interface FlatPlan {
    colMap: number[];
    numCols: Float64Array[];
    stride: number;
    workerTags: string;
    cellScratch: unknown[];
    writeFlat: (
      rows: readonly ClientCSVEncodeRow[],
      start: number,
      end: number,
      numCols: Float64Array[],
      cells: unknown[],
      primitive: typeof encodeCellPrimitive,
      fail: [unknown[]]
    ) => number;
  }

  const compileFlatPlan = (): FlatPlan | null => {
    const colMap = new Array<number>(width);
    const numCols: Float64Array[] = [];
    const workerTagsArr: string[] = [];
    let stride = 0;
    for (let c = 0; c < width; c++) {
      if (colIsNum[c]) {
        colMap[c] = numCols.length;
        numCols.push(new Float64Array(maxRows));
        workerTagsArr.push("f");
      } else {
        colMap[c] = -1 - stride++;
        workerTagsArr.push(colTagChars[c]!);
      }
    }
    if (stride < 2) return null;

    const cellScratch = new Array<unknown>(maxRows * stride).fill("");
    const load = numCols.map((_, j) => `const n${j} = numCols[${j}];`).join("\n");
    const read = fields.map((key, c) => `const v${c} = row[${JSON.stringify(key)}];`).join("\n");
    const varsTuple = `[${fields.map((_, c) => `v${c}`).join(",")}]`;
    const copy = fields.map((_, c) => {
      const cm = colMap[c]!;
      if (cm >= 0) {
        return `if (typeof v${c} === "number") n${cm}[i] = v${c}; else { fail[0] = ${varsTuple}; return i; }`;
      }
      const off = -1 - cm;
      return `cells[si + ${off}] = typeof v${c} === "string" ? v${c} : primitive(v${c});`;
    }).join("\n");

    try {
      const writeFlat = new Function(
        "rows", "start", "end", "numCols", "cells", "primitive", "fail",
        `${load}\nlet si = 0;\nfor (let r = start, i = 0; r < end; r++, i++, si += ${stride}) {\n` +
          `const row = rows[r];\n${read}\n${copy}\n}\nreturn -1;`
      ) as FlatPlan["writeFlat"];
      return { colMap, numCols, stride, workerTags: workerTagsArr.join(""), cellScratch, writeFlat };
    } catch {
      return null;
    }
  };

  let plan = compileFlatPlan();
  if (!plan) {
    return createColumnarProjectedBatch(sample, fields, keys, maxRows, tags);
  }

  let fallbackBatch: EncodeRowBatch | null = null;
  const failHolder: [unknown[]] = [[]];

  return (rows, start, end) => {
    if (fallbackBatch !== null) {
      return fallbackBatch(rows, start, end);
    }
    let active = plan!;
    let failI = active.writeFlat(rows, start, end, active.numCols, active.cellScratch, encodeCellPrimitive, failHolder);
    const rowCount = end - start;
    if (failI >= 0) {
      const failVals = failHolder[0];
      const oldColMap = active.colMap;
      const oldNumCols = active.numCols;
      const oldCells = active.cellScratch;
      const oldStride = active.stride;
      for (let c = 0; c < width; c++) {
        if (colIsNum[c] && typeof failVals[c] !== "number") {
          colIsNum[c] = 0;
          colTagChars[c] = "x";
        }
      }
      const nextPlan = compileFlatPlan();
      if (!nextPlan) {
        const columns: unknown[][] = Array.from({ length: width }, () => new Array<unknown>(rowCount));
        for (let r = 0; r < failI; r++) {
          for (let c = 0; c < width; c++) {
            const cm = oldColMap[c]!;
            columns[c]![r] = cm >= 0 ? oldNumCols[cm]![r]! : oldCells[r * oldStride + (-1 - cm)]!;
          }
        }
        for (let c = 0; c < width; c++) columns[c]![failI] = encodeCellPrimitive(failVals[c]);
        for (let i = failI + 1, r = start + failI + 1; i < rowCount; i++, r++) {
          const row = rows[r] as Record<string | number, unknown>;
          for (let c = 0; c < width; c++) columns[c]![i] = encodeCellPrimitive(row[fields[c]!]);
        }
        fallbackBatch = createColumnarProjectedBatch(sample, fields, keys, maxRows, colTagChars.join(""));
        return { type: "encode-columnar", keys: keys ?? EMPTY_STRINGS, columns, rowCount };
      }
      // Copy already-read rows [0..failI-1] and failing row failI without re-invoking getters,
      // then process remaining rows [failI+1..rowCount) with the demoted flat layout.
      for (let r = 0; r < failI; r++) {
        const dstBase = r * nextPlan.stride;
        for (let c = 0; c < width; c++) {
          const ocm = oldColMap[c]!;
          const v = ocm >= 0 ? oldNumCols[ocm]![r]! : oldCells[r * oldStride + (-1 - ocm)]!;
          const ncm = nextPlan.colMap[c]!;
          if (ncm >= 0) nextPlan.numCols[ncm]![r] = v as number;
          else nextPlan.cellScratch[dstBase + (-1 - ncm)] = v;
        }
      }
      const failBase = failI * nextPlan.stride;
      for (let c = 0; c < width; c++) {
        const ncm = nextPlan.colMap[c]!;
        const v = failVals[c];
        if (ncm >= 0) nextPlan.numCols[ncm]![failI] = v as number;
        else nextPlan.cellScratch[failBase + (-1 - ncm)] = typeof v === "string" ? v : encodeCellPrimitive(v);
      }
      for (let i = failI + 1, r = start + failI + 1; i < rowCount; i++, r++) {
        const row = rows[r] as Record<string | number, unknown>;
        const base = i * nextPlan.stride;
        for (let c = 0; c < width; c++) {
          const v = row[fields[c]!];
          const ncm = nextPlan.colMap[c]!;
          if (ncm >= 0) {
            if (typeof v === "number") {
              nextPlan.numCols[ncm]![i] = v;
            } else {
              // Secondary rare failure inside same tail batch: fall back to columnar cleanly.
              const columns: unknown[][] = Array.from({ length: width }, () => new Array<unknown>(rowCount));
              for (let rr = 0; rr < i; rr++) {
                for (let cc = 0; cc < width; cc++) {
                  const cm2 = nextPlan.colMap[cc]!;
                  columns[cc]![rr] = cm2 >= 0 ? nextPlan.numCols[cm2]![rr]! : nextPlan.cellScratch[rr * nextPlan.stride + (-1 - cm2)]!;
                }
              }
              for (let cc = 0; cc < c; cc++) {
                const cm2 = nextPlan.colMap[cc]!;
                columns[cc]![i] = cm2 >= 0 ? nextPlan.numCols[cm2]![i]! : nextPlan.cellScratch[base + (-1 - cm2)]!;
              }
              columns[c]![i] = encodeCellPrimitive(v);
              for (let cc = c + 1; cc < width; cc++) columns[cc]![i] = encodeCellPrimitive(row[fields[cc]!]);
              for (let ii = i + 1, rrr = r + 1; ii < rowCount; ii++, rrr++) {
                const rw = rows[rrr] as Record<string | number, unknown>;
                for (let cc = 0; cc < width; cc++) columns[cc]![ii] = encodeCellPrimitive(rw[fields[cc]!]);
              }
              colIsNum[c] = 0;
              colTagChars[c] = "x";
              plan = compileFlatPlan() ?? nextPlan;
              return { type: "encode-columnar", keys: keys ?? EMPTY_STRINGS, columns, rowCount };
            }
          } else {
            nextPlan.cellScratch[base + (-1 - ncm)] = typeof v === "string" ? v : encodeCellPrimitive(v);
          }
        }
      }
      plan = active = nextPlan;
    }

    const numSlices = active.numCols.map((col) => col.subarray(0, rowCount));
    const cells =
      rowCount === maxRows && active.cellScratch.length === rowCount * active.stride
        ? active.cellScratch
        : active.cellScratch.slice(0, rowCount * active.stride);
    return {
      type: "encode-flat",
      numCols: numSlices,
      cells,
      colMap: active.colMap,
      stride: active.stride,
      tags: active.workerTags,
      keys: keys ?? EMPTY_STRINGS,
      rowCount,
    };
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
  onProgress?: ClientCSVOptions["onProgress"],
  onPart?: (chunk: Uint8Array, index: number) => void
): Promise<Blob> {
  const len = data.length;
  const maxRows = Math.max(
    ENCODE_MIN_CHUNK_ROWS,
    Math.min(ENCODE_WORKER_MAX_CHUNK_ROWS, Math.ceil(len / (workers.length * 4)))
  );
  // Core samples selected cells before it encodes materialized rows. Preserve those reads for getters.
  const { keys, tags } = extractEncodeSchema(data, resolvedOpts.header, project);
  const batch = createEncodeRowBatch(data[0]!, keys ?? resolvedOpts.header, maxRows, project, keys, tags, data);
  return runWorkerEncode(workers, coreOptions, mimeType, len, signal, onProgress, (post, check) =>
    postEncodeRanges(len, maxRows, check, (start, end) => {
      post(batch(data, start, end), end === len);
    }, maxRows, 16.0),
    onPart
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
  onProgress?: ClientCSVOptions["onProgress"],
  onPart?: (chunk: Uint8Array, index: number) => void
): Promise<Blob> {
  // Custom worker URLs can share the pool with a concurrent caller.
  const packColumns = usingBundledWorkers(workers);
  const isNumeric = columns.every(col => col instanceof Float64Array);
  const bytesPerRow = Float64Array.BYTES_PER_ELEMENT * columns.length;
  const maxRows = isNumeric
    ? Math.max(1, Math.min(Math.ceil(rowCount / workers.length), Math.floor(ENCODE_NUMERIC_SLICE_BYTES / bytesPerRow)))
    : Math.max(ENCODE_MIN_CHUNK_ROWS, Math.min(ENCODE_MAX_CHUNK_ROWS, Math.ceil(rowCount / (workers.length * 4))));
  let columnarTags: string | undefined;
  if (packColumns && !Array.isArray(coreOptions.cast) && rowCount > 0 && columns.length > 0 && columns.length <= 64) {
    const sampleCount = rowCount < 5 ? rowCount : 5;
    const step = sampleCount > 1 ? Math.floor((rowCount - 1) / (sampleCount - 1)) : 1;
    let tStr = "";
    for (let c = 0; c < columns.length; c++) {
      const col = columns[c]!;
      if (col instanceof Float64Array && ArrayBuffer.isView(col) && col.length >= rowCount) {
        tStr += "f";
        continue;
      }
      if (col.length < rowCount) {
        tStr += "x";
        continue;
      }
      let tag = "";
      for (let s = 0; s < sampleCount; s++) {
        const idx = s === sampleCount - 1 ? rowCount - 1 : s * step;
        tag = mergeSampledEncodeTag(tag, col[idx]);
        if (tag === "x") break;
      }
      tStr += tag;
    }
    columnarTags = tStr;
  }
  return runWorkerEncode(workers, coreOptions, mimeType, rowCount, signal, onProgress, (post, check) =>
    postEncodeRanges(
      rowCount, maxRows, check,
      (start, end) => {
        const transfer: Transferable[] = [];
        const sliced = columns.map(col => sliceEncodeColumn(col, start, end, transfer, packColumns));
        post(
          { type: "encode-columnar", columns: sliced, keys, rowCount: end - start, tags: columnarTags },
          end === rowCount,
          transfer
        );
      },
      isNumeric ? maxRows : ENCODE_INITIAL_CHUNK_ROWS
    ),
    onPart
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
  onProgress?: (progress: ClientCSVEncodeProgress) => void,
  onPart?: (chunk: Uint8Array, index: number) => void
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
  }, onPart);
}

export async function encode(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions,
  onPart?: (chunk: Uint8Array, index: number) => void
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
  const resolvedOpts = resolveEncodeOptions(data, coreOptions);
  const workerCoreOptions: CSVOptions = { ...coreOptions, header: resolvedOpts.header };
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
        workerCoreOptions,
        mimeType,
        signal,
        onProgress,
        onPart
      );
    }
    const project = mode === "auto" && !Array.isArray(resolvedOpts.cast) && usingBundledWorkers(workers);
    return isArray
      ? encodeArrayInWorkerPool(workers, data, workerCoreOptions, resolvedOpts, mimeType, project, signal, onProgress, onPart)
      : encodeIterableInWorkerPool(
          workers,
          data as Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
          workerCoreOptions,
          resolvedOpts,
          mimeType,
          project,
          signal,
          onProgress,
          onPart
        );
  }

  if (columnarLayout !== null) {
    const blob = await encodeColumnarOnMainThread(
      columnarLayout.columns,
      columnarLayout.keys,
      columnarLayout.rowCount,
      resolvedOpts,
      mimeType,
      signal,
      onProgress
    );
    if (onPart && blob.size > 0) onPart(new Uint8Array(await blob.arrayBuffer()), 0);
    return blob;
  }
  if (isArray) {
    return encodeArrayOnMainThread(data, resolvedOpts, mimeType, signal, onProgress, onPart);
  }
  const blob = await encodeIterableOnMainThread(
    data as Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
    resolvedOpts,
    mimeType,
    signal,
    onProgress
  );
  if (onPart && blob.size > 0) onPart(new Uint8Array(await blob.arrayBuffer()), 0);
  return blob;
}

const EMPTY_BLOB = new Blob([]);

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
  const hasWorkerGlobal = typeof Worker !== "undefined";
  const hasFnCast = hasCustomCastFunctions(options?.cast);
  if (mode === "auto") {
    if (
      hasWorkerGlobal &&
      !hasFnCast &&
      estimateEncodeByteSize(data, keys ?? undefined) >= ENCODE_AUTO_WORKER_BYTES
    ) {
      return null;
    }
  } else if (typeof mode === "number") {
    if (hasWorkerGlobal && !hasFnCast && estimateEncodeByteSize(data, keys ?? undefined) >= mode) {
      return null;
    }
  }

  const session = createEncodeSession(data, resolvedOpts, DEFAULT_SERIALIZE, keys);
  const text = session.encodeRange(0, len, true);
  return { text, len };
}

export async function encodeToString(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): Promise<string> {
  const inline = tryEncodeInlineArrayText(data, options);
  if (inline !== null) {
    if (options?.onProgress && inline.len > 0) {
      options.onProgress({
        completedRows: inline.len,
        totalRows: inline.len,
        encodedBytes: mainThreadUtf8Encoder.encode(inline.text).byteLength,
        ratio: 1,
      });
    }
    return inline.text;
  }
  const blob = await encode(data, options);
  return blob.text();
}

export async function encodeToBytes(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): Promise<Uint8Array> {
  const inline = tryEncodeInlineArrayText(data, options);
  if (inline !== null) {
    const encoded = inline.text.length > 0 ? encodeUTF8Inline(inline.text) : new Uint8Array(0);
    if (options?.onProgress && inline.len > 0) {
      options.onProgress({
        completedRows: inline.len,
        totalRows: inline.len,
        encodedBytes: encoded.byteLength,
        ratio: 1,
      });
    }
    return encoded;
  }
  const blob = await encode(data, options);
  return new Uint8Array(await blob.arrayBuffer());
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
        options.onProgress({
          completedRows: inline.len,
          totalRows: inline.len,
          encodedBytes: encoded ? encoded.byteLength : 0,
          ratio: 1,
        });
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
  const ready = new Map<number, Uint8Array>();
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

  const completion = encode(data, options, (chunk, index) => {
    ready.set(index, chunk);
    if (index === nextIndex) notify();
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
      const chunk = ready.get(nextIndex)!;
      ready.delete(nextIndex++);
      if (chunk.byteLength > 0) yield chunk;
    }
    if (hasFailure) throw failure;
    if (done) {
      if (ready.size > 0) {
        const remaining = [...ready.keys()].sort((a, b) => a - b);
        for (const k of remaining) {
          const chunk = ready.get(k)!;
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
