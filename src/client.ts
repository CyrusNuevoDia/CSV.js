import { CSV } from "./index";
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
const MAX_POOL_SIZE = 8;
const MIN_SLICE_BYTES = 512 * 1024;
const HEAD_SAMPLE_BYTES = 64 * 1024;
const BOUNDARY_PROBE_BYTES = 4096;
const ENCODE_INLINE_ROWS = 1000;
const ENCODE_SLICE_ROWS = 1000;
const ENCODE_AUTO_WORKER_ROWS = 4000;
const ENCODE_AUTO_WORKER_BYTES = 512 * 1024;
const ENCODE_WORKER_CHUNK_ROWS = 2000;
const ENCODE_INITIAL_CHUNK_ROWS = 1500;
const ENCODE_MIN_CHUNK_ROWS = 500;
const ENCODE_MAX_CHUNK_ROWS = 8000;
const ENCODE_WORKER_MAX_CHUNK_ROWS = 3000;
const ENCODE_ADAPTIVE_TARGET_MS = 4.0;
const ENCODE_MAX_WORKERS = 4;
const ENCODE_FRAME_BUDGET_MS = 5.0;

const mainThreadUtf8Encoder = new TextEncoder();

interface PendingParseRequest {
  kind: "parse";
  resolve: (value: unknown) => void;
  reject: (err: unknown) => void;
  onUnsafe?: () => void;
  cleanup: () => void;
}

interface PendingStreamRequest {
  kind: "stream";
  onBatch: (rows: unknown[], startIndex: number) => void;
  onEnd: () => void;
  onUnsafe?: () => void;
  onError: (err: unknown) => void;
  cleanup: () => void;
}

type PendingRequest = PendingParseRequest | PendingStreamRequest;

let workerPool: Worker[] = [];
let workerPoolUrl: string | null = null;
let idleTimer: ReturnType<typeof setTimeout> | null = null;
let lastIdleTimeoutMs = DEFAULT_IDLE_TIMEOUT_MS;
let nextRequestId = 1;
const pendingRequests = new Map<number, PendingRequest>();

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
  if (pendingRequests.size > 0 || workerPool.length === 0) return;
  if (timeoutMs <= 0) {
    terminateWorker();
    return;
  }
  idleTimer = setTimeout(() => {
    idleTimer = null;
    if (pendingRequests.size === 0) {
      terminateWorker();
    }
  }, timeoutMs);
  (idleTimer as unknown as { unref?: () => void }).unref?.();
}

function failAllPending(err: Error): void {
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
      req.resolve(msg.buffer);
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
  worker.onmessage = handleWorkerMessage;
  worker.onerror = (event: ErrorEvent) => {
    const err = new Error(event.message || "CSV worker error");
    if (workerPool.includes(worker)) {
      const toKill = workerPool;
      workerPool = [];
      workerPoolUrl = null;
      clearIdleTimer();
      for (let i = 0; i < toKill.length; i++) {
        toKill[i]!.terminate();
      }
    } else {
      worker.terminate();
    }
    failAllPending(err);
  };
  worker.onmessageerror = () => {
    const err = new Error("CSV worker message deserialization failed");
    if (workerPool.includes(worker)) {
      const toKill = workerPool;
      workerPool = [];
      workerPoolUrl = null;
      clearIdleTimer();
      for (let i = 0; i < toKill.length; i++) {
        toKill[i]!.terminate();
      }
    } else {
      worker.terminate();
    }
    failAllPending(err);
  };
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
    if (pendingRequests.size === 0) {
      terminateWorker();
    }
  }

  while (workerPool.length < targetSize) {
    workerPool.push(spawnWorker(workerUrl));
  }
  workerPoolUrl = urlStr;
  return workerPool.slice(0, targetSize);
}

function getOrCreateWorker(workerUrl: URL, idleTimeoutMs: number): Worker {
  return getOrCreateWorkerPool(workerUrl, idleTimeoutMs, 1)[0]!;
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

function findHeaderRecordEnd(bytes: Uint8Array, start: number): number {
  let inQuote = false;
  for (let i = start; i < bytes.length; i++) {
    const b = bytes[i]!;
    if (b === 34) {
      if (inQuote && i + 1 < bytes.length && bytes[i + 1] === 34) {
        i++;
      } else {
        inQuote = !inQuote;
      }
      continue;
    }
    if (inQuote) continue;
    if (b === 10) return i + 1;
    if (b === 13) {
      if (i + 1 < bytes.length && bytes[i + 1] === 10) return i + 2;
      return i + 1;
    }
  }
  return -1;
}

interface ParallelSlicePlan {
  slices: Array<[number, number]>;
  workerOptions: CSVOptions;
  delimCode: number;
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
  if (totalSize < DEFAULT_WORKER_THRESHOLD) {
    return null;
  }

  // Defer skip/limit to the sequential path for exact row-offset semantics without wasted work.
  if (
    (coreOptions.skip !== undefined && coreOptions.skip > 0) ||
    coreOptions.limit !== undefined
  ) {
    return null;
  }

  const explicitLine = coreOptions.lineDelimiter ?? coreOptions.line;
  if (
    explicitLine !== undefined &&
    explicitLine !== "\n" &&
    explicitLine !== "\r\n"
  ) {
    return null;
  }

  const explicitCell = coreOptions.cellDelimiter ?? coreOptions.delimiter;
  if (
    explicitCell !== undefined &&
    (explicitCell.length !== 1 || explicitCell.charCodeAt(0) >= 128)
  ) {
    return null;
  }

  const headEnd = Math.min(totalSize, HEAD_SAMPLE_BYTES);
  const headBytes = await readByteRange(input, 0, headEnd, signal);

  const bomOffset =
    headBytes.length >= 3 &&
    headBytes[0] === 0xef &&
    headBytes[1] === 0xbb &&
    headBytes[2] === 0xbf
      ? 3
      : 0;

  if (bomOffset >= headBytes.length) return null;

  // Leading blank lines can interact with header/blank-line rules; keep sequential.
  const firstByte = headBytes[bomOffset]!;
  if (firstByte === 10 || firstByte === 13) return null;

  const headNoBom = bomOffset > 0 ? headBytes.subarray(bomOffset) : headBytes;
  const lineDelim = explicitLine ?? detectLineDelimiterBytes(headNoBom);
  if (lineDelim !== "\n" && lineDelim !== "\r\n") {
    return null;
  }

  const cellDelim = explicitCell ?? detectCellDelimiterBytes(headNoBom, lineDelim);
  if (cellDelim.length !== 1 || cellDelim.charCodeAt(0) >= 128) {
    return null;
  }

  let dataStart = bomOffset;
  let workerOptions: CSVOptions;

  if (coreOptions.header === true) {
    const headerEnd = findHeaderRecordEnd(headBytes, bomOffset);
    if (headerEnd === -1 || headerEnd >= totalSize) {
      return null;
    }
    const parsedHeaderRows = CSV.parse<string[]>(
      headBytes.subarray(bomOffset, headerEnd),
      {
        header: false,
        cast: false,
        cellDelimiter: cellDelim,
        lineDelimiter: lineDelim,
      }
    );
    const parsedHeaders = parsedHeaderRows[0];
    if (!parsedHeaders || parsedHeaders.length === 0) {
      return null;
    }
    dataStart = headerEnd;
    workerOptions = {
      ...coreOptions,
      header: parsedHeaders,
      cellDelimiter: cellDelim,
      lineDelimiter: lineDelim,
    };
  } else {
    workerOptions = {
      ...coreOptions,
      cellDelimiter: cellDelim,
      lineDelimiter: lineDelim,
    };
  }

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
        return idx >= 0 ? approx + idx + 1 : -1;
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
    delimCode: cellDelim.charCodeAt(0),
  };
}

function mergeColumnVectors(vectors: CSVColumnData[]): CSVColumnData {
  let totalRows = 0;
  let allF64 = true;
  let nonEmptyCount = 0;

  for (let i = 0; i < vectors.length; i++) {
    const v = vectors[i]!;
    const len = v.length;
    if (len === 0) continue;
    nonEmptyCount++;
    totalRows += len;
    if (!(v instanceof Float64Array)) {
      allF64 = false;
    }
  }

  if (nonEmptyCount === 0) {
    return [];
  }

  if (allF64) {
    const merged = new Float64Array(totalRows);
    let offset = 0;
    for (let i = 0; i < vectors.length; i++) {
      const v = vectors[i] as Float64Array;
      if (v.length === 0) continue;
      merged.set(v, offset);
      offset += v.length;
    }
    return merged;
  }

  const merged = new Array<unknown>(totalRows);
  let offset = 0;
  for (let i = 0; i < vectors.length; i++) {
    const v = vectors[i]!;
    const len = v.length;
    for (let j = 0; j < len; j++) {
      merged[offset++] = v[j];
    }
  }
  return merged;
}

function mergeColumnarResults(
  parts: unknown[],
  hasHeaders: boolean
): CSVColumnarResult | CSVColumnData[] {
  if (!hasHeaders) {
    let maxCols = 0;
    const partRowCounts = new Array<number>(parts.length);
    for (let p = 0; p < parts.length; p++) {
      const arr = parts[p] as CSVColumnData[];
      if (arr.length > maxCols) maxCols = arr.length;
      partRowCounts[p] = arr.length > 0 ? arr[0]!.length : 0;
    }
    const mergedCols = new Array<CSVColumnData>(maxCols);
    for (let c = 0; c < maxCols; c++) {
      const colParts: CSVColumnData[] = [];
      for (let p = 0; p < parts.length; p++) {
        const arr = parts[p] as CSVColumnData[];
        if (c < arr.length) {
          colParts.push(arr[c]!);
        } else if (partRowCounts[p]! > 0) {
          const pad = new Array<unknown>(partRowCounts[p]!);
          pad.fill(undefined);
          colParts.push(pad);
        }
      }
      mergedCols[c] = mergeColumnVectors(colParts);
    }
    return mergedCols;
  }

  const first = parts[0] as CSVColumnarResult;
  const keys = Object.keys(first);
  const out: CSVColumnarResult = {};
  for (let k = 0; k < keys.length; k++) {
    const key = keys[k]!;
    const colParts = new Array<CSVColumnData>(parts.length);
    for (let p = 0; p < parts.length; p++) {
      colParts[p] = (parts[p] as CSVColumnarResult)[key] ?? [];
    }
    const merged = mergeColumnVectors(colParts);
    if (key === "__proto__") {
      Object.defineProperty(out, "__proto__", {
        value: merged,
        enumerable: true,
        writable: true,
        configurable: true,
      });
    } else {
      out[key] = merged;
    }
  }
  return out;
}

async function prepareWorkerPayload(
  input: ClientCSVInput,
  signal?: AbortSignal
): Promise<{ payload: string | ArrayBuffer | Blob; transfer: Transferable[] }> {
  throwIfAborted(signal);
  if (isBlobInput(input)) {
    const buf = await input.arrayBuffer();
    throwIfAborted(signal);
    return { payload: buf, transfer: [buf] };
  }
  if (input instanceof Uint8Array) {
    // Copy caller-owned bytes so we never detach their underlying ArrayBuffer.
    const copy = input.slice().buffer;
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
    const ab = input.slice(start, end).buffer;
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
  if (isBlobInput(input)) {
    const buf = await input.arrayBuffer();
    throwIfAborted(signal);
    return CSV.parse<T>(new Uint8Array(buf), coreOptions);
  }
  return CSV.parse<T>(input, coreOptions);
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

const SLICE_UNSAFE_SENTINEL = Symbol("slice-unsafe");

async function parseInWorkerPool<T>(
  workers: Worker[],
  input: Blob | Uint8Array,
  plan: ParallelSlicePlan,
  signal?: AbortSignal
): Promise<T[] | typeof SLICE_UNSAFE_SENTINEL> {
  const { slices, workerOptions, delimCode } = plan;
  const count = slices.length;

  return new Promise<T[] | typeof SLICE_UNSAFE_SENTINEL>((resolve, reject) => {
    if (signal?.aborted) {
      reject(createAbortError(signal));
      return;
    }

    const ids = new Array<number>(count);
    const results = new Array<unknown>(count);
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
          results[i] = value;
          completed++;
          if (completed === count) {
            settled = true;
            cleanupAll();
            if (workerOptions.layout === "columns") {
              const hasHeaders =
                workerOptions.header === true || Array.isArray(workerOptions.header);
              resolve(mergeColumnarResults(results, hasHeaders) as unknown as T[]);
            } else {
              let totalLen = 0;
              for (let p = 0; p < count; p++) {
                totalLen += (results[p] as unknown[]).length;
              }
              const merged = new Array<T>(totalLen);
              let off = 0;
              for (let p = 0; p < count; p++) {
                const chunk = results[p] as T[];
                for (let j = 0; j < chunk.length; j++) {
                  merged[off++] = chunk[j]!;
                }
              }
              resolve(merged);
            }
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

  const plan = await planParallelSlices(input, coreOptions, signal);
  if (plan !== null && (isBlobInput(input) || input instanceof Uint8Array)) {
    let workers: Worker[];
    try {
      workers = getOrCreateWorkerPool(workerUrl, idleTimeoutMs, plan.slices.length);
    } catch (err) {
      if (routing.strict) throw err;
      return parseOnMainThread<T>(input, coreOptions, signal);
    }

    const parallelRes = await parseInWorkerPool<T>(workers, input, plan, signal);
    if (parallelRes !== SLICE_UNSAFE_SENTINEL) {
      return parallelRes;
    }
    // Boundary landed inside a multiline quote or stray quote; fall back cleanly to single worker.
    const fallbackWorker = getOrCreateWorker(workerUrl, idleTimeoutMs);
    const { payload, transfer } = await prepareWorkerPayload(input, signal);
    return parseInWorker<T>(fallbackWorker, payload, transfer, coreOptions, signal);
  }

  let worker: Worker;
  try {
    worker = getOrCreateWorker(workerUrl, idleTimeoutMs);
  } catch (err) {
    if (routing.strict) throw err;
    return parseOnMainThread<T>(input, coreOptions, signal);
  }

  const { payload, transfer } = await prepareWorkerPayload(input, signal);
  return parseInWorker<T>(worker, payload, transfer, coreOptions, signal);
}

async function* streamOnMainThread<T>(
  input: ClientCSVInput,
  coreOptions: CSVOptions,
  signal?: AbortSignal
): AsyncIterableIterator<T> {
  throwIfAborted(signal);
  if (isBlobInput(input)) {
    const iterable = CSV.stream<T>(input.stream(), coreOptions);
    for await (const row of iterable) {
      throwIfAborted(signal);
      yield row;
    }
    return;
  }

  const iterable = CSV.stream<T>(input, coreOptions);
  for (const row of iterable) {
    throwIfAborted(signal);
    yield row;
  }
}

async function* streamInWorker<T>(
  worker: Worker,
  input: ClientCSVInput,
  coreOptions: CSVOptions,
  signal?: AbortSignal
): AsyncIterableIterator<T> {
  const { payload, transfer } = await prepareWorkerPayload(input, signal);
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
        for (let i = 0; i < batch.length; i++) {
          throwIfAborted(signal);
          yield batch[i]!;
        }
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
  batches: T[][];
  done: boolean;
  unsafe: boolean;
  hasError: boolean;
  error: unknown;
}

async function* streamInWorkerPool<T>(
  workers: Worker[],
  input: Blob | Uint8Array,
  plan: ParallelSlicePlan,
  workerUrl: URL,
  idleTimeoutMs: number,
  signal?: AbortSignal
): AsyncIterableIterator<T> {
  const { slices, workerOptions, delimCode } = plan;
  const count = slices.length;
  const totalSize = isBlobInput(input) ? input.size : input.byteLength;

  const slots: SliceStreamSlot<T>[] = new Array(count);
  let waiter: (() => void) | null = null;
  let aborted = false;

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

  const onAbort = () => {
    if (aborted) return;
    aborted = true;
    for (let i = 0; i < count; i++) {
      const slot = slots[i];
      if (slot && !slot.done) {
        slot.done = true;
        slot.hasError = true;
        slot.error = createAbortError(signal);
        pendingRequests.delete(slot.id);
      }
    }
    cleanup();
    wake();
    terminateWorker();
  };

  const cleanup = () => {
    signal?.removeEventListener("abort", onAbort);
  };

  signal?.addEventListener("abort", onAbort, { once: true });

  // Limit concurrent in-flight stream workers so worker postMessage bursts don't
  // saturate the main thread and drop 60fps frames, while keeping the next slice
  // parsing ahead in parallel.
  const STREAM_INFLIGHT = Math.min(2, count);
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
        slot.batches.push(rows as T[]);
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
      options: workerOptions,
      batchSize: STREAM_BATCH_SIZE,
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

  while (nextToLaunch < STREAM_INFLIGHT) {
    launchSlice(nextToLaunch++);
  }

  let fallbackFromOffset = -1;

  try {
    // Yield slices strictly in file order (0, 1, ..., count - 1).
    for (let i = 0; i < count; i++) {
      if (!slots[i]) {
        launchSlice(i);
        if (nextToLaunch <= i) nextToLaunch = i + 1;
      }
      const slot = slots[i]!;
      while (true) {
        while (slot.batches.length > 0) {
          const batch = slot.batches.shift()!;
          for (let j = 0; j < batch.length; j++) {
            throwIfAborted(signal);
            yield batch[j]!;
          }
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
    cancelRange(0);
    cleanup();
    scheduleIdleTerminate(lastIdleTimeoutMs);
  }

  if (fallbackFromOffset >= 0) {
    throwIfAborted(signal);
    const remainder = isBlobInput(input)
      ? input.slice(fallbackFromOffset, totalSize)
      : input.subarray(fallbackFromOffset, totalSize);
    const fallbackWorker = getOrCreateWorker(workerUrl, idleTimeoutMs);
    yield* streamInWorker<T>(fallbackWorker, remainder, workerOptions, signal);
  }
}

async function* createClientStream<T>(
  input: ClientCSVInput,
  options?: ClientCSVOptions
): AsyncIterableIterator<T> {
  const signal = options?.signal;
  throwIfAborted(signal);

  const routing = decideRouting(input, options);
  const coreOptions = extractCoreOptions(options);

  if (!routing.useWorker) {
    yield* streamOnMainThread<T>(input, coreOptions, signal);
    return;
  }

  const idleTimeoutMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
  const workerUrl = resolveWorkerUrl(options?.workerUrl);

  const plan = await planParallelSlices(input, coreOptions, signal);
  if (plan !== null && (isBlobInput(input) || input instanceof Uint8Array)) {
    let workers: Worker[];
    try {
      workers = getOrCreateWorkerPool(workerUrl, idleTimeoutMs, plan.slices.length);
    } catch (err) {
      if (routing.strict) throw err;
      yield* streamOnMainThread<T>(input, coreOptions, signal);
      return;
    }

    yield* streamInWorkerPool<T>(workers, input, plan, workerUrl, idleTimeoutMs, signal);
    return;
  }

  let worker: Worker;
  try {
    worker = getOrCreateWorker(workerUrl, idleTimeoutMs);
  } catch (err) {
    if (routing.strict) throw err;
    yield* streamOnMainThread<T>(input, coreOptions, signal);
    return;
  }

  yield* streamInWorker<T>(worker, input, coreOptions, signal);
}

async function consumeStreamWithCallback<T>(
  iterable: AsyncIterableIterator<T>,
  callback: (record: T, index: number) => void
): Promise<void> {
  let index = 0;
  for await (const row of iterable) {
    callback(row, index++);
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
  if (typeof optionsOrCallback === "function") {
    return consumeStreamWithCallback(
      createClientStream<T>(input),
      optionsOrCallback
    );
  }

  const iterable = createClientStream<T>(input, optionsOrCallback);
  if (callback) {
    return consumeStreamWithCallback(iterable, callback);
  }
  return iterable;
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

function estimateEncodeByteSize(data: readonly unknown[]): number {
  const len = data.length;
  if (len === 0) return 0;
  const sampleCount = Math.min(len, 5);
  const step = sampleCount > 1 ? Math.floor((len - 1) / (sampleCount - 1)) : 1;
  let totalSampleBytes = 0;
  for (let s = 0; s < sampleCount; s++) {
    const row = data[s === sampleCount - 1 ? len - 1 : s * step];
    if (Array.isArray(row)) {
      for (let i = 0; i < row.length; i++) {
        const v = row[i];
        totalSampleBytes += typeof v === "string" ? v.length + 3 : 8;
      }
    } else if (row != null && typeof row === "object") {
      const vals = Object.values(row as Record<string, unknown>);
      for (let i = 0; i < vals.length; i++) {
        const v = vals[i];
        totalSampleBytes += typeof v === "string" ? v.length + 3 : 8;
      }
    }
  }
  return Math.ceil((totalSampleBytes / sampleCount) * len);
}

function sendEncodeChunkToWorker(
  worker: Worker,
  chunk: readonly unknown[],
  coreOptions: CSVOptions,
  keys: readonly string[] | null,
  omitHeader: boolean,
  prefixNewline: boolean,
  signal?: AbortSignal
): { id: number; promise: Promise<ArrayBuffer> } {
  const id = nextRequestId++;
  const promise = new Promise<ArrayBuffer>((resolve, reject) => {
    if (signal?.aborted) {
      reject(createAbortError(signal));
      return;
    }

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

    const msg: ClientToWorkerMessage = {
      type: "encode",
      id,
      data: chunk,
      options: coreOptions,
      keys: keys ?? undefined,
      omitHeader,
      prefixNewline,
    };

    try {
      worker.postMessage(msg);
    } catch (err) {
      pendingRequests.delete(id);
      cleanup();
      scheduleIdleTerminate(lastIdleTimeoutMs);
      reject(err);
    }
  });

  return { id, promise };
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

function sendColumnarEncodeChunkToWorker(
  worker: Worker,
  columns: readonly (Float64Array | readonly unknown[])[],
  keys: readonly string[],
  rowCount: number,
  transfer: Transferable[],
  coreOptions: CSVOptions,
  omitHeader: boolean,
  prefixNewline: boolean,
  signal?: AbortSignal
): { id: number; promise: Promise<ArrayBuffer> } {
  const id = nextRequestId++;
  const promise = new Promise<ArrayBuffer>((resolve, reject) => {
    if (signal?.aborted) {
      reject(createAbortError(signal));
      return;
    }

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

    const msg: ClientToWorkerMessage = {
      type: "encode-columnar",
      id,
      columns,
      keys,
      rowCount,
      options: coreOptions,
      omitHeader,
      prefixNewline,
    };

    try {
      if (transfer.length > 0) {
        worker.postMessage(msg, transfer);
      } else {
        worker.postMessage(msg);
      }
    } catch (err) {
      pendingRequests.delete(id);
      cleanup();
      scheduleIdleTerminate(lastIdleTimeoutMs);
      reject(err);
    }
  });

  return { id, promise };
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

  const nl = session.lineDelimiter;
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
    const buf = mainThreadUtf8Encoder.encode(start > 0 ? nl + chunk : chunk).buffer;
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

async function encodeArrayInWorkerPool(
  workers: Worker[],
  data: readonly ClientCSVEncodeRow[],
  coreOptions: CSVOptions,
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

  const objectKeys = extractObjectKeys(data[0], resolvedOpts.header);
  const promises: Promise<ArrayBuffer>[] = [];
  const workerCount = workers.length;
  // Cap per-chunk size so workers stay evenly pipelined without a large tail chunk.
  const maxChunkRows = Math.max(
    ENCODE_MIN_CHUNK_ROWS,
    Math.min(ENCODE_WORKER_MAX_CHUNK_ROWS, Math.ceil(len / (workerCount * 8)))
  );
  const sizer = createAdaptiveChunkSizer(
    ENCODE_INITIAL_CHUNK_ROWS,
    ENCODE_MIN_CHUNK_ROWS,
    maxChunkRows,
    ENCODE_ADAPTIVE_TARGET_MS
  );
  let sliceStart = performance.now();
  let chunkIdx = 0;
  let completedRows = 0;
  let encodedBytes = 0;

  for (let start = 0; start < len; ) {
    const end = Math.min(start + sizer.nextSize(), len);
    const count = end - start;
    const t0 = performance.now();
    const slice = start === 0 && end === len ? data : data.slice(start, end);
    const worker = workers[chunkIdx % workerCount]!;
    let p = sendEncodeChunkToWorker(
      worker,
      slice,
      coreOptions,
      objectKeys,
      chunkIdx > 0,
      chunkIdx > 0,
      signal
    ).promise;
    if (onProgress) {
      p = p.then((buf) => {
        completedRows += count;
        encodedBytes += buf.byteLength;
        onProgress({
          completedRows,
          totalRows: len,
          encodedBytes,
          ratio: completedRows / len,
        });
        return buf;
      });
    }
    promises.push(p);
    const now = performance.now();
    sizer.record(count, now - t0);
    start = end;
    chunkIdx++;

    if (start < len && now - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
      await yieldMacrotask();
      throwIfAborted(signal);
      sliceStart = performance.now();
    }
  }

  const buffers = await Promise.all(promises);
  throwIfAborted(signal);
  return new Blob(buffers, { type: mimeType });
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

  const nl = session.lineDelimiter;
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
    const buf = mainThreadUtf8Encoder.encode(start > 0 ? nl + chunk : chunk).buffer;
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

async function encodeColumnarInWorkerPool(
  workers: Worker[],
  columns: readonly (Float64Array | readonly unknown[])[],
  keys: readonly string[],
  rowCount: number,
  coreOptions: CSVOptions,
  mimeType: string,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void
): Promise<Blob> {
  throwIfAborted(signal);
  if (rowCount === 0) {
    return new Blob([], { type: mimeType });
  }

  const colCount = columns.length;
  const promises: Promise<ArrayBuffer>[] = [];
  const workerCount = workers.length;
  const maxChunkRows = Math.max(
    ENCODE_MIN_CHUNK_ROWS,
    Math.min(ENCODE_MAX_CHUNK_ROWS, Math.ceil(rowCount / (workerCount * 4)))
  );
  const sizer = createAdaptiveChunkSizer(
    ENCODE_INITIAL_CHUNK_ROWS,
    ENCODE_MIN_CHUNK_ROWS,
    maxChunkRows,
    ENCODE_ADAPTIVE_TARGET_MS
  );
  let sliceStart = performance.now();
  let chunkIdx = 0;
  let completedRows = 0;
  let encodedBytes = 0;

  for (let start = 0; start < rowCount; ) {
    const end = Math.min(start + sizer.nextSize(), rowCount);
    const count = end - start;
    const t0 = performance.now();

    const slicedCols = new Array<Float64Array | readonly unknown[]>(colCount);
    const transfer: Transferable[] = [];
    for (let c = 0; c < colCount; c++) {
      const col = columns[c]!;
      if (col instanceof Float64Array) {
        const sliced = col.slice(start, end);
        slicedCols[c] = sliced;
        transfer.push(sliced.buffer);
      } else {
        slicedCols[c] = col.slice(start, end);
      }
    }

    const worker = workers[chunkIdx % workerCount]!;
    let p = sendColumnarEncodeChunkToWorker(
      worker,
      slicedCols,
      keys,
      count,
      transfer,
      coreOptions,
      chunkIdx > 0,
      chunkIdx > 0,
      signal
    ).promise;
    if (onProgress) {
      p = p.then((buf) => {
        completedRows += count;
        encodedBytes += buf.byteLength;
        onProgress({
          completedRows,
          totalRows: rowCount,
          encodedBytes,
          ratio: completedRows / rowCount,
        });
        return buf;
      });
    }
    promises.push(p);
    const now = performance.now();
    sizer.record(count, now - t0);
    start = end;
    chunkIdx++;

    if (start < rowCount && now - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
      await yieldMacrotask();
      throwIfAborted(signal);
      sliceStart = performance.now();
    }
  }

  const buffers = await Promise.all(promises);
  throwIfAborted(signal);
  return new Blob(buffers, { type: mimeType });
}

async function encodeIterableOnMainThread(
  input: Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
  resolvedOpts: ResolvedEncodeOptions,
  mimeType: string,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void
): Promise<Blob> {
  throwIfAborted(signal);
  const nl = resolvedOpts.lineDelimiter;
  const parts: ArrayBuffer[] = [];
  let batch: ClientCSVEncodeRow[] = [];
  let objectKeys: string[] | null | undefined;
  let isFirstBatch = true;
  let sliceStart = performance.now();
  let completedRows = 0;
  let encodedBytes = 0;

  const flushBatch = () => {
    const batchLen = batch.length;
    if (batchLen === 0) return;
    if (objectKeys === undefined) {
      objectKeys = extractObjectKeys(batch[0], resolvedOpts.header);
    }
    const session = createEncodeSession(batch, resolvedOpts, DEFAULT_SERIALIZE, objectKeys);
    const chunk = session.encodeRange(0, batchLen, isFirstBatch);
    let buf: ArrayBuffer;
    if (isFirstBatch) {
      buf = mainThreadUtf8Encoder.encode(chunk).buffer;
      isFirstBatch = false;
    } else {
      buf = mainThreadUtf8Encoder.encode(nl + chunk).buffer;
    }
    parts.push(buf);
    if (onProgress) {
      completedRows += batchLen;
      encodedBytes += buf.byteLength;
      onProgress({
        completedRows,
        encodedBytes,
      });
    }
    batch = [];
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

  flushBatch();
  return new Blob(parts, { type: mimeType });
}

async function encodeIterableInWorkerPool(
  workers: Worker[],
  input: Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
  coreOptions: CSVOptions,
  resolvedOpts: ResolvedEncodeOptions,
  mimeType: string,
  signal?: AbortSignal,
  onProgress?: (progress: ClientCSVEncodeProgress) => void
): Promise<Blob> {
  throwIfAborted(signal);
  const promises: Promise<ArrayBuffer>[] = [];
  const workerCount = workers.length;
  let batch: ClientCSVEncodeRow[] = [];
  let objectKeys: string[] | null | undefined;
  let chunkIdx = 0;
  let sliceStart = performance.now();
  let completedRows = 0;
  let encodedBytes = 0;

  const dispatchBatch = () => {
    const batchLen = batch.length;
    if (batchLen === 0) return;
    if (objectKeys === undefined) {
      objectKeys = extractObjectKeys(batch[0], resolvedOpts.header);
    }
    const worker = workers[chunkIdx % workerCount]!;
    const omitHeader = chunkIdx > 0;
    const prefixNewline = chunkIdx > 0;
    let p = sendEncodeChunkToWorker(
      worker,
      batch,
      coreOptions,
      objectKeys,
      omitHeader,
      prefixNewline,
      signal
    ).promise;
    if (onProgress) {
      p = p.then((buf) => {
        completedRows += batchLen;
        encodedBytes += buf.byteLength;
        onProgress({
          completedRows,
          encodedBytes,
        });
        return buf;
      });
    }
    promises.push(p);
    batch = [];
    chunkIdx++;
  };

  if (typeof (input as AsyncIterable<ClientCSVEncodeRow>)[Symbol.asyncIterator] === "function") {
    for await (const row of input as AsyncIterable<ClientCSVEncodeRow>) {
      throwIfAborted(signal);
      batch.push(row);
      if (batch.length >= ENCODE_WORKER_CHUNK_ROWS) {
        dispatchBatch();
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
      if (batch.length >= ENCODE_WORKER_CHUNK_ROWS) {
        dispatchBatch();
        if (performance.now() - sliceStart >= ENCODE_FRAME_BUDGET_MS) {
          await yieldMacrotask();
          throwIfAborted(signal);
          sliceStart = performance.now();
        }
      }
    }
  }

  dispatchBatch();
  if (promises.length === 0) {
    return new Blob([], { type: mimeType });
  }
  const buffers = await Promise.all(promises);
  throwIfAborted(signal);
  return new Blob(buffers, { type: mimeType });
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
          estimateEncodeByteSize(data) >= ENCODE_AUTO_WORKER_BYTES;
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
    return isArray
      ? encodeArrayInWorkerPool(workers, data, coreOptions, resolvedOpts, mimeType, signal, onProgress)
      : encodeIterableInWorkerPool(
          workers,
          data as Iterable<ClientCSVEncodeRow> | AsyncIterable<ClientCSVEncodeRow>,
          coreOptions,
          resolvedOpts,
          mimeType,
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
