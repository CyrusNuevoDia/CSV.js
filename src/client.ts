import { CSV } from "./index";
import type {
  ClientToWorkerMessage,
  WorkerToClientMessage,
} from "./client-worker";
import type { CSVCastOption, CSVOptions } from "./types";

export type ClientCSVInput = File | Blob | Uint8Array | string;

export interface ClientCSVOptions extends CSVOptions {
  worker?: "auto" | boolean | number;
  idleTimeoutMs?: number;
  signal?: AbortSignal;
  workerUrl?: string | URL;
}

const DEFAULT_WORKER_THRESHOLD = 3 * 1024 * 1024;
const DEFAULT_IDLE_TIMEOUT_MS = 10_000;
const STREAM_BATCH_SIZE = 2000;

interface PendingParseRequest {
  kind: "parse";
  resolve: (value: unknown) => void;
  reject: (err: unknown) => void;
  cleanup: () => void;
}

interface PendingStreamRequest {
  kind: "stream";
  onBatch: (rows: unknown[], startIndex: number) => void;
  onEnd: () => void;
  onError: (err: unknown) => void;
  cleanup: () => void;
}

type PendingRequest = PendingParseRequest | PendingStreamRequest;

let singletonWorker: Worker | null = null;
let singletonWorkerUrl: string | null = null;
let idleTimer: ReturnType<typeof setTimeout> | null = null;
let lastIdleTimeoutMs = DEFAULT_IDLE_TIMEOUT_MS;
let nextRequestId = 1;
const pendingRequests = new Map<number, PendingRequest>();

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
  if (pendingRequests.size > 0 || singletonWorker === null) return;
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

function getOrCreateWorker(workerUrl: URL, idleTimeoutMs: number): Worker {
  const urlStr = workerUrl.href;
  lastIdleTimeoutMs = idleTimeoutMs;
  clearIdleTimer();

  if (singletonWorker !== null) {
    if (singletonWorkerUrl === urlStr) {
      return singletonWorker;
    }
    if (pendingRequests.size === 0) {
      terminateWorker();
    }
  }

  const worker = new Worker(workerUrl, { type: "module" });
  worker.onmessage = handleWorkerMessage;
  worker.onerror = (event: ErrorEvent) => {
    const err = new Error(event.message || "CSV worker error");
    if (singletonWorker === worker) {
      singletonWorker = null;
      singletonWorkerUrl = null;
    }
    clearIdleTimer();
    worker.terminate();
    failAllPending(err);
  };
  worker.onmessageerror = () => {
    const err = new Error("CSV worker message deserialization failed");
    if (singletonWorker === worker) {
      singletonWorker = null;
      singletonWorkerUrl = null;
    }
    clearIdleTimer();
    worker.terminate();
    failAllPending(err);
  };

  singletonWorker = worker;
  singletonWorkerUrl = urlStr;
  return worker;
}

export function terminateWorker(): void {
  clearIdleTimer();
  const worker = singletonWorker;
  singletonWorker = null;
  singletonWorkerUrl = null;
  if (worker !== null) {
    worker.terminate();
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

async function prepareWorkerPayload(
  input: ClientCSVInput,
  signal?: AbortSignal
): Promise<{ payload: string | ArrayBuffer; transfer: Transferable[] }> {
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
  payload: string | ArrayBuffer,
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
