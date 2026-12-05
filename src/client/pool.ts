import type { CSVOptions, CSVCastOption } from "../types";
import type { ClientCSVOptions } from "./types";
import type { WorkerToClientMessage } from "./worker";

export const DEFAULT_IDLE_TIMEOUT_MS = 10_000;
export const MAX_POOL_SIZE = 8;

export const mainThreadUtf8Encoder = /* @__PURE__ */ new TextEncoder();

interface PendingRequest {
  receive(message: Exclude<WorkerToClientMessage, { type: "error" }>): void;
  reject(error: Error): void;
}

const workerPool: Worker[] = [];
const bundledWorkers = new WeakSet<Worker>();
let workerPoolUrl: string | undefined;
let idleTimer: ReturnType<typeof setTimeout> | undefined;
let lastIdleTimeoutMs = DEFAULT_IDLE_TIMEOUT_MS;
let nextRequestId = 1;

export function allocateRequestId(): number {
  return nextRequestId++;
}

export const pendingRequests = new Map<number, PendingRequest>();
// A consumer can pause between slices after every in-flight worker has replied.
export const activeStreams = new Set<(error: Error) => void>();

export class WorkerStartupError extends Error {}

export function createAbortError(signal?: AbortSignal): Error {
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

export function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw createAbortError(signal);
  }
}

const clientOptionKeys = ["worker", "packed", "idleTimeoutMs", "signal", "workerUrl", "onProgress"];

export function extractCoreOptions(options?: ClientCSVOptions): CSVOptions {
  if (!options) return {};
  const core: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(options)) {
    if (value !== undefined && !clientOptionKeys.includes(key)) {
      core[key] = value;
    }
  }
  return core as CSVOptions;
}

export function resolveWorkerUrl(workerUrl?: string | URL): URL {
  if (workerUrl instanceof URL) return workerUrl;
  if (typeof workerUrl === "string") return new URL(workerUrl, import.meta.url);
  return new URL("./client-worker.mjs", import.meta.url);
}

function clearIdleTimer(): void {
  clearTimeout(idleTimer);
  idleTimer = undefined;
}

export function poolIsIdle(): boolean {
  return pendingRequests.size === 0 && activeStreams.size === 0;
}

export function scheduleIdleTerminate(timeoutMs = lastIdleTimeoutMs): void {
  clearIdleTimer();
  if (!poolIsIdle() || workerPool.length === 0) return;
  if (timeoutMs <= 0) {
    terminateWorker();
    return;
  }
  idleTimer = setTimeout(() => {
    idleTimer = undefined;
    if (poolIsIdle()) {
      terminateWorker();
    }
  }, timeoutMs);
  (idleTimer as unknown as { unref?: () => void }).unref?.();
}

function closePool(error: Error): void {
  clearIdleTimer();
  for (const worker of workerPool.splice(0)) worker.terminate();

  for (const fail of activeStreams) fail(error);
  activeStreams.clear();
  const pending = Array.from(pendingRequests.values());
  pendingRequests.clear();
  for (const request of pending) request.reject(error);
}

function handleWorkerMessage({ data }: MessageEvent<WorkerToClientMessage>): void {
  const request = data && pendingRequests.get(data.id);
  if (!request) return;
  if (data.type === "error") {
    const error = new Error(data.message);
    if (data.name) error.name = data.name;
    if (data.stack) error.stack = data.stack;
    request.reject(error);
  } else {
    request.receive(data);
  }
}

function spawnWorker(workerUrl: URL): Worker {
  const worker = new Worker(workerUrl, { type: "module" });
  if (workerUrl.href === resolveWorkerUrl().href) bundledWorkers.add(worker);
  let started = false;
  worker.onmessage = (event) => {
    started = true;
    handleWorkerMessage(event);
  };
  const failPool = (error: Error) => {
    // Several blocked workers can report errors after a replacement pool starts.
    if (!workerPool.includes(worker)) return;
    closePool(error);
  };
  worker.onerror = (event: ErrorEvent) => {
    const message = event.message || "CSV worker error";
    failPool(started ? new Error(message) : new WorkerStartupError(message));
  };
  worker.onmessageerror = () => failPool(new Error("CSV worker message deserialization failed"));
  return worker;
}

export function getOrCreateWorkerPool(
  workerUrl: URL,
  idleTimeoutMs: number,
  targetSize: number
): Worker[] {
  const urlStr = workerUrl.href;
  lastIdleTimeoutMs = idleTimeoutMs;
  clearIdleTimer();

  if (workerPool.length && workerPoolUrl !== urlStr && poolIsIdle()) terminateWorker();

  while (workerPool.length < targetSize) {
    workerPool.push(spawnWorker(workerUrl));
  }
  workerPoolUrl = urlStr;
  return workerPool.slice(0, targetSize);
}

export function terminateWorker(): void {
  closePool(createAbortError());
}

export function workersAvailable(mode: ClientCSVOptions["worker"], cast: CSVCastOption | undefined): boolean {
  if (mode === false) return false;
  const available = typeof Worker !== "undefined";
  const custom = Array.isArray(cast) && Array.prototype.some.call(cast, value => typeof value === "function");
  if (mode === true) {
    if (!available) throw new Error("Web Workers are not available in this environment.");
    if (custom) throw new Error(
      "Custom cast functions cannot be used with worker: true because functions cannot be cloned across postMessage."
    );
  }
  return available && !custom;
}

export function yieldMacrotask(): Promise<void> {
  return new Promise(resolve => {
    if (typeof MessageChannel === "undefined") {
      setTimeout(resolve, 0);
      return;
    }
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = () => {
      port1.close();
      port2.close();
      resolve();
    };
    port2.postMessage(null);
  });
}

export function isBundledWorker(worker: Worker): boolean {
  return bundledWorkers.has(worker);
}

export function usingBundledWorkers(workers: Worker[]): boolean {
  // Custom worker URLs can share the pool with a concurrent caller.
  return workers.every(isBundledWorker);
}
