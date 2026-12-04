import { CSV } from "./index";
import type { CSVOptions } from "./types";

export type ClientToWorkerMessage =
  | {
      type: "parse";
      id: number;
      payload: string | ArrayBuffer;
      options: CSVOptions;
    }
  | {
      type: "stream";
      id: number;
      payload: string | ArrayBuffer;
      options: CSVOptions;
      batchSize: number;
    }
  | {
      type: "cancel";
      id: number;
    };

export type WorkerToClientMessage =
  | {
      type: "parse-result";
      id: number;
      rows: unknown;
    }
  | {
      type: "stream-batch";
      id: number;
      rows: unknown[];
      startIndex: number;
    }
  | {
      type: "stream-end";
      id: number;
    }
  | {
      type: "error";
      id: number;
      message: string;
      name?: string;
      stack?: string;
    };

interface WorkerScopeLike {
  onmessage: ((event: MessageEvent<ClientToWorkerMessage>) => void) | null;
  postMessage(message: WorkerToClientMessage, transfer?: Transferable[]): void;
}

const workerScope = self as unknown as WorkerScopeLike;
const cancelledIds = new Set<number>();

// Yield every N batches during streaming so incoming "cancel" messages can
// interrupt large streams without incurring setTimeout's 4ms browser clamping.
const YIELD_EVERY_BATCHES = 8;

function yieldTurn(): Promise<void> {
  if (typeof MessageChannel !== "undefined") {
    return new Promise<void>((resolve) => {
      const channel = new MessageChannel();
      channel.port1.onmessage = () => {
        channel.port1.close();
        channel.port2.close();
        resolve();
      };
      channel.port2.postMessage(null);
    });
  }
  return Promise.resolve();
}

function addTransferableBuffer(
  value: unknown,
  seen: Set<ArrayBuffer>,
  out: Transferable[]
): void {
  if (value instanceof ArrayBuffer) {
    if (!seen.has(value)) {
      seen.add(value);
      out.push(value);
    }
    return;
  }
  if (ArrayBuffer.isView(value) && value.buffer instanceof ArrayBuffer) {
    if (!seen.has(value.buffer)) {
      seen.add(value.buffer);
      out.push(value.buffer);
    }
  }
}

function collectTransferables(value: unknown): Transferable[] {
  // Fast path: standard row arrays never contain transferable buffers.
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return [];
  }

  const seen = new Set<ArrayBuffer>();
  const out: Transferable[] = [];

  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    addTransferableBuffer(value, seen, out);
    return out;
  }

  // Support columnar results (e.g. `{ columns: { col: Float64Array } }` or `{ col: Float64Array }`).
  for (const prop of Object.values(value as Record<string, unknown>)) {
    if (prop === null || typeof prop !== "object") continue;
    if (prop instanceof ArrayBuffer || ArrayBuffer.isView(prop)) {
      addTransferableBuffer(prop, seen, out);
    } else if (!Array.isArray(prop)) {
      for (const nested of Object.values(prop as Record<string, unknown>)) {
        addTransferableBuffer(nested, seen, out);
      }
    }
  }

  return out;
}

function postError(id: number, err: unknown): void {
  if (err instanceof Error) {
    workerScope.postMessage({
      type: "error",
      id,
      message: err.message,
      name: err.name,
      stack: err.stack,
    });
    return;
  }
  workerScope.postMessage({
    type: "error",
    id,
    message: String(err),
  });
}

async function handleStream(
  id: number,
  payload: string | ArrayBuffer,
  options: CSVOptions,
  batchSize: number
): Promise<void> {
  const data = typeof payload === "string" ? payload : new Uint8Array(payload);
  const size = batchSize > 0 ? batchSize : 2000;
  let batch: unknown[] = [];
  let startIndex = 0;
  let rowIndex = 0;
  let batchesSent = 0;

  try {
    for (const row of CSV.stream(data, options)) {
      if (cancelledIds.has(id)) {
        cancelledIds.delete(id);
        return;
      }

      if (batch.length === 0) {
        startIndex = rowIndex;
      }
      batch.push(row);
      rowIndex++;

      if (batch.length >= size) {
        workerScope.postMessage({
          type: "stream-batch",
          id,
          rows: batch,
          startIndex,
        });
        batch = [];
        batchesSent++;

        if (batchesSent % YIELD_EVERY_BATCHES === 0) {
          await yieldTurn();
          if (cancelledIds.has(id)) {
            cancelledIds.delete(id);
            return;
          }
        }
      }
    }

    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }

    if (batch.length > 0) {
      workerScope.postMessage({
        type: "stream-batch",
        id,
        rows: batch,
        startIndex,
      });
    }

    workerScope.postMessage({
      type: "stream-end",
      id,
    });
  } catch (err) {
    cancelledIds.delete(id);
    postError(id, err);
  }
}

workerScope.onmessage = (event: MessageEvent<ClientToWorkerMessage>) => {
  const msg = event.data;
  if (!msg) return;

  if (msg.type === "cancel") {
    cancelledIds.add(msg.id);
    return;
  }

  if (msg.type === "parse") {
    try {
      const data =
        typeof msg.payload === "string" ? msg.payload : new Uint8Array(msg.payload);
      const rows = CSV.parse(data, msg.options);
      const transfer = collectTransferables(rows);
      if (transfer.length > 0) {
        workerScope.postMessage({ type: "parse-result", id: msg.id, rows }, transfer);
      } else {
        workerScope.postMessage({ type: "parse-result", id: msg.id, rows });
      }
    } catch (err) {
      postError(msg.id, err);
    }
    return;
  }

  if (msg.type === "stream") {
    void handleStream(msg.id, msg.payload, msg.options, msg.batchSize);
  }
};
