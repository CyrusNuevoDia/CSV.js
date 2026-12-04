import { CSV } from "./index";
import {
  createColumnarEncodeSession,
  createEncodeSession,
  DEFAULT_SERIALIZE,
} from "./encoder";
import type { CSVOptions, ResolvedEncodeOptions } from "./types";

export type ClientToWorkerMessage =
  | {
      type: "parse";
      id: number;
      payload: string | ArrayBuffer | Blob;
      options: CSVOptions;
      checkBoundary?: boolean;
      delimCode?: number;
    }
  | {
      type: "stream";
      id: number;
      payload: string | ArrayBuffer | Blob;
      options: CSVOptions;
      batchSize: number;
      checkBoundary?: boolean;
      delimCode?: number;
    }
  | {
      type: "encode";
      id: number;
      data: readonly unknown[];
      options: CSVOptions;
      keys?: readonly string[];
      omitHeader?: boolean;
      prefixNewline?: boolean;
    }
  | {
      type: "encode-columnar";
      id: number;
      columns: readonly (Float64Array | readonly unknown[])[];
      keys: readonly string[];
      rowCount: number;
      options: CSVOptions;
      omitHeader?: boolean;
      prefixNewline?: boolean;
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
      type: "encode-result";
      id: number;
      buffer: ArrayBuffer;
    }
  | {
      type: "slice-unsafe";
      id: number;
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

/**
 * Verifies that a byte slice starting at STATE_CELL_START contains no stray mid-field
 * quotes and does not end inside an open quoted field (which would mean the split point
 * landed inside a multiline quoted value). Fast-paths quote-free slices via indexOf(34).
 */
function checkSliceBoundarySafe(bytes: Uint8Array, delimCode: number): boolean {
  if (bytes.indexOf(34) === -1) return true;

  const len = bytes.length;
  // 0 = CELL_START, 1 = IN_CELL, 2 = IN_QUOTE, 3 = AFTER_QUOTE
  let state = 0;
  for (let i = 0; i < len; i++) {
    const b = bytes[i]!;
    if (state === 2) {
      if (b === 34) {
        if (i + 1 < len && bytes[i + 1] === 34) {
          i++;
        } else {
          state = 3;
        }
      }
      continue;
    }
    if (b === delimCode || b === 10 || b === 13) {
      state = 0;
      continue;
    }
    if (state === 0) {
      state = b === 34 ? 2 : 1;
    } else if (b === 34) {
      // Stray quote in unquoted cell or after closing quote — fall back to single-worker
      return false;
    }
  }
  return state !== 2;
}

async function resolvePayload(
  payload: string | ArrayBuffer | Blob
): Promise<string | Uint8Array> {
  if (typeof payload === "string") return payload;
  if (payload instanceof ArrayBuffer) return new Uint8Array(payload);
  return new Uint8Array(await payload.arrayBuffer());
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

function collectTransferables(value: unknown, isColumnar: boolean): Transferable[] {
  if (value === null || typeof value !== "object") {
    return [];
  }

  // Fast path: standard row arrays never contain transferable buffers.
  if (Array.isArray(value) && !isColumnar) {
    return [];
  }

  const seen = new Set<ArrayBuffer>();
  const out: Transferable[] = [];

  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    addTransferableBuffer(value, seen, out);
    return out;
  }

  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      addTransferableBuffer(value[i], seen, out);
    }
    return out;
  }

  // Support columnar results (e.g. `{ col: Float64Array }` or nested objects).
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

async function handleParse(
  id: number,
  payload: string | ArrayBuffer | Blob,
  options: CSVOptions,
  checkBoundary?: boolean,
  delimCode?: number
): Promise<void> {
  try {
    const data = await resolvePayload(payload);
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }

    if (checkBoundary && data instanceof Uint8Array && delimCode !== undefined) {
      if (!checkSliceBoundarySafe(data, delimCode)) {
        workerScope.postMessage({ type: "slice-unsafe", id });
        return;
      }
    }

    const rows = CSV.parse(data, options);
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }

    const transfer = collectTransferables(rows, options.layout === "columns");
    if (transfer.length > 0) {
      workerScope.postMessage({ type: "parse-result", id, rows }, transfer);
    } else {
      workerScope.postMessage({ type: "parse-result", id, rows });
    }
  } catch (err) {
    cancelledIds.delete(id);
    postError(id, err);
  }
}

async function handleStream(
  id: number,
  payload: string | ArrayBuffer | Blob,
  options: CSVOptions,
  batchSize: number,
  checkBoundary?: boolean,
  delimCode?: number
): Promise<void> {
  const size = batchSize > 0 ? batchSize : 2000;
  let batch: unknown[] = [];
  let startIndex = 0;
  let rowIndex = 0;
  let batchesSent = 0;

  try {
    const data = await resolvePayload(payload);
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }

    if (checkBoundary && data instanceof Uint8Array && delimCode !== undefined) {
      if (!checkSliceBoundarySafe(data, delimCode)) {
        workerScope.postMessage({ type: "slice-unsafe", id });
        return;
      }
    }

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

const utf8Encoder = new TextEncoder();

function handleEncode(
  id: number,
  data: readonly unknown[],
  options: CSVOptions,
  keys?: readonly string[],
  omitHeader?: boolean,
  prefixNewline?: boolean
): void {
  try {
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }
    const nl = (options.lineDelimiter ?? options.line) || "\r\n";
    const resolved: ResolvedEncodeOptions = {
      header: options.header != null ? options.header : false,
      cast: options.cast != null ? options.cast : true,
      lineDelimiter: nl,
      cellDelimiter: (options.cellDelimiter ?? options.delimiter) || ",",
    };
    const session = createEncodeSession(data, resolved, DEFAULT_SERIALIZE, keys);
    let csv = session.encodeRange(0, data.length, !omitHeader);
    if (prefixNewline) {
      csv = nl + csv;
    }
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }
    const bytes = utf8Encoder.encode(csv);
    const buffer = bytes.buffer;
    workerScope.postMessage({ type: "encode-result", id, buffer }, [buffer]);
  } catch (err) {
    cancelledIds.delete(id);
    postError(id, err);
  }
}

function handleEncodeColumnar(
  id: number,
  columns: readonly (Float64Array | readonly unknown[])[],
  keys: readonly string[],
  rowCount: number,
  options: CSVOptions,
  omitHeader?: boolean,
  prefixNewline?: boolean
): void {
  try {
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }
    const nl = (options.lineDelimiter ?? options.line) || "\r\n";
    const resolved: ResolvedEncodeOptions = {
      header: options.header != null ? options.header : false,
      cast: options.cast != null ? options.cast : true,
      lineDelimiter: nl,
      cellDelimiter: (options.cellDelimiter ?? options.delimiter) || ",",
    };
    const session = createColumnarEncodeSession(
      columns,
      keys,
      rowCount,
      resolved,
      DEFAULT_SERIALIZE
    );
    let csv = session.encodeRange(0, rowCount, !omitHeader);
    if (prefixNewline) {
      csv = nl + csv;
    }
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }
    const bytes = utf8Encoder.encode(csv);
    const buffer = bytes.buffer;
    workerScope.postMessage({ type: "encode-result", id, buffer }, [buffer]);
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
    void handleParse(msg.id, msg.payload, msg.options, msg.checkBoundary, msg.delimCode);
    return;
  }

  if (msg.type === "encode") {
    handleEncode(msg.id, msg.data, msg.options, msg.keys, msg.omitHeader, msg.prefixNewline);
    return;
  }

  if (msg.type === "encode-columnar") {
    handleEncodeColumnar(
      msg.id,
      msg.columns,
      msg.keys,
      msg.rowCount,
      msg.options,
      msg.omitHeader,
      msg.prefixNewline
    );
    return;
  }

  if (msg.type === "stream") {
    void handleStream(
      msg.id,
      msg.payload,
      msg.options,
      msg.batchSize,
      msg.checkBoundary,
      msg.delimCode
    );
  }
};
