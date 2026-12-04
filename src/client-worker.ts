import { CSV } from "./index";
import { getWASMSIMDScanner, WASM_CROSSOVER_BYTES } from "./wasm-simd";
import {
  createColumnarEncodeSession,
  createEncodeSession,
  DEFAULT_SERIALIZE,
} from "./encoder";
import type { CSVColumnData, CSVOptions, ResolvedEncodeOptions } from "./types";

export interface PackedStrings {
  text: string;
  lengths: Uint8Array | Uint32Array;
}

/** Row-major UTF-16 lengths. 0xffff consumes the next non-string value. */
export interface PackedRows {
  width: number;
  lengths: Uint16Array;
  text: string;
  other: unknown[];
}

export interface DictionaryColumn {
  dictionary: unknown[];
  indices: Uint16Array;
}

export type ColumnPart = CSVColumnData | PackedStrings | DictionaryColumn;

export type EncodeColumnSlice = Float64Array | readonly unknown[] | PackedStrings;

export type EncodePayload =
  | { type: "encode"; data: readonly unknown[]; keys?: readonly string[] }
  | {
      type: "encode-columnar";
      columns: readonly EncodeColumnSlice[];
      keys: readonly string[];
      rowCount: number;
    };

export type ClientToWorkerMessage =
  | {
      type: "parse";
      id: number;
      payload: string | ArrayBuffer | Blob;
      options: CSVOptions;
      packColumns?: boolean;
      checkBoundary?: boolean;
      delimCode?: number;
    }
  | {
      type: "stream";
      id: number;
      payload: string | ArrayBuffer | Blob;
      options: CSVOptions;
      batchSize: number;
      rowWidth?: number;
      compactRows?: boolean;
      checkBoundary?: boolean;
      delimCode?: number;
    }
  | (EncodePayload & {
      id: number;
      options: CSVOptions;
      omitHeader?: boolean;
      prefixNewline?: boolean;
      blobResult?: boolean;
      boundary?: { prefix: string; suffix: string };
    })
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
      blob: Blob;
    }
  | { type: "encode-result"; id: number; buffer: ArrayBuffer }
  | {
      type: "slice-unsafe";
      id: number;
    }
  | {
      type: "stream-batch";
      id: number;
      rows: unknown[] | PackedRows;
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
  if (bytes.indexOf(34) < 0) return true;
  const lastQuote = bytes.lastIndexOf(34);
  // After ordinary field text a quote can only close a field or be literal.
  // With no further quotes the following physical newline ends a record.
  const prev = bytes[lastQuote - 1];
  if (prev !== undefined && prev !== delimCode && prev !== 34 && prev !== 10 && prev !== 13) {
    return true;
  }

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

const utf8Decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function utf8HasBOM(bytes: Uint8Array): boolean {
  for (let i = bytes.indexOf(0xef); i !== -1; i = bytes.indexOf(0xef, i + 1)) {
    if (bytes[i + 1] === 0xbb && bytes[i + 2] === 0xbf) return true;
  }
  return false;
}

function chooseParseInput(data: string | Uint8Array): string | Uint8Array {
  if (typeof data === "string" || data.length < 64 * 1024) return data;
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  for (let offset = 0; offset + 4 <= data.length; offset += 4) {
    if ((view.getUint32(offset) & 0x80808080) === 0) continue;
    try {
      const text = utf8Decoder.decode(data);
      // The byte parser strips a BOM at the start of a field as well as at the start of the file.
      if (!text.includes("\uFEFF")) return text;
    } catch {
      // Keep byte-parser replacement behavior for invalid UTF-8.
    }
    break;
  }
  return data;
}

function dictionaryColumn(values: unknown[]): DictionaryColumn | undefined {
  // A repeated sample amortizes a dictionary over the rest of this slice.
  if (values.length < 512 || new Set(values.slice(0, 512)).size > 448) return;
  const seen = new Map<unknown, number>();
  const indices = new Uint16Array(values.length);
  const limit = Math.min(65536, values.length / 2);
  for (let i = 0; i < values.length; i++) {
    const value = values[i];
    // Map considers -0 and +0 equal, whereas a Number cast preserves the sign.
    if (Object.is(value, -0)) return;
    let index = seen.get(value);
    if (index === undefined) {
      index = seen.size;
      if (index >= limit) return;
      seen.set(value, index);
    }
    indices[i] = index;
  }
  return { dictionary: Array.from(seen.keys()), indices };
}

function packColumn(values: CSVColumnData, transfer: Transferable[]): ColumnPart {
  if (values instanceof Float64Array) {
    transfer.push(values.buffer as ArrayBuffer);
    return values;
  }
  if (values.length === 0) return values;
  const repeated = dictionaryColumn(values);
  if (repeated) {
    transfer.push(repeated.indices.buffer as ArrayBuffer);
    return repeated;
  }
  let lengths: Uint8Array | Uint32Array = new Uint8Array(values.length);
  let characters = 0;
  for (let i = 0; i < values.length; i++) {
    const value = values[i];
    if (typeof value !== "string") return values;
    characters += value.length;
    // Keep a single transport string comfortably below engine allocation limits.
    if (characters > 16 * 1024 * 1024) return values;
    if (value.length > 255 && lengths instanceof Uint8Array) {
      const wide = new Uint32Array(values.length);
      wide.set(lengths);
      lengths = wide;
    }
    lengths[i] = value.length;
  }
  transfer.push(lengths.buffer);
  return { text: values.join(""), lengths };
}

async function handleParse(
  id: number,
  payload: string | ArrayBuffer | Blob,
  options: CSVOptions,
  checkBoundary?: boolean,
  delimCode?: number,
  packColumns?: boolean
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

    const rows = CSV.parse(packColumns ? chooseParseInput(data) : data, options);
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }

    if (packColumns && options.layout === "columns") {
      const transfer: Transferable[] = [];
      const columns = rows as unknown as CSVColumnData[] | Record<string, CSVColumnData>;
      const result = Array.isArray(columns)
        ? columns.map(column => packColumn(column, transfer))
        : Object.fromEntries(Object.entries(columns).map(([key, column]) => [key, packColumn(column, transfer)]));
      workerScope.postMessage({ type: "parse-result", id, rows: result }, transfer);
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

/** Compact one rectangular batch. A non-string cell occupies one slot in other. */
function packRows(rows: unknown[]): PackedRows | undefined {
  const sample = rows[0];
  if (!Array.isArray(sample) || sample.length === 0 || sample.length * rows.length > 64000) return;
  const width = sample.length;
  const lengths = new Uint16Array(width * rows.length);
  let text = "";
  const other: unknown[] = [];
  let characters = 0;
  let index = 0;
  for (const row of rows) {
    if (!Array.isArray(row) || row.length !== width) return;
    for (let c = 0; c < width; c++) {
      const cell = row[c];
      if (typeof cell === "string") {
        if (cell.length >= 65535 || (characters += cell.length) > 1024 * 1024) return;
        lengths[index++] = cell.length;
        text += cell;
      } else {
        other.push(cell);
        lengths[index++] = 65535;
      }
    }
  }
  return { width, lengths, text, other };
}

async function handleStream(
  id: number,
  payload: string | ArrayBuffer | Blob,
  options: CSVOptions,
  batchSize: number,
  checkBoundary?: boolean,
  delimCode?: number,
  rowWidth?: number,
  compactRows?: boolean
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

    const source = delimCode === undefined ? data : chooseParseInput(data);
    // Use the whole-byte engine for its size-dependent BOM semantics when the
    // streaming scanner would decode differently.
    const byteFallback = source instanceof Uint8Array &&
      (source.length < WASM_CROSSOVER_BYTES || getWASMSIMDScanner() === null ||
        (delimCode === undefined && utf8HasBOM(source)));
    const postBatch = () => {
      const compact = compactRows && delimCode !== undefined ? packRows(batch) : undefined;
      workerScope.postMessage({ type: "stream-batch", id, rows: compact ?? batch, startIndex },
        compact ? [compact.lengths.buffer] : []);
    };
    const rows = byteFallback
      ? CSV.parse(source, { ...options, layout: "rows" })
      : CSV.stream(source, options);
    for (const row of rows) {
      if (cancelledIds.has(id)) {
        cancelledIds.delete(id);
        return;
      }

      if (batch.length === 0) {
        startIndex = rowIndex;
      }
      if (rowWidth !== undefined && Array.isArray(row) && row.length > rowWidth) row.length = rowWidth;
      batch.push(row);
      rowIndex++;

      if (batch.length >= size) {
        postBatch();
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
      postBatch();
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

function unpackEncodeColumn(column: EncodeColumnSlice): Float64Array | readonly unknown[] {
  if (column instanceof Float64Array || Array.isArray(column)) return column;
  const { text, lengths } = column as PackedStrings;
  const values = new Array<string>(lengths.length);
  let offset = 0;
  for (let i = 0; i < lengths.length; i++) {
    const end = offset + lengths[i]!;
    values[i] = text.slice(offset, end);
    offset = end;
  }
  return values;
}

const utf8Encoder = new TextEncoder();

function handleEncode(msg: Extract<ClientToWorkerMessage, EncodePayload>): void {
  const { id, options } = msg;
  try {
    if (cancelledIds.delete(id)) return;
    const resolved: ResolvedEncodeOptions = {
      header: options.header ?? false,
      cast: options.cast ?? true,
      lineDelimiter: (options.lineDelimiter ?? options.line) || "\r\n",
      cellDelimiter: (options.cellDelimiter ?? options.delimiter) || ",",
    };
    const session = msg.type === "encode"
      ? createEncodeSession(msg.data, resolved, DEFAULT_SERIALIZE, msg.keys)
      : createColumnarEncodeSession(
          msg.columns.map(unpackEncodeColumn), msg.keys, msg.rowCount, resolved, DEFAULT_SERIALIZE
        );
    const text = session.encodeRange(0, session.totalRows, !msg.omitHeader);
    const csv = msg.boundary
      ? msg.boundary.prefix + text + msg.boundary.suffix
      : msg.prefixNewline ? resolved.lineDelimiter + text : text;
    if (msg.blobResult) {
      // Composing Blob handles on the page avoids holding and copying all UTF-8 buffers there.
      workerScope.postMessage({ type: "encode-result", id, blob: new Blob([csv]) });
    } else {
      const buffer = utf8Encoder.encode(csv).buffer;
      workerScope.postMessage({ type: "encode-result", id, buffer }, [buffer]);
    }
  } catch (err) {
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
    void handleParse(msg.id, msg.payload, msg.options, msg.checkBoundary, msg.delimCode, msg.packColumns);
    return;
  }

  if (msg.type === "encode" || msg.type === "encode-columnar") {
    handleEncode(msg);
    return;
  }

  if (msg.type === "stream") {
    void handleStream(
      msg.id,
      msg.payload,
      msg.options,
      msg.batchSize,
      msg.checkBoundary,
      msg.delimCode,
      msg.rowWidth,
      msg.compactRows
    );
  }
};
