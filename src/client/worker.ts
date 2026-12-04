import { parse } from "../parse/index";
import { parse as streamParse } from "../stream";
import { CAST_LEAD, DEFAULT_DESERIALIZE, parseBooleanFromBytes, parseNumberFromString } from "../parse/cast";
import { detectCellDelimiterBytes, detectLineDelimiterBytes } from "../parse/detect";
import { parseBytesJS } from "../parse/bytes";
import { getWASMSIMDScanner, WASM_CHUNK_SIZE, WASM_CROSSOVER_BYTES, WASM_INPUT_OFFSET } from "../parse/wasm-simd";
import {
  createColumnarEncodeSession,
  createEncodeSession,
  DEFAULT_SERIALIZE,
} from "../stringify";
import type { CSVColumnData, CSVOptions, ResolvedEncodeOptions } from "../types";

const SPAN_FALSE = 0x3ffc;
const SPAN_TRUE = 0x3ffd;
const SPAN_NUM = 0x3ffe;
const SPAN_OTHER_LEN = 0x3fff;

/** Packed WASM chunk spans: `(localStart << 14) | len`, booleans (`SPAN_FALSE`/`SPAN_TRUE`), `SPAN_NUM` (`nums`), or `SPAN_OTHER_LEN` (`other`). */
export interface SpanBatch {
  width: number;
  text: string;
  spans: Uint32Array;
  nums?: Float64Array;
  other: unknown[];
  numMask: number;
  boolMask: number;
  otherMask: number;
}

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
      keys?: readonly string[];
      rowCount: number;
      tags?: string;
    }
  | {
      type: "encode-flat";
      numCols: readonly Float64Array[];
      cells: readonly unknown[];
      colMap?: readonly number[];
      stride?: number;
      tags?: string;
      keys?: readonly string[];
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
      type: "preload";
      id: number;
      payload: Blob;
    }
  | {
      type: "cancel-preload";
      id: number;
    }
  | {
      type: "stream-head";
      id: number;
      payload: Blob;
      nominalEnd: number;
      totalSize: number;
      options: CSVOptions;
      batchSize: number;
      compactRows?: boolean;
      checkBoundary?: boolean;
    }
  | {
      type: "stream";
      id: number;
      payload?: string | ArrayBuffer | Blob;
      preloadId?: number;
      nominalEnd?: number;
      trimHead?: boolean;
      options: CSVOptions;
      batchSize: number;
      rowWidth?: number;
      compactRows?: boolean;
      checkBoundary?: boolean;
      delimCode?: number;
    }
  | (EncodePayload & {
      id: number;
      configId?: number;
      options?: CSVOptions;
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
      offset?: number;
    }
  | {
      type: "stream-meta";
      id: number;
      canSplit: boolean;
      options?: CSVOptions;
      delimCode?: number;
      headers?: string[];
    }
  | {
      type: "stream-batch";
      id: number;
      rows: unknown[] | PackedRows | SpanBatch;
      startIndex: number;
      headOffset?: number;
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

// Yield periodically during long single-worker streams so incoming "cancel" messages can
// interrupt without incurring yield latency on short parallel worker slices.
const YIELD_EVERY_BATCHES = 16;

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
const utf8LossyDecoder = new TextDecoder("utf-8", { ignoreBOM: true });

/** Decode short UTF-8 cell slices in JS without crossing WebIDL, delegating >=4-byte or invalid bytes. */
function decodeUTF8CellFast(bytes: Uint8Array, start: number, end: number): string {
  let out = "";
  let i = start;
  while (i < end) {
    const b0 = bytes[i]!;
    if (b0 < 0x80) {
      out += String.fromCharCode(b0);
      i++;
    } else if (b0 >= 0xc2 && b0 <= 0xdf && i + 1 < end) {
      const b1 = bytes[i + 1]!;
      if ((b1 & 0xc0) !== 0x80) return utf8LossyDecoder.decode(bytes.subarray(start, end));
      out += String.fromCharCode(((b0 & 0x1f) << 6) | (b1 & 0x3f));
      i += 2;
    } else if (b0 >= 0xe0 && b0 <= 0xef && i + 2 < end) {
      const b1 = bytes[i + 1]!;
      const b2 = bytes[i + 2]!;
      if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80) {
        return utf8LossyDecoder.decode(bytes.subarray(start, end));
      }
      if ((b0 === 0xe0 && b1 < 0xa0) || (b0 === 0xed && b1 >= 0xa0)) {
        return utf8LossyDecoder.decode(bytes.subarray(start, end));
      }
      out += String.fromCharCode(((b0 & 0x0f) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f));
      i += 3;
    } else {
      return utf8LossyDecoder.decode(bytes.subarray(start, end));
    }
  }
  return out;
}
const asciiDecoder = new TextDecoder("ascii");
const latin1Decoder = new TextDecoder("latin1");
const preloadBuffers = new Map<number, Promise<Uint8Array>>();
const HEAD_SAMPLE_BYTES = 64 * 1024;
const BOUNDARY_PROBE_BYTES = 4096;

function hasContent(bytes: Uint8Array, start = 0, end = bytes.length): boolean {
  for (let i = start; i < end; i++) {
    if (bytes[i]! > 32) return true;
  }
  return false;
}

function isRangeASCII(nonAsciiMap: Uint8Array, localStart: number, localEnd: number): boolean {
  if (localStart >= localEnd) return true;
  const b0 = localStart >>> 6;
  const b1 = (localEnd - 1) >>> 6;
  if (b0 === b1) return nonAsciiMap[b0] === 0;
  for (let b = b0; b <= b1; b++) {
    if (nonAsciiMap[b] !== 0) return false;
  }
  return true;
}

function isBytesASCII(bytes: Uint8Array, start: number, end: number): boolean {
  for (let i = start; i < end; i++) {
    if (bytes[i]! >= 128) return false;
  }
  return true;
}

function isAllASCII(bytes: Uint8Array): boolean {
  const len = bytes.length;
  let i = 0;
  const unaligned = (4 - (bytes.byteOffset & 3)) & 3;
  const pre = Math.min(len, unaligned);
  for (; i < pre; i++) {
    if (bytes[i]! >= 128) return false;
  }
  const words = (len - i) >>> 2;
  if (words > 0) {
    const u32 = new Uint32Array(bytes.buffer, bytes.byteOffset + i, words);
    for (let w = 0; w < words; w++) {
      if ((u32[w]! & 0x80808080) !== 0) return false;
    }
    i += words << 2;
  }
  for (; i < len; i++) {
    if (bytes[i]! >= 128) return false;
  }
  return true;
}

function utf8HasBOM(bytes: Uint8Array): boolean {
  for (let i = bytes.indexOf(0xef); i !== -1; i = bytes.indexOf(0xef, i + 1)) {
    if (bytes[i + 1] === 0xbb && bytes[i + 2] === 0xbf) return true;
  }
  return false;
}

function chooseParseInput(data: string | Uint8Array): string | Uint8Array {
  if (typeof data === "string" || data.length < 64 * 1024 || isAllASCII(data)) return data;
  try {
    const text = utf8Decoder.decode(data);
    // The byte parser strips a BOM at the start of a field as well as at the start of the file.
    if (!text.includes("\uFEFF")) return text;
  } catch {
    // Keep byte-parser replacement behavior for invalid UTF-8.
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

    const rows = parse(packColumns ? chooseParseInput(data) : data, options);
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
  if (!Array.isArray(sample) || sample.length === 0 || sample.length * rows.length > 128_000) return;
  const width = sample.length;
  const totalCells = width * rows.length;
  const lengths = new Uint16Array(totalCells);
  const parts = new Array<string>(totalCells);
  let partCount = 0;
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
        parts[partCount++] = cell;
      } else {
        other.push(cell);
        lengths[index++] = 65535;
      }
    }
  }
  parts.length = partCount;
  return { width, lengths, text: parts.join(""), other };
}

function peelStreamHeader(bytes: Uint8Array, coreOptions: CSVOptions, totalSize: number) {
  const headEnd = Math.min(bytes.length, HEAD_SAMPLE_BYTES);
  const bomOffset =
    headEnd >= 3 && bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf ? 3 : 0;
  if (bomOffset >= headEnd) return null;

  const explicitLine = coreOptions.newline;
  const explicitCell = coreOptions.delimiter;
  const head = bytes.subarray(0, headEnd);
  const lineDelim = explicitLine || detectLineDelimiterBytes(head);
  if (lineDelim === "\r") return null;
  const cellDelim = explicitCell || detectCellDelimiterBytes(head, lineDelim);
  if (cellDelim.length !== 1 || cellDelim.charCodeAt(0) >= 128) return null;

  const first = head[bomOffset]!;
  if (first === 10 || first === 13) return null;

  const delimCode = cellDelim.charCodeAt(0);
  if (delimCode === 34) return null;

  let dataStart = bomOffset;
  let header = coreOptions.header ?? true;
  if (header === true) {
    let quoted = false;
    let atFieldStart = true;
    let headerEnd = -1;
    for (let i = bomOffset; i < headEnd; i++) {
      const b = head[i]!;
      if (quoted) {
        if (b === 34) {
          if (i + 1 < headEnd && head[i + 1] === 34) i++;
          else quoted = false;
        }
        continue;
      }
      if (atFieldStart && b === 34) {
        quoted = true;
        atFieldStart = false;
      } else if (b === delimCode) {
        atFieldStart = true;
      } else if (b === 10) {
        headerEnd = i + 1;
        break;
      } else if (b === 13) {
        headerEnd = i + 1 < headEnd && head[i + 1] === 10 ? i + 2 : i + 1;
        break;
      } else {
        atFieldStart = false;
      }
    }
    if (headerEnd < 0 || headerEnd >= totalSize || headerEnd >= bytes.length) return null;
    const parsedHeaders = (
      parseBytesJS(
        bytes.subarray(0, headerEnd),
        { header: false, cast: false, cellDelimiter: cellDelim, lineDelimiter: lineDelim },
        DEFAULT_DESERIALIZE
      ) as string[][]
    )[0];
    if (!parsedHeaders || parsedHeaders.length === 0) return null;
    dataStart = headerEnd;
    header = parsedHeaders;
  }

  if ((dataStart > 0 && bytes[dataStart] === 0xef) || !hasContent(bytes, dataStart, headEnd)) {
    return null;
  }

  return {
    dataStart,
    delimCode,
    headers: Array.isArray(header) ? Array.from(header) : undefined,
    workerOptions: { ...coreOptions, header, delimiter: cellDelim, newline: lineDelim },
  };
}

function findQuotedChunkEnd(
  bytes: Uint8Array,
  chunkStart: number,
  chunkLen: number,
  totalLen: number,
  tapeU32: Uint32Array,
  eventCount: number
): { endEv: number; completeEnd: number } {
  let endEv = -1;
  let completeEnd = -1;
  let state = 0;
  let cellStart = 0;
  let skipLocal = -1;
  for (let k = 0; k < eventCount; k++) {
    const ev = tapeU32[k]!;
    const lp = ev >>> 2;
    if (lp === skipLocal) {
      skipLocal = -1;
      continue;
    }
    const kind = ev & 3;
    if (state === 1) {
      if (kind === 3) {
        if (chunkStart + lp + 1 < totalLen && bytes[chunkStart + lp + 1] === 34) {
          skipLocal = lp + 1;
        } else {
          state = 2;
        }
      }
      continue;
    }
    if (kind === 3) {
      if (state === 0 && lp === cellStart) state = 1;
      continue;
    }
    if (kind === 0) {
      state = 0;
      cellStart = lp + 1;
      continue;
    }
    if (kind === 2 && lp + 1 === chunkLen && chunkStart + lp + 1 < totalLen && bytes[chunkStart + lp + 1] === 10) {
      break;
    }
    let nextStart = lp + 1;
    let useEv = k + 1;
    if (kind === 2 && chunkStart + lp + 1 < totalLen && bytes[chunkStart + lp + 1] === 10) {
      skipLocal = lp + 1;
      nextStart = lp + 2;
      if (k + 1 < eventCount) useEv = k + 2;
    }
    state = 0;
    cellStart = nextStart;
    endEv = useEv;
    completeEnd = chunkStart + nextStart;
  }
  return { endEv, completeEnd };
}

function findUnquotedChunkEnd(
  bytes: Uint8Array,
  chunkStart: number,
  chunkLen: number,
  totalLen: number,
  tapeU32: Uint32Array,
  eventCount: number
): { endEv: number; completeEnd: number } {
  for (let k = eventCount - 1; k >= 0; k--) {
    const ev = tapeU32[k]!;
    const kind = ev & 3;
    if (kind === 0 || kind === 3) continue;
    const lp = ev >>> 2;
    const absPos = chunkStart + lp;
    if (kind === 2 && lp + 1 === chunkLen && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
      continue;
    }
    if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
      const endEv = k + 1 < eventCount ? k + 2 : k + 1;
      return { endEv, completeEnd: absPos + 2 };
    }
    return { endEv: k + 1, completeEnd: absPos + 1 };
  }
  return { endEv: -1, completeEnd: -1 };
}

async function streamBytesWithWASM(
  id: number,
  bytes: Uint8Array,
  delimCode: number,
  castBool: boolean,
  rowWidth: number | undefined,
  startOffset: number,
  headOffset?: number
): Promise<{ done: boolean; fallbackOffset: number; rowIndex: number }> {
  const scanner = getWASMSIMDScanner();
  if (!scanner) return { done: false, fallbackOffset: startOffset, rowIndex: 0 };

  const totalLen = bytes.length;
  const { memoryU8, headerI32, tapeU32, nonAsciiMap } = scanner;
  let spansBuf = new Uint32Array(32768);
  let numsBuf = new Float64Array(8192);
  let expectedWidth = rowWidth ?? 0;
  let rowIndex = 0;
  let batchesSent = 0;

  for (let chunkStart = startOffset; chunkStart < totalLen; ) {
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return { done: true, fallbackOffset: -1, rowIndex };
    }

    const remaining = totalLen - chunkStart;
    const chunkLen = remaining > WASM_CHUNK_SIZE ? WASM_CHUNK_SIZE : remaining;
    const isLastChunk = chunkStart + chunkLen === totalLen;

    memoryU8.set(bytes.subarray(chunkStart, chunkStart + chunkLen), WASM_INPUT_OFFSET);
    const eventCount = scanner.scan(chunkLen, delimCode);
    const hasNonAscii = headerI32[0]! !== 0;
    const hasQuotes = headerI32[1]! !== 0;

    let endEv = eventCount;
    let completeEnd = totalLen;
    if (!isLastChunk) {
      const boundary = hasQuotes
        ? findQuotedChunkEnd(bytes, chunkStart, chunkLen, totalLen, tapeU32, eventCount)
        : findUnquotedChunkEnd(bytes, chunkStart, chunkLen, totalLen, tapeU32, eventCount);
      if (boundary.completeEnd <= chunkStart) {
        return { done: false, fallbackOffset: chunkStart, rowIndex };
      }
      endEv = boundary.endEv;
      completeEnd = boundary.completeEnd;
    }

    const needed = endEv + 2;
    if (spansBuf.length < needed) {
      spansBuf = new Uint32Array(Math.max(spansBuf.length * 2, needed));
    }

    const strLen = completeEnd - chunkStart;
    const chunkStr = (hasNonAscii ? latin1Decoder : asciiDecoder).decode(bytes.subarray(chunkStart, completeEnd));
    const other: unknown[] = [];
    let numMask = 0;
    let boolMask = 0;
    let otherMask = 0;
    let sp = 0;
    let numSp = 0;
    let col = 0;
    let batchRows = 0;
    let localCellStart = 0;
    let rowSpStart = 0;
    let rowNumStart = 0;
    let rowOtherStart = 0;
    let rowNumMask = 0;
    let rowBoolMask = 0;
    let rowOtherMask = 0;
    let rowStartAbs = chunkStart;
    let raggedAtAbs = -1;
    let skipPos = -1;

    let state = 0;
    let contentStart = 0;
    let contentEnd = 0;
    let tailStart = 0;
    let hasEscaped = false;

    const pushOther = (val: unknown) => {
      other.push(val);
      spansBuf[sp++] = SPAN_OTHER_LEN;
      otherMask |= 1 << (col < 31 ? col : 31);
    };

    const pushNum = (val: number) => {
      if (numSp >= numsBuf.length) {
        const next = new Float64Array(numsBuf.length * 2);
        next.set(numsBuf);
        numsBuf = next;
      }
      numsBuf[numSp++] = val;
      spansBuf[sp++] = SPAN_NUM;
      numMask |= 1 << (col < 31 ? col : 31);
    };

    const pushBool = (val: boolean) => {
      spansBuf[sp++] = val ? SPAN_TRUE : SPAN_FALSE;
      boolMask |= 1 << (col < 31 ? col : 31);
    };

    const pushUnquotedCell = (ls: number, le: number) => {
      const len = le - ls;
      if (len <= 0) {
        spansBuf[sp++] = 0;
        return;
      }
      const absS = chunkStart + ls;
      const absE = chunkStart + le;
      if (hasNonAscii && !isRangeASCII(nonAsciiMap, ls, le) && !isBytesASCII(bytes, absS, absE)) {
        pushOther(decodeUTF8CellFast(bytes, absS, absE));
        return;
      }
      if (castBool) {
        const first = bytes[absS]!;
        const ld = first < 128 ? CAST_LEAD[first]! : 0;
        if (ld === 1) {
          const num = parseNumberFromString(chunkStr, ls, le);
          if (num !== undefined) {
            pushNum(num);
            return;
          }
        } else if (ld === 2) {
          const b = parseBooleanFromBytes(bytes, absS, absE);
          if (b !== undefined) {
            pushBool(b);
            return;
          }
        }
      }
      if (len < SPAN_FALSE) {
        spansBuf[sp++] = (ls << 14) | len;
      } else {
        pushOther(chunkStr.slice(ls, le));
      }
    };

    const pushQuotedCell = (lp: number) => {
      const qLen = contentEnd - contentStart;
      if (contentStart === contentEnd && tailStart >= lp) {
        spansBuf[sp++] = 0;
        return;
      }
      const contentNonAscii =
        hasNonAscii &&
        !isRangeASCII(nonAsciiMap, contentStart, contentEnd) &&
        !isBytesASCII(bytes, chunkStart + contentStart, chunkStart + contentEnd);
      const tailNonAscii =
        tailStart < lp &&
        hasNonAscii &&
        !isRangeASCII(nonAsciiMap, tailStart, lp) &&
        !isBytesASCII(bytes, chunkStart + tailStart, chunkStart + lp);
      if (!hasEscaped && tailStart >= lp && qLen < SPAN_FALSE && !contentNonAscii) {
        spansBuf[sp++] = (contentStart << 14) | qLen;
        return;
      }
      let str =
        qLen === 0
          ? ""
          : contentNonAscii
            ? decodeUTF8CellFast(bytes, chunkStart + contentStart, chunkStart + contentEnd)
            : chunkStr.slice(contentStart, contentEnd);
      if (hasEscaped) str = str.replace(/""/g, '"');
      if (tailStart < lp) {
        str += tailNonAscii
          ? decodeUTF8CellFast(bytes, chunkStart + tailStart, chunkStart + lp)
          : chunkStr.slice(tailStart, lp);
      }
      pushOther(str);
    };

    const finishRow = (nextAbs: number): boolean => {
      if (expectedWidth === 0) {
        if (col === 0 || col > 32) {
          other.length = rowOtherStart;
          numSp = rowNumStart;
          numMask = rowNumMask;
          boolMask = rowBoolMask;
          otherMask = rowOtherMask;
          sp = rowSpStart;
          raggedAtAbs = rowStartAbs;
          return false;
        }
        expectedWidth = col;
      } else if (col !== expectedWidth) {
        other.length = rowOtherStart;
        numSp = rowNumStart;
        numMask = rowNumMask;
        boolMask = rowBoolMask;
        otherMask = rowOtherMask;
        sp = rowSpStart;
        raggedAtAbs = rowStartAbs;
        return false;
      }
      batchRows++;
      col = 0;
      rowSpStart = sp;
      rowNumStart = numSp;
      rowOtherStart = other.length;
      rowNumMask = numMask;
      rowBoolMask = boolMask;
      rowOtherMask = otherMask;
      rowStartAbs = nextAbs;
      return true;
    };

    if (!hasQuotes) {
      for (let k = 0; k < endEv; k++) {
        const ev = tapeU32[k]!;
        const lp = ev >>> 2;
        const absPos = chunkStart + lp;
        if (absPos === skipPos) {
          skipPos = -1;
          continue;
        }
        const kind = ev & 3;
        if (kind === 0) {
          pushUnquotedCell(localCellStart, lp);
          col++;
          localCellStart = lp + 1;
          continue;
        }
        let nextLocal = lp + 1;
        if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
          skipPos = absPos + 1;
          nextLocal = lp + 2;
        }
        if (col === 0 && lp === localCellStart) {
          localCellStart = nextLocal;
          rowStartAbs = chunkStart + nextLocal;
          continue;
        }
        pushUnquotedCell(localCellStart, lp);
        col++;
        localCellStart = nextLocal;
        if (!finishRow(chunkStart + nextLocal)) break;
      }
    } else {
      for (let k = 0; k < endEv; k++) {
        const ev = tapeU32[k]!;
        const lp = ev >>> 2;
        const absPos = chunkStart + lp;
        if (absPos === skipPos) {
          skipPos = -1;
          continue;
        }
        const kind = ev & 3;
        if (state === 0) {
          if (kind === 3) {
            if (lp === localCellStart) {
              state = 1;
              contentStart = lp + 1;
              hasEscaped = false;
            }
            continue;
          }
          let nextLocal = lp + 1;
          if (kind !== 0) {
            if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
              skipPos = absPos + 1;
              nextLocal = lp + 2;
            }
            if (col === 0 && lp === localCellStart) {
              localCellStart = nextLocal;
              rowStartAbs = chunkStart + nextLocal;
              continue;
            }
          }
          pushUnquotedCell(localCellStart, lp);
          col++;
          localCellStart = nextLocal;
          if (kind !== 0 && !finishRow(chunkStart + nextLocal)) break;
        } else if (state === 1) {
          if (kind === 3) {
            if (absPos + 1 < totalLen && bytes[absPos + 1] === 34) {
              hasEscaped = true;
              skipPos = absPos + 1;
            } else {
              contentEnd = lp;
              tailStart = lp + 1;
              state = 2;
            }
          }
        } else {
          if (kind === 3) continue;
          let nextLocal = lp + 1;
          if (kind !== 0 && kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
            skipPos = absPos + 1;
            nextLocal = lp + 2;
          }
          pushQuotedCell(lp);
          col++;
          state = 0;
          localCellStart = nextLocal;
          if (kind !== 0 && !finishRow(chunkStart + nextLocal)) break;
        }
      }
    }

    if (raggedAtAbs < 0 && isLastChunk) {
      if (state === 1) {
        contentEnd = strLen;
        tailStart = strLen;
        pushQuotedCell(strLen);
        col++;
        finishRow(totalLen);
      } else if (state === 2) {
        pushQuotedCell(strLen);
        col++;
        finishRow(totalLen);
      } else if (localCellStart < strLen || col > 0) {
        pushUnquotedCell(localCellStart, strLen);
        col++;
        finishRow(totalLen);
      }
    }

    if (batchRows > 0) {
      const spans = spansBuf.slice(0, sp);
      const transfer: Transferable[] = [spans.buffer];
      let nums: Float64Array | undefined;
      if (numSp > 0) {
        nums = numsBuf.slice(0, numSp);
        transfer.push(nums.buffer);
      }
      workerScope.postMessage(
        {
          type: "stream-batch",
          id,
          rows: { width: expectedWidth, text: chunkStr, spans, nums, other, numMask, boolMask, otherMask },
          startIndex: rowIndex,
          headOffset: batchesSent === 0 ? headOffset : undefined,
        },
        transfer
      );
      rowIndex += batchRows;
      batchesSent++;
      if (batchesSent % YIELD_EVERY_BATCHES === 0) {
        await yieldTurn();
        if (cancelledIds.has(id)) {
          cancelledIds.delete(id);
          return { done: true, fallbackOffset: -1, rowIndex };
        }
      }
    }

    if (raggedAtAbs >= 0) {
      return { done: false, fallbackOffset: raggedAtAbs, rowIndex };
    }
    chunkStart = completeEnd;
  }

  return { done: true, fallbackOffset: -1, rowIndex };
}

async function emitStandardStream(
  id: number,
  bytesOrStr: string | Uint8Array,
  options: CSVOptions,
  batchSize: number,
  delimCode: number | undefined,
  rowWidth: number | undefined,
  compactRows: boolean | undefined,
  startRowIndex: number,
  headOffset?: number
): Promise<void> {
  const size = batchSize > 0 ? batchSize : 2000;
  let batch: unknown[] = [];
  let startIndex = startRowIndex;
  let rowIndex = startRowIndex;
  let batchesSent = 0;

  const source = delimCode === undefined ? bytesOrStr : chooseParseInput(bytesOrStr);
  const byteFallback =
    source instanceof Uint8Array &&
    (source.length < WASM_CROSSOVER_BYTES ||
      getWASMSIMDScanner() === null ||
      (delimCode === undefined && utf8HasBOM(source)));
  const postBatch = () => {
    const compact = compactRows && delimCode !== undefined ? packRows(batch) : undefined;
    workerScope.postMessage(
      {
        type: "stream-batch",
        id,
        rows: compact ?? batch,
        startIndex,
        headOffset: batchesSent === 0 ? headOffset : undefined,
      },
      compact ? [compact.lengths.buffer] : []
    );
  };
  const rows = byteFallback
    ? parse(source, { ...options, layout: "rows" })
    : streamParse(source, options);
  for (const row of rows) {
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }
    if (batch.length === 0) startIndex = rowIndex;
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
  if (batch.length > 0) postBatch();
  workerScope.postMessage({ type: "stream-end", id });
}

async function handleStreamSlice(
  id: number,
  data: string | Uint8Array,
  options: CSVOptions,
  batchSize: number,
  delimCode: number | undefined,
  rowWidth: number | undefined,
  compactRows: boolean | undefined,
  headOffset?: number
): Promise<void> {
  let rowIndex = 0;
  let streamInput: string | Uint8Array = data;

  if (
    compactRows &&
    delimCode !== undefined &&
    data instanceof Uint8Array &&
    data.length >= WASM_CROSSOVER_BYTES &&
    options.columns === undefined &&
    !Array.isArray(options.cast) &&
    options.header !== true &&
    options.skip === undefined &&
    options.limit === undefined &&
    (rowWidth === undefined || rowWidth <= 32) &&
    getWASMSIMDScanner() !== null
  ) {
    const res = await streamBytesWithWASM(
      id,
      data,
      delimCode,
      options.cast !== false,
      rowWidth,
      0,
      headOffset
    );
    if (res.done) {
      if (res.fallbackOffset === -1) {
        workerScope.postMessage({ type: "stream-end", id });
      }
      return;
    }
    rowIndex = res.rowIndex;
    streamInput = data.subarray(res.fallbackOffset);
  }

  await emitStandardStream(
    id,
    streamInput,
    options,
    batchSize,
    delimCode,
    rowWidth,
    compactRows,
    rowIndex,
    rowIndex === 0 ? headOffset : undefined
  );
}

async function handleStreamHead(
  msg: Extract<ClientToWorkerMessage, { type: "stream-head" }>
): Promise<void> {
  const { id, payload, nominalEnd, totalSize, options, batchSize, compactRows, checkBoundary } = msg;
  try {
    const bytes = new Uint8Array(await payload.arrayBuffer());
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }

    const head = peelStreamHeader(bytes, options, totalSize);
    if (!head || head.dataStart >= nominalEnd) {
      workerScope.postMessage({ type: "stream-meta", id, canSplit: false });
      return;
    }

    let sliceEnd = bytes.length;
    if (checkBoundary) {
      const nl = bytes.indexOf(10, nominalEnd);
      if (nl < 0 || nl + 1 >= bytes.length || bytes[nl + 1] === 0xef || !hasContent(bytes, nl + 1)) {
        workerScope.postMessage({ type: "stream-meta", id, canSplit: false });
        return;
      }
      sliceEnd = nl + 1;
      if (!checkSliceBoundarySafe(bytes.subarray(head.dataStart, sliceEnd), head.delimCode)) {
        workerScope.postMessage({ type: "stream-meta", id, canSplit: false });
        return;
      }
    }

    workerScope.postMessage({
      type: "stream-meta",
      id,
      canSplit: true,
      options: head.workerOptions,
      delimCode: head.delimCode,
      headers: head.headers,
    });

    const projectCols = head.workerOptions.columns === undefined;
    const transportOpts = head.headers && projectCols
      ? { ...head.workerOptions, header: false }
      : head.workerOptions;
    const rowWidth = projectCols ? head.headers?.length : undefined;
    await handleStreamSlice(
      id,
      bytes.subarray(head.dataStart, sliceEnd),
      transportOpts,
      batchSize,
      head.delimCode,
      rowWidth,
      compactRows
    );
  } catch (err) {
    cancelledIds.delete(id);
    postError(id, err);
  }
}

async function handleStream(
  id: number,
  payload: string | ArrayBuffer | Blob | undefined,
  preloadId: number | undefined,
  nominalEnd: number | undefined,
  trimHead: boolean | undefined,
  options: CSVOptions,
  batchSize: number,
  checkBoundary?: boolean,
  delimCode?: number,
  rowWidth?: number,
  compactRows?: boolean
): Promise<void> {
  try {
    let data: string | Uint8Array;
    if (preloadId !== undefined) {
      const pending = preloadBuffers.get(preloadId);
      preloadBuffers.delete(preloadId);
      data = pending ? await pending : await resolvePayload(payload!);
    } else {
      data = await resolvePayload(payload!);
    }
    if (cancelledIds.has(id)) {
      cancelledIds.delete(id);
      return;
    }

    let trimSliceStart = 0;
    if (data instanceof Uint8Array && delimCode !== undefined) {
      let sliceStart = 0;
      let sliceEnd = data.length;
      if (trimHead) {
        const nl = data.indexOf(10);
        if (
          nl < 0 ||
          nl + 1 >= data.length ||
          data[nl + 1] === 0xef ||
          !hasContent(data, nl + 1, Math.min(data.length, nl + 1 + BOUNDARY_PROBE_BYTES))
        ) {
          workerScope.postMessage({ type: "slice-unsafe", id, offset: 0 });
          return;
        }
        sliceStart = nl + 1;
        trimSliceStart = sliceStart;
      }
      if (checkBoundary) {
        if (nominalEnd !== undefined) {
          const tailNl = data.indexOf(10, nominalEnd);
          if (
            tailNl < 0 ||
            tailNl + 1 >= data.length ||
            data[tailNl + 1] === 0xef ||
            !hasContent(data, tailNl + 1)
          ) {
            workerScope.postMessage({ type: "slice-unsafe", id, offset: sliceStart });
            return;
          }
          sliceEnd = tailNl + 1;
        }
        if (!checkSliceBoundarySafe(data.subarray(sliceStart, sliceEnd), delimCode)) {
          workerScope.postMessage({ type: "slice-unsafe", id, offset: sliceStart });
          return;
        }
      }
      if (sliceStart > 0 || sliceEnd < data.length) {
        data = data.subarray(sliceStart, sliceEnd);
      }
    }

    await handleStreamSlice(id, data, options, batchSize, delimCode, rowWidth, compactRows, trimHead ? trimSliceStart : undefined);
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

function escapeQuotesWorker(str: string): string {
  const first = str.indexOf('"');
  if (first === -1) return str;
  const second = str.indexOf('"', first + 1);
  if (second === -1) return str.slice(0, first + 1) + str.slice(first);
  if (str.indexOf('"', second + 1) === -1) {
    return str.slice(0, first + 1) + str.slice(first, second + 1) + str.slice(second);
  }
  return str.replace(/"/g, '""');
}

function escapeTemplateWorker(s: string): string {
  return s
    .replace(/\\/g, "\\\\")
    .replace(/`/g, "\\`")
    .replace(/\$/g, "\\$")
    .replace(/\r/g, "\\r")
    .replace(/\n/g, "\\n")
    .replace(/\u2028/g, "\\u2028")
    .replace(/\u2029/g, "\\u2029");
}

function encodeHeaderWorker(headers: readonly string[], delim: string): string {
  if (headers.length === 0) return "";
  const boundary = '"' + delim + '"';
  let line = '"' + escapeQuotesWorker(String(headers[0]!));
  for (let i = 1; i < headers.length; i++) {
    line += boundary + escapeQuotesWorker(String(headers[i]!));
  }
  return line + '"';
}

type FlatEncodeBatchFn = (
  numCols: readonly Float64Array[],
  cells: readonly unknown[],
  rowCount: number,
  hdr: string,
  hasHdr: boolean,
  esc: (s: string) => string
) => string;

type ColEncodeBatchFn = (
  cols: readonly (Float64Array | readonly unknown[])[],
  rowCount: number,
  hdr: string,
  hasHdr: boolean,
  esc: (s: string) => string
) => string;

interface WorkerEncodeConfig {
  resolved: ResolvedEncodeOptions;
  keys?: readonly string[];
  colMap?: readonly number[];
  stride?: number;
  tags?: string;
  hdr: string;
  hasHdr: boolean;
  flatFn?: FlatEncodeBatchFn | null;
  colFn?: ColEncodeBatchFn | null;
}

const flatEncodeCache = new Map<string, FlatEncodeBatchFn>();
const colEncodeCache = new Map<string, ColEncodeBatchFn>();
const encodeConfigs = new Map<number, WorkerEncodeConfig>();
let workerJitDisabled = false;

function buildBatchRowParts(
  tags: string,
  delim: string,
  count: number,
  getExpr: (i: number) => string
): { vars: string[]; guards: string[]; fast: string; slow: string } {
  const dLit = escapeTemplateWorker(delim);
  const vars = new Array<string>(count);
  const guards: string[] = [];
  const fast = new Array<string>(count);
  const slow = new Array<string>(count);
  for (let i = 0; i < count; i++) {
    const v = `v${i}`;
    vars[i] = `${v}=${getExpr(i)}`;
    const tag = tags[i];
    const gen = `(${v}==null?'':typeof ${v}==='string'?('"'+esc(${v})+'"'):(typeof ${v}==='number'||typeof ${v}==='boolean')?${v}:'"'+esc(String(${v}))+'"')`;
    if (tag === "f") {
      fast[i] = `\${${v}}`;
    } else if (tag === "n") {
      guards.push(`typeof ${v}==='number'`);
      fast[i] = `\${${v}}`;
    } else if (tag === "s") {
      guards.push(`typeof ${v}==='string'&&${v}.indexOf('"')===-1`);
      fast[i] = `"\${${v}}"`;
    } else if (tag === "q") {
      guards.push(`typeof ${v}==='string'`);
      fast[i] = `"\${esc(${v})}"`;
    } else if (tag === "b") {
      guards.push(`typeof ${v}==='boolean'`);
      fast[i] = `\${${v}}`;
    } else {
      fast[i] = `\${${gen}}`;
    }
    slow[i] = `\${${gen}}`;
  }
  return { vars, guards, fast: fast.join(dLit), slow: slow.join(dLit) };
}

function getFlatEncodeBatchFn(
  stride: number,
  colMap: readonly number[],
  tags: string,
  delim: string,
  nl: string
): FlatEncodeBatchFn | null {
  if (workerJitDisabled || colMap.length > 64) return null;
  const key = `${stride}|${colMap.join(",")}|${tags}|${delim.length}:${delim}${nl}`;
  const cached = flatEncodeCache.get(key);
  if (cached !== undefined) return cached;
  try {
    const { vars, guards, fast, slow } = buildBatchRowParts(tags, delim, colMap.length, (i) => {
      const cm = colMap[i]!;
      return cm >= 0 ? `numCols[${cm}][r]` : `cells[si+${-1 - cm}]`;
    });
    const rowExpr = guards.length
      ? `(${guards.join("&&")})?\`${fast}\`:\`${slow}\``
      : `\`${slow}\``;
    const body =
      `var r=0,si=0,out=hdr,nlStr=${JSON.stringify(nl)},buf=new Array(512);` +
      `while(r<rowCount){` +
      `var n=rowCount-r;if(n>512)n=512;` +
      `var prefix=r===0&&!hasHdr?"":nlStr;` +
      `for(var i=0;i<n;i++,r++,si+=${stride}){var ${vars.join(",")};buf[i]=${rowExpr};}` +
      `buf.length=n;out+=prefix+buf.join(nlStr);` +
      `}return out;`;
    const fn = new Function("numCols", "cells", "rowCount", "hdr", "hasHdr", "esc", body) as FlatEncodeBatchFn;
    if (flatEncodeCache.size >= 64) flatEncodeCache.delete(flatEncodeCache.keys().next().value!);
    flatEncodeCache.set(key, fn);
    return fn;
  } catch {
    workerJitDisabled = true;
    return null;
  }
}

function getColEncodeBatchFn(
  colsCount: number,
  tags: string,
  delim: string,
  nl: string
): ColEncodeBatchFn | null {
  if (workerJitDisabled || colsCount > 64) return null;
  const key = `${colsCount}|${tags}|${delim.length}:${delim}${nl}`;
  const cached = colEncodeCache.get(key);
  if (cached !== undefined) return cached;
  try {
    const decls: string[] = [];
    for (let i = 0; i < colsCount; i++) decls.push(`c${i}=cols[${i}]`);
    const { vars, guards, fast, slow } = buildBatchRowParts(tags, delim, colsCount, (i) => `c${i}[r]`);
    const rowExpr = guards.length
      ? `(${guards.join("&&")})?\`${fast}\`:\`${slow}\``
      : `\`${slow}\``;
    const body =
      `var ${decls.join(",")};` +
      `var r=0,out=hdr,nlStr=${JSON.stringify(nl)},buf=new Array(512);` +
      `while(r<rowCount){` +
      `var n=rowCount-r;if(n>512)n=512;` +
      `var prefix=r===0&&!hasHdr?"":nlStr;` +
      `for(var i=0;i<n;i++,r++){var ${vars.join(",")};buf[i]=${rowExpr};}` +
      `buf.length=n;out+=prefix+buf.join(nlStr);` +
      `}return out;`;
    const fn = new Function("cols", "rowCount", "hdr", "hasHdr", "esc", body) as ColEncodeBatchFn;
    if (colEncodeCache.size >= 64) colEncodeCache.delete(colEncodeCache.keys().next().value!);
    colEncodeCache.set(key, fn);
    return fn;
  } catch {
    workerJitDisabled = true;
    return null;
  }
}

function handleEncode(msg: Extract<ClientToWorkerMessage, EncodePayload>): void {
  const { id } = msg;
  try {
    if (cancelledIds.delete(id)) return;
    let cfg = msg.configId !== undefined ? encodeConfigs.get(msg.configId) : undefined;
    if (!cfg || msg.options !== undefined) {
      const options = msg.options!;
      const resolved: ResolvedEncodeOptions = {
        header: options.header ?? false,
        cast: options.cast ?? true,
        lineDelimiter: options.newline || "\r\n",
        cellDelimiter: options.delimiter || ",",
      };
      const keys = msg.keys;
      const colMap = msg.type === "encode-flat" ? msg.colMap : undefined;
      const stride = msg.type === "encode-flat" ? msg.stride : undefined;
      const tags = msg.type === "encode-flat" || msg.type === "encode-columnar" ? msg.tags : undefined;
      let hasHdr = false;
      let hdr = "";
      if (resolved.header) {
        const fields = Array.isArray(resolved.header) ? resolved.header : (keys ?? []);
        if (fields.length > 0 || Array.isArray(resolved.header)) {
          hdr = encodeHeaderWorker(fields, resolved.cellDelimiter);
          hasHdr = true;
        }
      }
      const flatFn =
        msg.type === "encode-flat" &&
        !Array.isArray(resolved.cast) &&
        colMap !== undefined &&
        stride !== undefined &&
        tags !== undefined
          ? getFlatEncodeBatchFn(stride, colMap, tags, resolved.cellDelimiter, resolved.lineDelimiter)
          : undefined;
      const colFn =
        msg.type === "encode-columnar" && tags !== undefined && !Array.isArray(resolved.cast)
          ? getColEncodeBatchFn(msg.columns.length, tags, resolved.cellDelimiter, resolved.lineDelimiter)
          : undefined;
      cfg = { resolved, keys, colMap, stride, tags, hdr, hasHdr, flatFn, colFn };
      if (msg.configId !== undefined) {
        if (encodeConfigs.size >= 32) encodeConfigs.delete(encodeConfigs.keys().next().value!);
        encodeConfigs.set(msg.configId, cfg);
      }
    }

    const { resolved } = cfg;
    const keys = msg.keys ?? cfg.keys;
    let text: string | null = null;
    if (msg.type === "encode-flat" && !Array.isArray(resolved.cast)) {
      const colMap = msg.colMap ?? cfg.colMap!;
      const stride = msg.stride ?? cfg.stride!;
      const tags = msg.tags ?? cfg.tags!;
      const fn =
        cfg.flatFn !== undefined
          ? cfg.flatFn
          : getFlatEncodeBatchFn(stride, colMap, tags, resolved.cellDelimiter, resolved.lineDelimiter);
      if (fn !== null) {
        text = fn(
          msg.numCols,
          msg.cells,
          msg.rowCount,
          msg.omitHeader ? "" : cfg.hdr,
          msg.omitHeader ? false : cfg.hasHdr,
          escapeQuotesWorker
        );
      } else {
        // Fallback when JIT is disabled by CSP: reconstruct columns for core encoder.
        const cols = colMap.map((cm) => {
          if (cm >= 0) return msg.numCols[cm]!;
          const off = -1 - cm;
          const arr = new Array<unknown>(msg.rowCount);
          for (let r = 0, si = off; r < msg.rowCount; r++, si += stride) arr[r] = msg.cells[si];
          return arr;
        });
        text = createColumnarEncodeSession(cols, keys ?? [], msg.rowCount, resolved, DEFAULT_SERIALIZE)
          .encodeRange(0, msg.rowCount, !msg.omitHeader);
      }
    } else if (
      msg.type === "encode-columnar" &&
      (msg.tags ?? cfg.tags) !== undefined &&
      !Array.isArray(resolved.cast) &&
      msg.rowCount > 0 &&
      msg.columns.length > 0 &&
      msg.columns.every((c) =>
        c instanceof Float64Array
          ? c.length >= msg.rowCount
          : Array.isArray(c)
            ? c.length >= msg.rowCount
            : (c as PackedStrings).lengths.length >= msg.rowCount
      )
    ) {
      const fn =
        cfg.colFn !== undefined
          ? cfg.colFn
          : getColEncodeBatchFn(
              msg.columns.length,
              (msg.tags ?? cfg.tags)!,
              resolved.cellDelimiter,
              resolved.lineDelimiter
            );
      if (fn !== null) {
        const cols = msg.columns.map(unpackEncodeColumn);
        text = fn(
          cols,
          msg.rowCount,
          msg.omitHeader ? "" : cfg.hdr,
          msg.omitHeader ? false : cfg.hasHdr,
          escapeQuotesWorker
        );
      }
    }

    if (text === null) {
      const session = msg.type === "encode"
        ? createEncodeSession(msg.data, resolved, DEFAULT_SERIALIZE, keys)
        : msg.type === "encode-columnar"
          ? createColumnarEncodeSession(
              msg.columns.map(unpackEncodeColumn), keys ?? [], msg.rowCount, resolved, DEFAULT_SERIALIZE
            )
          : null!;
      text = session.encodeRange(0, session.totalRows, !msg.omitHeader);
    }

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

  if (msg.type === "preload") {
    preloadBuffers.set(msg.id, msg.payload.arrayBuffer().then((ab) => new Uint8Array(ab)));
    return;
  }

  if (msg.type === "cancel-preload") {
    preloadBuffers.delete(msg.id);
    return;
  }

  if (msg.type === "parse") {
    void handleParse(msg.id, msg.payload, msg.options, msg.checkBoundary, msg.delimCode, msg.packColumns);
    return;
  }

  if (msg.type === "encode" || msg.type === "encode-columnar" || msg.type === "encode-flat") {
    handleEncode(msg);
    return;
  }

  if (msg.type === "stream-head") {
    void handleStreamHead(msg);
    return;
  }

  if (msg.type === "stream") {
    void handleStream(
      msg.id,
      msg.payload,
      msg.preloadId,
      msg.nominalEnd,
      msg.trimHead,
      msg.options,
      msg.batchSize,
      msg.checkBoundary,
      msg.delimCode,
      msg.rowWidth,
      msg.compactRows
    );
  }
};
