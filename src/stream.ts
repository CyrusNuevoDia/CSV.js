import { encodeUTF8String } from "./bytes";
import { DEFAULT_DESERIALIZE } from "./parse/cast";
import { streamCSV } from "./parse/stream";
import {
  createColumnarEncodeSession,
  createEncodeSession,
  DEFAULT_SERIALIZE,
  extractColumnarLayout,
  isColumnarInput,
  resolveEncodeOptions,
} from "./stringify";
import type {
  CSVAsyncStreamEncodeInput,
  CSVAsyncStreamInput,
  CSVEncodeRow,
  CSVOptions,
  CSVStreamEncodeInput,
  CSVStreamInput,
  CSVSyncStreamEncodeInput,
  CSVSyncStreamInput,
} from "./types";

const STREAM_ENCODE_CHUNK_ROWS = 2000;

export function parse<T = any[]>(
  source: CSVSyncStreamInput,
  options: CSVOptions & { header: false }
): IterableIterator<T>;
export function parse<T = Record<string, any>>(
  source: CSVSyncStreamInput,
  options?: CSVOptions
): IterableIterator<T>;
export function parse<T = Record<string, any>>(
  source: CSVSyncStreamInput,
  callback: (record: T, index: number) => void
): void;
export function parse<T = any[]>(
  source: CSVSyncStreamInput,
  options: CSVOptions & { header: false },
  callback: (record: T, index: number) => void
): void;
export function parse<T = Record<string, any>>(
  source: CSVSyncStreamInput,
  options: CSVOptions,
  callback: (record: T, index: number) => void
): void;
export function parse<T = any[]>(
  source: CSVAsyncStreamInput,
  options: CSVOptions & { header: false }
): AsyncIterableIterator<T>;
export function parse<T = Record<string, any>>(
  source: CSVAsyncStreamInput,
  options?: CSVOptions
): AsyncIterableIterator<T>;
export function parse<T = Record<string, any>>(
  source: CSVAsyncStreamInput,
  callback: (record: T, index: number) => void
): Promise<void>;
export function parse<T = any[]>(
  source: CSVAsyncStreamInput,
  options: CSVOptions & { header: false },
  callback: (record: T, index: number) => void
): Promise<void>;
export function parse<T = Record<string, any>>(
  source: CSVAsyncStreamInput,
  options: CSVOptions,
  callback: (record: T, index: number) => void
): Promise<void>;
export function parse<T = any>(
  source: CSVStreamInput,
  optionsOrCallback?: CSVOptions | ((record: T, index: number) => void),
  callback?: (record: T, index: number) => void
): IterableIterator<T> | AsyncIterableIterator<T> | void | Promise<void> {
  const opts = typeof optionsOrCallback === "function" ? {} : (optionsOrCallback ?? {});
  const cb = typeof optionsOrCallback === "function" ? optionsOrCallback : callback;
  return streamCSV(
    source,
    opts,
    DEFAULT_DESERIALIZE,
    cb as ((row: unknown, index: number) => void) | undefined
  ) as IterableIterator<T> | AsyncIterableIterator<T> | void | Promise<void>;
}

function isAsyncIterable(value: unknown): value is AsyncIterable<CSVEncodeRow> {
  return (
    value !== null &&
    typeof value === "object" &&
    Symbol.asyncIterator in value &&
    typeof (value as AsyncIterable<unknown>)[Symbol.asyncIterator] === "function"
  );
}

function isSyncIterable(value: unknown): value is Iterable<CSVEncodeRow> {
  return (
    value !== null &&
    typeof value === "object" &&
    Symbol.iterator in value &&
    typeof (value as Iterable<unknown>)[Symbol.iterator] === "function"
  );
}

function* stringifySyncGenerator(
  data: CSVSyncStreamEncodeInput,
  options?: CSVOptions
): IterableIterator<string> {
  if (isColumnarInput(data)) {
    const resolved = resolveEncodeOptions(data, options);
    const layout = extractColumnarLayout(data, resolved.header);
    const session = createColumnarEncodeSession(
      layout.columns,
      layout.keys,
      layout.rowCount,
      resolved,
      DEFAULT_SERIALIZE
    );
    const total = session.totalRows;
    if (total === 0) {
      const headerChunk = session.encodeRange(0, 0, true);
      if (headerChunk.length > 0) yield headerChunk;
      return;
    }
    const nl = session.lineDelimiter;
    for (let start = 0; start < total; start += STREAM_ENCODE_CHUNK_ROWS) {
      const end = Math.min(start + STREAM_ENCODE_CHUNK_ROWS, total);
      const chunk = session.encodeRange(start, end, start === 0);
      if (chunk.length > 0) {
        yield end < total ? chunk + nl : chunk;
      }
    }
    return;
  }

  if (Array.isArray(data)) {
    const resolved = resolveEncodeOptions(data, options);
    const session = createEncodeSession(data, resolved, DEFAULT_SERIALIZE);
    const total = session.totalRows;
    if (total === 0) {
      const headerChunk = session.encodeRange(0, 0, true);
      if (headerChunk.length > 0) yield headerChunk;
      return;
    }
    const nl = session.lineDelimiter;
    for (let start = 0; start < total; start += STREAM_ENCODE_CHUNK_ROWS) {
      const end = Math.min(start + STREAM_ENCODE_CHUNK_ROWS, total);
      const chunk = session.encodeRange(start, end, start === 0);
      if (chunk.length > 0) {
        yield end < total ? chunk + nl : chunk;
      }
    }
    return;
  }

  if (!isSyncIterable(data)) {
    throw new Error("Incompatible format!");
  }

  const batch: CSVEncodeRow[] = [];
  let includeHeader = true;
  let resolvedHeader: boolean | readonly string[] | undefined = options?.header;
  let nl = options?.newline || "\r\n";

  for (const row of data) {
    batch.push(row);
    if (batch.length >= STREAM_ENCODE_CHUNK_ROWS) {
      if (resolvedHeader === undefined) {
        resolvedHeader = row !== null && typeof row === "object" && !Array.isArray(row);
      }
      const resolved = resolveEncodeOptions(batch, { ...options, header: resolvedHeader });
      nl = resolved.lineDelimiter;
      const session = createEncodeSession(batch, resolved, DEFAULT_SERIALIZE);
      const chunk = session.encodeRange(0, batch.length, includeHeader);
      if (chunk.length > 0) {
        yield includeHeader ? chunk : nl + chunk;
        includeHeader = false;
      }
      batch.length = 0;
    }
  }

  if (batch.length > 0) {
    if (resolvedHeader === undefined) {
      const first = batch[0]!;
      resolvedHeader = first !== null && typeof first === "object" && !Array.isArray(first);
    }
    const resolved = resolveEncodeOptions(batch, { ...options, header: resolvedHeader });
    nl = resolved.lineDelimiter;
    const session = createEncodeSession(batch, resolved, DEFAULT_SERIALIZE);
    const chunk = session.encodeRange(0, batch.length, includeHeader);
    if (chunk.length > 0) {
      yield includeHeader ? chunk : nl + chunk;
    }
  } else if (includeHeader && Array.isArray(options?.header) && options.header.length > 0) {
    const resolved = resolveEncodeOptions([], options);
    const session = createEncodeSession([], resolved, DEFAULT_SERIALIZE);
    const headerChunk = session.encodeRange(0, 0, true);
    if (headerChunk.length > 0) yield headerChunk;
  }
}

async function* stringifyAsyncGenerator(
  data: CSVAsyncStreamEncodeInput,
  options?: CSVOptions
): AsyncIterableIterator<string> {
  const batch: CSVEncodeRow[] = [];
  let includeHeader = true;
  let resolvedHeader: boolean | readonly string[] | undefined = options?.header;
  let nl = options?.newline || "\r\n";

  for await (const row of data) {
    batch.push(row);
    if (batch.length >= STREAM_ENCODE_CHUNK_ROWS) {
      if (resolvedHeader === undefined) {
        resolvedHeader = row !== null && typeof row === "object" && !Array.isArray(row);
      }
      const resolved = resolveEncodeOptions(batch, { ...options, header: resolvedHeader });
      nl = resolved.lineDelimiter;
      const session = createEncodeSession(batch, resolved, DEFAULT_SERIALIZE);
      const chunk = session.encodeRange(0, batch.length, includeHeader);
      if (chunk.length > 0) {
        yield includeHeader ? chunk : nl + chunk;
        includeHeader = false;
      }
      batch.length = 0;
    }
  }

  if (batch.length > 0) {
    if (resolvedHeader === undefined) {
      const first = batch[0]!;
      resolvedHeader = first !== null && typeof first === "object" && !Array.isArray(first);
    }
    const resolved = resolveEncodeOptions(batch, { ...options, header: resolvedHeader });
    nl = resolved.lineDelimiter;
    const session = createEncodeSession(batch, resolved, DEFAULT_SERIALIZE);
    const chunk = session.encodeRange(0, batch.length, includeHeader);
    if (chunk.length > 0) {
      yield includeHeader ? chunk : nl + chunk;
    }
  } else if (includeHeader && Array.isArray(options?.header) && options.header.length > 0) {
    const resolved = resolveEncodeOptions([], options);
    const session = createEncodeSession([], resolved, DEFAULT_SERIALIZE);
    const headerChunk = session.encodeRange(0, 0, true);
    if (headerChunk.length > 0) yield headerChunk;
  }
}

export function stringify(
  data: CSVSyncStreamEncodeInput,
  options?: CSVOptions
): IterableIterator<string>;
export function stringify(
  data: CSVAsyncStreamEncodeInput,
  options?: CSVOptions
): AsyncIterableIterator<string>;
export function stringify(
  data: CSVStreamEncodeInput,
  options?: CSVOptions
): IterableIterator<string> | AsyncIterableIterator<string> {
  if (isAsyncIterable(data) && !Array.isArray(data) && !isColumnarInput(data)) {
    return stringifyAsyncGenerator(data, options);
  }
  return stringifySyncGenerator(data as CSVSyncStreamEncodeInput, options);
}

function* bytesSyncGenerator(
  data: CSVSyncStreamEncodeInput,
  options?: CSVOptions
): IterableIterator<Uint8Array> {
  for (const chunk of stringifySyncGenerator(data, options)) {
    yield encodeUTF8String(chunk);
  }
}

async function* bytesAsyncGenerator(
  data: CSVAsyncStreamEncodeInput,
  options?: CSVOptions
): AsyncIterableIterator<Uint8Array> {
  for await (const chunk of stringifyAsyncGenerator(data, options)) {
    yield encodeUTF8String(chunk);
  }
}

export function bytes(
  data: CSVSyncStreamEncodeInput,
  options?: CSVOptions
): IterableIterator<Uint8Array>;
export function bytes(
  data: CSVAsyncStreamEncodeInput,
  options?: CSVOptions
): AsyncIterableIterator<Uint8Array>;
export function bytes(
  data: CSVStreamEncodeInput,
  options?: CSVOptions
): IterableIterator<Uint8Array> | AsyncIterableIterator<Uint8Array> {
  if (isAsyncIterable(data) && !Array.isArray(data) && !isColumnarInput(data)) {
    return bytesAsyncGenerator(data, options);
  }
  return bytesSyncGenerator(data as CSVSyncStreamEncodeInput, options);
}
