import { DEFAULT_DESERIALIZE } from "./cast";
import {
  detectCellDelimiter,
  detectCellDelimiterBytes,
  detectLineDelimiter,
  detectLineDelimiterBytes,
} from "./detect";
import {
  parseBytes as parseBytesInternal,
  skipRowsBytes,
  skipRowsString,
} from "./bytes";
import { streamCSV } from "./stream";
import { parseString as parseStringInternal } from "./string";
import type {
  CSVColumnData,
  CSVColumnarResult,
  CSVOptions,
  CSVParseInput,
  ResolvedParseOptions,
} from "../types";

function sliceColumnarResult(res: CSVColumnarResult, limit: number): CSVColumnarResult {
  const out: CSVColumnarResult = {};
  for (const key of Object.keys(res)) {
    const col = res[key]!;
    out[key] = col instanceof Float64Array ? col.subarray(0, limit) : col.slice(0, limit);
  }
  return out;
}

export function detectNewline(input: CSVParseInput): string {
  return typeof input === "string"
    ? detectLineDelimiter(input)
    : detectLineDelimiterBytes(input);
}

export function detectDelimiter(input: CSVParseInput, newline?: string): string {
  if (typeof input === "string") {
    return detectCellDelimiter(input, newline ?? detectLineDelimiter(input));
  }
  return detectCellDelimiterBytes(input, newline ?? detectLineDelimiterBytes(input));
}

function resolveStringParseOptions(
  data: string,
  options: CSVOptions = {}
): ResolvedParseOptions {
  const header = options.header != null ? options.header : true;
  const cast = options.cast != null ? options.cast : true;
  const rawLine = options.newline;
  const rawCell = options.delimiter;
  const skip =
    (!rawLine || !rawCell) && options.skip !== undefined && options.skip > 0
      ? Math.floor(options.skip)
      : 0;

  let sampleStr = data;
  if (skip > 0) {
    const clean = sampleStr.charCodeAt(0) === 0xfeff ? sampleStr.slice(1) : sampleStr;
    const res = skipRowsString(clean, skip, false, false, rawLine);
    sampleStr = res.remaining === 0 ? clean.slice(res.offset) : "";
  }
  const lineDelimiter = rawLine || detectLineDelimiter(sampleStr);
  const cellDelimiter = rawCell || detectCellDelimiter(sampleStr, lineDelimiter);

  return {
    header,
    cast,
    lineDelimiter,
    cellDelimiter,
    columns: options.columns,
    layout: options.layout,
    skip: options.skip,
    limit: options.limit,
  };
}

function resolveBytesParseOptions(
  data: Uint8Array,
  options: CSVOptions = {}
): ResolvedParseOptions {
  const header = options.header != null ? options.header : true;
  const cast = options.cast != null ? options.cast : true;
  const rawLine = options.newline;
  const rawCell = options.delimiter;
  const skip =
    (!rawLine || !rawCell) && options.skip !== undefined && options.skip > 0
      ? Math.floor(options.skip)
      : 0;

  let sampleBytes = data;
  if (skip > 0) {
    const clean =
      sampleBytes.length >= 3 &&
      sampleBytes[0] === 0xef &&
      sampleBytes[1] === 0xbb &&
      sampleBytes[2] === 0xbf
        ? sampleBytes.subarray(3)
        : sampleBytes;
    const res = skipRowsBytes(clean, skip, false, false, rawLine);
    sampleBytes = res.remaining === 0 ? clean.subarray(res.offset) : new Uint8Array(0);
  }
  const lineDelimiter = rawLine || detectLineDelimiterBytes(sampleBytes);
  const cellDelimiter = rawCell || detectCellDelimiterBytes(sampleBytes, lineDelimiter);

  return {
    header,
    cast,
    lineDelimiter,
    cellDelimiter,
    columns: options.columns,
    layout: options.layout,
    skip: options.skip,
    limit: options.limit,
  };
}

export function parseString(
  data: string,
  options: CSVOptions & { header?: true | readonly string[]; layout: "columns" }
): CSVColumnarResult;
export function parseString(
  data: string,
  options: CSVOptions & { header: false; layout: "columns" }
): CSVColumnData[];
export function parseString<T = any[]>(
  data: string,
  options: CSVOptions & { header: false }
): T[];
export function parseString<T = Record<string, any>>(
  data: string,
  options?: CSVOptions
): T[];
export function parseString<T = any>(data: string, options: CSVOptions = {}): any {
  const opts = resolveStringParseOptions(data, options);
  const skip = opts.skip !== undefined && opts.skip > 0 ? Math.floor(opts.skip) : 0;
  const limit = opts.limit !== undefined ? Math.max(0, Math.floor(opts.limit)) : undefined;

  if (limit === 0) {
    return opts.layout === "columns" ? (opts.header ? {} : []) : [];
  }

  let str = data;
  if (skip > 0) {
    const clean = str.charCodeAt(0) === 0xfeff ? str.slice(1) : str;
    const res = skipRowsString(clean, skip, false, false, opts.lineDelimiter);
    if (res.remaining > 0 || res.offset >= clean.length) {
      return opts.layout === "columns" ? (opts.header ? {} : []) : [];
    }
    str = clean.slice(res.offset);
  }

  if (limit !== undefined && opts.layout !== "columns") {
    const out: T[] = [];
    streamCSV(
      str,
      {
        header: opts.header,
        cast: opts.cast,
        delimiter: opts.cellDelimiter,
        newline: opts.lineDelimiter,
        columns: opts.columns,
        skip: 0,
        limit,
      },
      DEFAULT_DESERIALIZE,
      (row) => {
        out.push(row as T);
      }
    );
    return out;
  }

  const result = parseStringInternal(str, opts, DEFAULT_DESERIALIZE);
  if (limit !== undefined && opts.layout === "columns") {
    return Array.isArray(result)
      ? result.map((col) => (col instanceof Float64Array ? col.subarray(0, limit) : col.slice(0, limit)))
      : sliceColumnarResult(result as CSVColumnarResult, limit);
  }
  return result;
}

export function parseBytes(
  data: Uint8Array,
  options: CSVOptions & { header?: true | readonly string[]; layout: "columns" }
): CSVColumnarResult;
export function parseBytes(
  data: Uint8Array,
  options: CSVOptions & { header: false; layout: "columns" }
): CSVColumnData[];
export function parseBytes<T = any[]>(
  data: Uint8Array,
  options: CSVOptions & { header: false }
): T[];
export function parseBytes<T = Record<string, any>>(
  data: Uint8Array,
  options?: CSVOptions
): T[];
export function parseBytes<T = any>(data: Uint8Array, options: CSVOptions = {}): any {
  const opts = resolveBytesParseOptions(data, options);
  const skip = opts.skip !== undefined && opts.skip > 0 ? Math.floor(opts.skip) : 0;
  const limit = opts.limit !== undefined ? Math.max(0, Math.floor(opts.limit)) : undefined;

  if (limit === 0) {
    return opts.layout === "columns" ? (opts.header ? {} : []) : [];
  }

  let bytes = data;
  if (skip > 0) {
    const clean =
      bytes.length >= 3 && bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf
        ? bytes.subarray(3)
        : bytes;
    const res = skipRowsBytes(clean, skip, false, false, opts.lineDelimiter);
    if (res.remaining > 0 || res.offset >= clean.length) {
      return opts.layout === "columns" ? (opts.header ? {} : []) : [];
    }
    bytes = clean.subarray(res.offset);
  }

  if (limit !== undefined && opts.layout !== "columns") {
    const out: T[] = [];
    streamCSV(
      bytes,
      {
        header: opts.header,
        cast: opts.cast,
        delimiter: opts.cellDelimiter,
        newline: opts.lineDelimiter,
        columns: opts.columns,
        skip: 0,
        limit,
      },
      DEFAULT_DESERIALIZE,
      (row) => {
        out.push(row as T);
      }
    );
    return out;
  }

  const result = parseBytesInternal(bytes, opts, DEFAULT_DESERIALIZE);
  if (limit !== undefined && opts.layout === "columns") {
    return Array.isArray(result)
      ? result.map((col) => (col instanceof Float64Array ? col.subarray(0, limit) : col.slice(0, limit)))
      : sliceColumnarResult(result as CSVColumnarResult, limit);
  }
  return result;
}

export function parse(
  data: CSVParseInput,
  options: CSVOptions & { header?: true | readonly string[]; layout: "columns" }
): CSVColumnarResult;
export function parse(
  data: CSVParseInput,
  options: CSVOptions & { header: false; layout: "columns" }
): CSVColumnData[];
export function parse<T = any[]>(
  data: CSVParseInput,
  options: CSVOptions & { header: false }
): T[];
export function parse<T = Record<string, any>>(
  data: CSVParseInput,
  options?: CSVOptions
): T[];
export function parse<T = any>(data: CSVParseInput, options?: CSVOptions): any {
  if (typeof data === "string") return parseString<T>(data, options);
  if (data instanceof Uint8Array) return parseBytes<T>(data, options);
  throw new Error("Incompatible format!");
}
