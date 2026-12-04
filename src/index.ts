import { DEFAULT_DESERIALIZE } from "./cast";
import {
  detectCellDelimiter,
  detectCellDelimiterBytes,
  detectLineDelimiter,
  detectLineDelimiterBytes,
} from "./detect";
import { DEFAULT_SERIALIZE, encodeData, isColumnarInput } from "./encoder";
import { parseBytes } from "./parser-bytes";
import { streamCSV } from "./parser-stream";
import { parseString } from "./parser-string";
import { skipRowsBytes, skipRowsString } from "./skip";
import type {
  CSVAsyncStreamInput,
  CSVCastOption,
  CSVColumnData,
  CSVColumnarResult,
  CSVDeserializeMap,
  CSVEncodeInput,
  CSVOptions,
  CSVParseInput,
  CSVSerializeMap,
  CSVStreamInput,
  CSVSyncStreamInput,
  ResolvedEncodeOptions,
  ResolvedParseOptions,
} from "./types";

export * from "./types";

function sliceColumnarResult(res: CSVColumnarResult, limit: number): CSVColumnarResult {
  const out: CSVColumnarResult = {};
  for (const key of Object.keys(res)) {
    const col = res[key]!;
    out[key] = col instanceof Float64Array ? col.subarray(0, limit) : col.slice(0, limit);
  }
  return out;
}

export class CSV {
  public readonly mode: "parse" | "encode";
  public readonly data: CSVParseInput | CSVEncodeInput;
  public readonly options: {
    header: boolean | readonly string[];
    cast: CSVCastOption;
    lineDelimiter: string;
    cellDelimiter: string;
    columns?: readonly string[];
    layout?: "rows" | "columns";
    skip?: number;
    limit?: number;
  };

  declare public deserialize: CSVDeserializeMap;
  declare public serialize: CSVSerializeMap;

  constructor(data: CSVParseInput | CSVEncodeInput, options: CSVOptions = {}) {
    if (Array.isArray(data) || isColumnarInput(data)) {
      this.mode = "encode";
    } else if (typeof data === "string" || data instanceof Uint8Array) {
      this.mode = "parse";
    } else {
      throw new Error("Incompatible format!");
    }

    this.data = data;

    const header = options.header != null ? options.header : false;
    const cast = options.cast != null ? options.cast : true;
    const rawLine = options.lineDelimiter ?? options.line;
    const rawCell = options.cellDelimiter ?? options.delimiter;

    if (this.mode === "parse") {
      let lineDelimiter: string;
      let cellDelimiter: string;
      const skip =
        options.skip !== undefined && options.skip > 0 ? Math.floor(options.skip) : 0;

      if (typeof data === "string") {
        let sampleStr = data;
        if (skip > 0) {
          const clean = sampleStr.charCodeAt(0) === 0xfeff ? sampleStr.slice(1) : sampleStr;
          const res = skipRowsString(clean, skip, false, false, rawLine);
          sampleStr = res.remaining === 0 ? clean.slice(res.offset) : "";
        }
        lineDelimiter = rawLine || detectLineDelimiter(sampleStr);
        cellDelimiter = rawCell || detectCellDelimiter(sampleStr, lineDelimiter);
      } else {
        let sampleBytes = data as Uint8Array;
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
        lineDelimiter = rawLine || detectLineDelimiterBytes(sampleBytes);
        cellDelimiter = rawCell || detectCellDelimiterBytes(sampleBytes, lineDelimiter);
      }

      this.options = {
        header,
        cast,
        lineDelimiter,
        cellDelimiter,
        columns: options.columns,
        layout: options.layout,
        skip: options.skip,
        limit: options.limit,
      };
    } else {
      this.options = {
        header,
        cast,
        lineDelimiter: rawLine || "\r\n",
        cellDelimiter: rawCell || ",",
      };
    }
  }

  public set(setting: keyof CSVOptions | string, value: unknown): unknown {
    if (setting === "line") {
      this.options.lineDelimiter = value as string;
      return value;
    }
    if (setting === "delimiter") {
      this.options.cellDelimiter = value as string;
      return value;
    }
    (this.options as Record<string, unknown>)[setting] = value;
    return value;
  }

  public isParser(): boolean {
    return this.mode === "parse";
  }

  public isEncoder(): boolean {
    return this.mode === "encode";
  }

  public parse<T = any>(): T[] | undefined;
  public parse<T = any>(callback: (record: T, index: number) => void): this | undefined;
  public parse<T = any>(
    callback?: (record: T, index: number) => void
  ): T[] | this | undefined {
    if (this.mode !== "parse") return undefined;

    const opts: ResolvedParseOptions = this.options;
    const cb = callback as ((record: unknown, index: number) => void) | undefined;
    const skip = opts.skip !== undefined && opts.skip > 0 ? Math.floor(opts.skip) : 0;
    const limit =
      opts.limit !== undefined ? Math.max(0, Math.floor(opts.limit)) : undefined;

    if (limit === 0) {
      return callback ? this : ((opts.layout === "columns" ? {} : []) as T[]);
    }

    if (typeof this.data === "string") {
      let str = this.data;
      if (skip > 0) {
        const clean = str.charCodeAt(0) === 0xfeff ? str.slice(1) : str;
        const res = skipRowsString(clean, skip, false, false, opts.lineDelimiter);
        if (res.remaining > 0 || res.offset >= clean.length) {
          return callback ? this : ((opts.layout === "columns" ? {} : []) as T[]);
        }
        str = clean.slice(res.offset);
      }

      if (limit !== undefined && opts.layout !== "columns") {
        if (cb) {
          streamCSV(str, { ...opts, skip: 0, limit }, this.deserialize, cb);
          return this;
        }
        const out: T[] = [];
        streamCSV(str, { ...opts, skip: 0, limit }, this.deserialize, (row) => {
          out.push(row as T);
        });
        return out;
      }

      const result = parseString(str, opts, this.deserialize, cb);
      if (limit !== undefined && opts.layout === "columns" && !callback) {
        return sliceColumnarResult(result as CSVColumnarResult, limit) as unknown as T[];
      }
      return callback ? this : (result as T[]);
    }

    let bytes = this.data as Uint8Array;
    if (skip > 0) {
      const clean =
        bytes.length >= 3 && bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf
          ? bytes.subarray(3)
          : bytes;
      const res = skipRowsBytes(clean, skip, false, false, opts.lineDelimiter);
      if (res.remaining > 0 || res.offset >= clean.length) {
        return callback ? this : ((opts.layout === "columns" ? {} : []) as T[]);
      }
      bytes = clean.subarray(res.offset);
    }

    if (limit !== undefined && opts.layout !== "columns") {
      if (cb) {
        streamCSV(bytes, { ...opts, skip: 0, limit }, this.deserialize, cb);
        return this;
      }
      const out: T[] = [];
      streamCSV(bytes, { ...opts, skip: 0, limit }, this.deserialize, (row) => {
        out.push(row as T);
      });
      return out;
    }

    const result = parseBytes(bytes, opts, this.deserialize, cb);
    if (limit !== undefined && opts.layout === "columns" && !callback) {
      return sliceColumnarResult(result as CSVColumnarResult, limit) as unknown as T[];
    }
    return callback ? this : (result as T[]);
  }

  public encode(): string | undefined;
  public encode(callback: (line: string, index: number) => void): this | undefined;
  public encode(callback?: (line: string, index: number) => void): string | this | undefined {
    if (this.mode !== "encode") return undefined;

    const opts: ResolvedEncodeOptions = this.options;
    const result = encodeData(
      this.data as CSVEncodeInput,
      opts,
      this.serialize,
      callback
    );
    return callback ? this : result;
  }

  public forEach<T = any>(callback: (record: T, index: number) => void): this | undefined {
    if (this.mode === "parse") {
      return this.parse(callback as (record: unknown, index: number) => void);
    }
    return this.encode(callback as (line: string, index: number) => void);
  }

  public static parse(
    data: CSVParseInput,
    options: CSVOptions & { header: true | readonly string[]; layout: "columns" }
  ): CSVColumnarResult;
  public static parse(
    data: CSVParseInput,
    options: CSVOptions & { header?: false; layout: "columns" }
  ): CSVColumnData[];
  public static parse<T = Record<string, any>>(
    data: CSVParseInput,
    options: CSVOptions & { header: true | readonly string[] }
  ): T[];
  public static parse<T = any[]>(
    data: CSVParseInput,
    options?: CSVOptions & { header?: false }
  ): T[];
  public static parse<T = any>(data: CSVParseInput, options?: CSVOptions): T[];
  public static parse<T = any>(data: CSVParseInput, options?: CSVOptions): any {
    return new CSV(data, options).parse<T>()!;
  }

  public static stream<T = Record<string, any>>(
    source: CSVSyncStreamInput,
    options: CSVOptions & { header: true | readonly string[] }
  ): IterableIterator<T>;
  public static stream<T = any[]>(
    source: CSVSyncStreamInput,
    options?: CSVOptions & { header?: false }
  ): IterableIterator<T>;
  public static stream<T = any>(
    source: CSVSyncStreamInput,
    callback: (record: T, index: number) => void
  ): void;
  public static stream<T = Record<string, any>>(
    source: CSVSyncStreamInput,
    options: CSVOptions & { header: true | readonly string[] },
    callback: (record: T, index: number) => void
  ): void;
  public static stream<T = any>(
    source: CSVSyncStreamInput,
    options: CSVOptions,
    callback: (record: T, index: number) => void
  ): void;
  public static stream<T = any>(
    source: CSVSyncStreamInput,
    options?: CSVOptions
  ): IterableIterator<T>;

  public static stream<T = Record<string, any>>(
    source: CSVAsyncStreamInput,
    options: CSVOptions & { header: true | readonly string[] }
  ): AsyncIterableIterator<T>;
  public static stream<T = any[]>(
    source: CSVAsyncStreamInput,
    options?: CSVOptions & { header?: false }
  ): AsyncIterableIterator<T>;
  public static stream<T = any>(
    source: CSVAsyncStreamInput,
    callback: (record: T, index: number) => void
  ): Promise<void>;
  public static stream<T = Record<string, any>>(
    source: CSVAsyncStreamInput,
    options: CSVOptions & { header: true | readonly string[] },
    callback: (record: T, index: number) => void
  ): Promise<void>;
  public static stream<T = any>(
    source: CSVAsyncStreamInput,
    options: CSVOptions,
    callback: (record: T, index: number) => void
  ): Promise<void>;
  public static stream<T = any>(
    source: CSVAsyncStreamInput,
    options?: CSVOptions
  ): AsyncIterableIterator<T>;

  public static stream<T = any>(
    source: CSVStreamInput,
    optionsOrCallback?: CSVOptions | ((record: T, index: number) => void),
    callback?: (record: T, index: number) => void
  ): IterableIterator<T> | AsyncIterableIterator<T> | void | Promise<void>;
  public static stream<T = any>(
    source: CSVStreamInput,
    optionsOrCallback?: CSVOptions | ((record: T, index: number) => void),
    callback?: (record: T, index: number) => void
  ): IterableIterator<T> | AsyncIterableIterator<T> | void | Promise<void> {
    if (typeof optionsOrCallback === "function") {
      return streamCSV(
        source,
        {},
        CSV.prototype.deserialize,
        optionsOrCallback as (row: unknown, index: number) => void
      ) as IterableIterator<T> | AsyncIterableIterator<T> | void | Promise<void>;
    }
    return streamCSV(
      source,
      optionsOrCallback ?? {},
      CSV.prototype.deserialize,
      callback as ((row: unknown, index: number) => void) | undefined
    ) as IterableIterator<T> | AsyncIterableIterator<T> | void | Promise<void>;
  }

  public static encode(data: CSVEncodeInput, options?: CSVOptions): string {
    return new CSV(data, options).encode()!;
  }

  public static forEach<T = unknown>(
    data: CSVParseInput | CSVEncodeInput,
    optionsOrCallback: CSVOptions | ((record: T, index: number) => void),
    callback?: (record: T, index: number) => void
  ): CSV {
    if (typeof optionsOrCallback === "function") {
      return new CSV(data).forEach(optionsOrCallback)!;
    }
    return new CSV(data, optionsOrCallback).forEach(callback!)!;
  }
}

CSV.prototype.deserialize = DEFAULT_DESERIALIZE;
CSV.prototype.serialize = DEFAULT_SERIALIZE;

export const parse = CSV.parse;
export const stream = CSV.stream;
export const encode = CSV.encode;
export const forEach = CSV.forEach;

export default CSV;
