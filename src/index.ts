import { DEFAULT_DESERIALIZE } from "./cast";
import {
  detectCellDelimiter,
  detectCellDelimiterBytes,
  detectLineDelimiter,
  detectLineDelimiterBytes,
} from "./detect";
import { DEFAULT_SERIALIZE, encodeData } from "./encoder";
import { parseBytes } from "./parser-bytes";
import { streamCSV } from "./parser-stream";
import { parseString } from "./parser-string";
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
  };

  declare public deserialize: CSVDeserializeMap;
  declare public serialize: CSVSerializeMap;

  constructor(data: CSVParseInput | CSVEncodeInput, options: CSVOptions = {}) {
    if (Array.isArray(data)) {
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

      if (typeof data === "string") {
        lineDelimiter = rawLine || detectLineDelimiter(data);
        cellDelimiter = rawCell || detectCellDelimiter(data, lineDelimiter);
      } else {
        const bytes = data as Uint8Array;
        lineDelimiter = rawLine || detectLineDelimiterBytes(bytes);
        cellDelimiter = rawCell || detectCellDelimiterBytes(bytes, lineDelimiter);
      }

      this.options = {
        header,
        cast,
        lineDelimiter,
        cellDelimiter,
        columns: options.columns,
        layout: options.layout,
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

    if (typeof this.data === "string") {
      const result = parseString(this.data, opts, this.deserialize, cb);
      return callback ? this : (result as T[]);
    }

    const result = parseBytes(this.data as Uint8Array, opts, this.deserialize, cb);
    return callback ? this : (result as T[]);
  }

  public encode(): string | undefined;
  public encode(callback: (line: string, index: number) => void): this | undefined;
  public encode(callback?: (line: string, index: number) => void): string | this | undefined {
    if (this.mode !== "encode") return undefined;

    const opts: ResolvedEncodeOptions = this.options;
    const result = encodeData(
      this.data as readonly unknown[],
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
