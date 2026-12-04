export type CSVCell = string | number | boolean;
export type CSVRow = CSVCell[];
export type CSVObjectRow<T = Record<string, CSVCell>> = T;

export type CSVParseInput = string | Uint8Array;
export type CSVSyncStreamInput =
  | string
  | Uint8Array
  | Iterable<Uint8Array | string>;
export type CSVAsyncStreamInput =
  | ReadableStream<Uint8Array | string>
  | AsyncIterable<Uint8Array | string>;
export type CSVStreamInput = CSVSyncStreamInput | CSVAsyncStreamInput;
export type CSVEncodeInput =
  | readonly (readonly unknown[] | Record<string, unknown>)[]
  | Record<string, Float64Array | readonly unknown[]>;

export type CSVParseCastName =
  | "String"
  | "Number"
  | "Boolean"
  | "string"
  | "number"
  | "boolean";

export type CSVEncodeCastName =
  | "Array"
  | "Object"
  | "String"
  | "Null"
  | "Primitive"
  | "array"
  | "object"
  | "string"
  | "null"
  | "primitive";

export type CSVCustomParseCast = (value: string) => unknown;
export type CSVCustomEncodeCast = (this: CSVSerializeMap, value: unknown) => unknown;

export type CSVCastOption =
  | boolean
  | readonly (CSVParseCastName | CSVEncodeCastName | CSVCustomParseCast | CSVCustomEncodeCast)[];

export type CSVColumnData = Float64Array | string[] | unknown[];
export type CSVColumnarResult = Record<string, CSVColumnData>;

export interface CSVOptions {
  header?: boolean | readonly string[];
  cast?: CSVCastOption;
  lineDelimiter?: string;
  line?: string;
  cellDelimiter?: string;
  delimiter?: string;
  columns?: readonly string[];
  layout?: "rows" | "columns";
  skip?: number;
  limit?: number;
}

export interface CSVDeserializeMap {
  string: (value: string) => unknown;
  number: (value: string) => unknown;
  boolean: (value: string) => unknown;
  [key: string]: ((value: string) => unknown) | undefined;
}

export interface CSVSerializeMap {
  object: (value: Record<string, unknown>) => unknown[];
  array: (value: readonly unknown[]) => unknown[];
  string: (value: unknown) => string;
  null: (value: unknown) => string;
  primitive: (value: unknown) => unknown;
  [key: string]: ((value: any) => any) | undefined;
}

export interface ResolvedParseOptions {
  header: boolean | readonly string[];
  cast: CSVCastOption;
  lineDelimiter: string;
  cellDelimiter: string;
  columns?: readonly string[];
  layout?: "rows" | "columns";
  skip?: number;
  limit?: number;
}

export interface ResolvedEncodeOptions {
  header: boolean | readonly string[];
  cast: CSVCastOption;
  lineDelimiter: string;
  cellDelimiter: string;
}

export type CSVRowCallback<T = unknown> = (record: T, index: number) => void;
