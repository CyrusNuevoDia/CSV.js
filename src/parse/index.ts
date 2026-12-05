import {
  detectCellDelimiter,
  detectCellDelimiterBytes,
  detectLineDelimiter,
  detectLineDelimiterBytes,
} from "./detect";
import { skipRowsString as skipRowsWithWASM } from "./bytes";
import { skipRowsString } from "./skip";
import { parseByteInput, parseStringInput } from "./whole";
import type {
  CSVColumnData,
  CSVColumnarResult,
  CSVOptions,
  CSVParseInput,
} from "../types";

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
export function parseString(data: string, options?: CSVOptions): any {
  return parseStringInput(data, options, skipRowsString);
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
export function parseBytes(data: Uint8Array, options?: CSVOptions): any {
  return parseByteInput(data, options);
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
  if (typeof data === "string") return parseStringInput(data, options, skipRowsWithWASM);
  if (data instanceof Uint8Array) return parseBytes<T>(data, options);
  throw new Error("Incompatible format!");
}
