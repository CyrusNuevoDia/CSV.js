import type { CSVColumnData, CSVOptions } from "../types";
import type { BooleanColumn } from "./boolean-column";
import type { StringColumn } from "./string-column";

export type ParallelInput =
  | string
  | URL
  | Uint8Array
  | SharedArrayBuffer
  | ArrayBuffer;

export type ParallelColumnData = CSVColumnData | StringColumn | BooleanColumn;

export type ParallelColumnarResult = Record<string, ParallelColumnData>;

export interface StringColumnChunk {
  readonly data: Uint8Array;
  readonly offsets: Uint32Array;
  readonly startRow: number;
  readonly length: number;
}

export interface BooleanColumnChunk {
  readonly bits: Uint8Array;
  readonly startRow: number;
  readonly length: number;
}

export interface ParallelParseOptions extends CSVOptions {
  /**
   * Number of worker threads to use.
   * - `"auto"` (default): runs inline below 2 MB and scales across worker threads above 2 MB.
   * - `false` or `1`: always runs inline on the main thread.
   * - `number > 1`: uses up to that many worker threads.
   */
  workers?: "auto" | boolean | number;
  /**
   * Column representation in `layout: "columns"`:
   * - `false` (default): plain JS arrays (`Float64Array` for numeric, `boolean[]` for booleans, `string[]` for strings/mixed).
   * - `true`: zero-copy packed column objects (`Float64Array`, `BooleanColumn` bitset, `StringColumn` UTF-8 bytes + offsets).
   */
  packed?: boolean;
  /** Idle timeout (ms) before worker threads are automatically terminated. Default: 10000. */
  idleTimeoutMs?: number;
  /** Optional AbortSignal to cancel in-flight parallel work. */
  signal?: AbortSignal;
}

export interface ParallelEncodeOptions extends CSVOptions {
  /**
   * Number of worker threads to use.
   * - `"auto"` (default): runs inline for small inputs and fans out across worker threads for large inputs.
   * - `false` or `1`: always runs inline on the main thread.
   * - `number > 1`: uses up to that many worker threads.
   */
  workers?: "auto" | boolean | number;
  /** Idle timeout (ms) before worker threads are automatically terminated. Default: 10000. */
  idleTimeoutMs?: number;
  /** Optional AbortSignal to cancel in-flight parallel work. */
  signal?: AbortSignal;
}
