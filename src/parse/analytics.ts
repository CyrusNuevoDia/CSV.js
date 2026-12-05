import type { ObjectRowBuilder } from "./row-builder";
import type { CSVColumnData, CSVColumnarResult } from "../types";

export interface ColumnProjection {
  readonly names: string[];
  readonly sourceIndices: Int32Array;
  readonly keepMask: Uint8Array;
  readonly maxSourceIndex: number;
}

export function createColumnProjection(
  headers: readonly string[],
  columns: readonly string[]
): ColumnProjection {
  const headerIndex = new Map<string, number>();
  for (let i = 0; i < headers.length; i++) {
    headerIndex.set(headers[i]!, i);
  }

  const outLen = columns.length;
  const names = columns.slice();
  const sourceIndices = new Int32Array(outLen);
  const keepMask = new Uint8Array(headers.length);
  let maxSourceIndex = -1;

  for (let i = 0; i < outLen; i++) {
    const idx = headerIndex.get(names[i]!);
    if (idx !== undefined) {
      sourceIndices[i] = idx;
      keepMask[idx] = 1;
      if (idx > maxSourceIndex) maxSourceIndex = idx;
    } else {
      sourceIndices[i] = -1;
    }
  }

  return { names, sourceIndices, keepMask, maxSourceIndex };
}

let cachedCanUseJIT: boolean | null = null;
function canUseJIT(): boolean {
  if (cachedCanUseJIT !== null) return cachedCanUseJIT;
  try {
    const probe = new Function("return 1") as () => number;
    cachedCanUseJIT = probe() === 1;
  } catch {
    cachedCanUseJIT = false;
  }
  return cachedCanUseJIT;
}

export function createProjectedObjectRowBuilder(
  projection: ColumnProjection
): ObjectRowBuilder {
  const { names, sourceIndices } = projection;
  const len = names.length;
  let hasProto = false;
  for (let i = 0; i < len; i++) {
    if (names[i] === "__proto__") {
      hasProto = true;
      break;
    }
  }

  if (!hasProto && len <= 128 && canUseJIT()) {
    const props = new Array<string>(len);
    for (let i = 0; i < len; i++) {
      const srcIdx = sourceIndices[i]!;
      props[i] = `${JSON.stringify(names[i]!)}:${srcIdx >= 0 ? `v[${srcIdx}]` : "undefined"}`;
    }
    try {
      return new Function("v", `return {${props.join(",")}};`) as ObjectRowBuilder;
    } catch {
      // fall through
    }
  }

  return (values: readonly unknown[]) => {
    const obj: Record<string, unknown> = {};
    for (let i = 0; i < len; i++) {
      const key = names[i]!;
      const srcIdx = sourceIndices[i]!;
      const val = srcIdx >= 0 ? values[srcIdx] : undefined;
      if (key === "__proto__") {
        Object.defineProperty(obj, "__proto__", {
          value: val,
          enumerable: true,
          writable: true,
          configurable: true,
        });
      } else {
        obj[key] = val;
      }
    }
    return obj;
  };
}

export const MODE_UNSET = 0;
export const MODE_F64 = 1;
export const MODE_ARR = 2;

const INITIAL_COL_CAP = 1024;

/**
 * Zero-row-object columnar collector for `layout: "columns"`.
 * Stores pure-numeric columns as unboxed Float64Array and promotes mixed/string
 * columns cleanly to plain arrays.
 */
export class ColumnarCollector {
  private hasHeaders: boolean;
  private allowNumeric: boolean;
  private names: string[] | null = null;
  /** @internal */
  sourceIndices: Int32Array | null = null;
  /** @internal */
  colCount = 0;
  /** @internal */
  modes: Uint8Array = new Uint8Array(0);
  /** @internal */
  f64Cols: (Float64Array | null)[] = [];
  /** @internal */
  arrCols: (unknown[] | null)[] = [];
  /** @internal */
  rowCount = 0;
  /** @internal */
  modeVersion = 0;
  /** @internal */
  private initCap = INITIAL_COL_CAP;

  constructor(hasHeaders: boolean, allowNumeric: boolean) {
    this.hasHeaders = hasHeaders;
    this.allowNumeric = allowNumeric;
  }

  /** @internal */
  setInitialRowEstimate(rows: number): void {
    if (rows > INITIAL_COL_CAP) {
      this.initCap = rows < 262144 ? rows : 262144;
    }
  }

  initHeaders(headers: readonly string[], projection: ColumnProjection | null): void {
    if (projection !== null) {
      this.names = projection.names;
      this.sourceIndices = projection.sourceIndices;
      this.ensureCols(projection.names.length);
    } else {
      this.names = headers.slice();
      this.sourceIndices = null;
      this.ensureCols(headers.length);
    }
  }

  private ensureCols(needed: number): void {
    if (needed <= this.colCount) return;
    const prev = this.colCount;
    const nextModes = new Uint8Array(needed);
    if (prev > 0) nextModes.set(this.modes);
    this.modes = nextModes;

    for (let c = prev; c < needed; c++) {
      if (this.rowCount === 0) {
        this.modes[c] = this.allowNumeric ? MODE_UNSET : MODE_ARR;
        this.f64Cols.push(null);
        this.arrCols.push(this.allowNumeric ? null : []);
      } else {
        // New column discovered mid-file (jagged array mode): backfill previous rows with undefined
        this.modes[c] = MODE_ARR;
        this.f64Cols.push(null);
        const arr = new Array<unknown>(this.rowCount);
        arr.fill(undefined);
        this.arrCols.push(arr);
      }
    }
    this.colCount = needed;
    this.modeVersion++;
  }

  private promoteToArray(col: number, val: unknown, rowIdx: number): void {
    const old = this.f64Cols[col]!;
    const arr = new Array<unknown>(rowIdx + 1);
    for (let i = 0; i < rowIdx; i++) arr[i] = old[i];
    arr[rowIdx] = val;
    this.f64Cols[col] = null;
    this.arrCols[col] = arr;
    this.modes[col] = MODE_ARR;
    this.modeVersion++;
  }

  private growF64(col: number, val: number, rowIdx: number): void {
    const old = this.f64Cols[col]!;
    const grown = new Float64Array(old.length * 2);
    grown.set(old);
    grown[rowIdx] = val;
    this.f64Cols[col] = grown;
  }

  pushRow(values: readonly unknown[], len: number): void {
    const rowIdx = this.rowCount;
    const src = this.sourceIndices;
    if (!this.hasHeaders && len > this.colCount) {
      this.ensureCols(len);
    }
    const outCols = this.colCount;
    const modes = this.modes;
    const f64Cols = this.f64Cols;
    const arrCols = this.arrCols;

    if (rowIdx > 0) {
      for (let c = 0; c < outCols; c++) {
        const val =
          src !== null
            ? src[c]! >= 0 && src[c]! < len
              ? values[src[c]!]
              : undefined
            : c < len
              ? values[c]
              : undefined;
        const mode = modes[c]!;
        if (mode === MODE_ARR) {
          arrCols[c]![rowIdx] = val;
        } else if (mode === MODE_F64) {
          if (typeof val === "number") {
            const buf = f64Cols[c]!;
            if (rowIdx < buf.length) {
              buf[rowIdx] = val;
            } else {
              this.growF64(c, val, rowIdx);
            }
          } else {
            this.promoteToArray(c, val, rowIdx);
          }
        } else {
          if (typeof val === "number") {
            const buf = new Float64Array(INITIAL_COL_CAP);
            buf[rowIdx] = val;
            f64Cols[c] = buf;
            modes[c] = MODE_F64;
          } else {
            const arr = new Array<unknown>(rowIdx + 1);
            arr[rowIdx] = val;
            arrCols[c] = arr;
            modes[c] = MODE_ARR;
          }
          this.modeVersion++;
        }
      }
    } else {
      for (let c = 0; c < outCols; c++) {
        const val =
          src !== null
            ? src[c]! >= 0 && src[c]! < len
              ? values[src[c]!]
              : undefined
            : c < len
              ? values[c]
              : undefined;
        const mode = modes[c]!;
        if (mode === MODE_ARR) {
          arrCols[c]![0] = val;
        } else if (typeof val === "number") {
          const buf = new Float64Array(this.initCap);
          buf[0] = val;
          f64Cols[c] = buf;
          modes[c] = MODE_F64;
          this.modeVersion++;
        } else {
          const arr = new Array<unknown>(this.initCap);
          arr[0] = val;
          arrCols[c] = arr;
          modes[c] = MODE_ARR;
          this.modeVersion++;
        }
      }
    }
    this.rowCount = rowIdx + 1;
  }

  finish(): CSVColumnarResult | CSVColumnData[] {
    const rows = this.rowCount;
    const cols = this.colCount;
    const vectors = new Array<CSVColumnData>(cols);
    for (let c = 0; c < cols; c++) {
      const mode = this.modes[c]!;
      if (mode === MODE_F64) {
        vectors[c] = this.f64Cols[c]!.subarray(0, rows);
      } else if (mode === MODE_ARR) {
        const arr = this.arrCols[c]!;
        if (arr.length !== rows) arr.length = rows;
        // Keep columnar results strictly column-typed (Arrow/Polars style):
        // pure boolean[] stays boolean[], pure string[] stays string[], and
        // mixed primitive columns (e.g. numbers + strings) normalize to string[].
        if (this.allowNumeric && rows > 0) {
          let hasStr = false;
          let hasNum = false;
          let hasBool = false;
          let hasOther = false;
          for (let i = 0; i < rows; i++) {
            const t = typeof arr[i];
            if (t === "string") hasStr = true;
            else if (t === "number") hasNum = true;
            else if (t === "boolean") hasBool = true;
            else if (t !== "undefined") {
              hasOther = true;
              break;
            }
          }
          if (!hasOther && (hasNum || (hasStr && hasBool))) {
            for (let i = 0; i < rows; i++) {
              const v = arr[i];
              if (v !== undefined && typeof v !== "string") {
                arr[i] = String(v);
              }
            }
          }
        }
        vectors[c] = arr;
      } else {
        vectors[c] = [];
      }
    }

    if (!this.hasHeaders) {
      return vectors;
    }

    const result: CSVColumnarResult = {};
    const names = this.names;
    if (names !== null) {
      for (let c = 0; c < cols; c++) {
        const key = names[c]!;
        if (key === "__proto__") {
          Object.defineProperty(result, "__proto__", {
            value: vectors[c]!,
            enumerable: true,
            writable: true,
            configurable: true,
          });
        } else {
          result[key] = vectors[c]!;
        }
      }
    }
    return result;
  }
}
