import type { CSVCell, CSVCastOption, CSVDeserializeMap } from "../types";

export const DEFAULT_DESERIALIZE: CSVDeserializeMap = {
  string(value: string): string {
    return String(value);
  },
  number(value: string): number {
    return Number(value);
  },
  boolean(value: string): boolean {
    if (value === "false" || value === "0" || value === "") return false;
    return Boolean(value);
  },
};

export const COL_UNKNOWN = 0;
export const COL_NUM = 1;
export const COL_BOOL = 2;
export const COL_STR = 3;
export const COL_MIXED = 4;

// Lookup table for fast first-byte dispatch: 1 = numeric lead, 2 = boolean lead.
// Sized to 256 so Uint8Array byte lookups never need a `< 128` guard.
export const CAST_LEAD = new Uint8Array(256);
for (let c = 48; c <= 57; c++) CAST_LEAD[c] = 1; // 0-9
CAST_LEAD[43] = 1; // +
CAST_LEAD[45] = 1; // -
CAST_LEAD[46] = 1; // .
CAST_LEAD[116] = 2; // t
CAST_LEAD[102] = 2; // f

const POW10 = [
  1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
  1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

export const POW10_F64 = new Float64Array(POW10);

const ASCII_DECODER = new TextDecoder("ascii");
const USE_SUBSTRING = typeof (globalThis as Record<string, unknown>).Bun !== "undefined";

function sliceStr(s: string, start: number, end: number): string {
  return USE_SUBSTRING ? s.substring(start, end) : s.slice(start, end);
}

function parseNumberFallbackString(
  str: string,
  start: number,
  end: number,
  c0: number
): number | undefined {
  let i = start;
  const negative = c0 === 45;
  if (negative || c0 === 43) i++;
  if (i >= end) return undefined;

  let intPart = 0;
  let digits = 0;
  let hasDot = false;
  let fracDigits = 0;

  while (i < end) {
    const ch = str.charCodeAt(i);
    if (ch >= 48 && ch <= 57) {
      intPart = intPart * 10 + (ch - 48);
      digits++;
      if (hasDot) fracDigits++;
      if (digits > 15) {
        return parseFloatValidatedString(str, start, end);
      }
      i++;
    } else if (ch === 46 && !hasDot) {
      hasDot = true;
      i++;
    } else if ((ch === 101 || ch === 69) && digits > 0) {
      const e1 = i + 1 < end ? str.charCodeAt(i + 1) : 0;
      if (e1 === 43 || e1 === 45 || (e1 >= 48 && e1 <= 57)) {
        return parseFloatValidatedString(str, start, end);
      }
      return undefined;
    } else {
      return undefined;
    }
  }

  if (digits === 0) return undefined;
  let val = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
  if (negative && val !== 0) val = -val;
  return val;
}

/**
 * Zero-allocation strict finite number parser over a string slice [start, end).
 * Rejects empty strings, whitespace, Infinity, NaN, and malformed syntax.
 */
export function parseNumberFromString(str: string, start: number, end: number): number | undefined {
  const len = end - start;
  if (len <= 0) return undefined;

  let i = start;
  let neg = false;
  let c0 = str.charCodeAt(i);
  if (c0 === 45) {
    if (len === 1) return undefined;
    neg = true;
    i++;
    c0 = str.charCodeAt(i);
  }
  const numStart = i;
  if (c0 >= 48 && c0 <= 57) {
    let acc = c0 - 48;
    for (i++; i < end; i++) {
      const ch = str.charCodeAt(i);
      const d = ch - 48;
      if (d >= 0 && d <= 9) {
        acc = acc * 10 + d;
      } else if (ch === 46) {
        const fracDigits = end - i - 1;
        for (i++; i < end; i++) {
          const fc = str.charCodeAt(i);
          const fd = fc - 48;
          if (fd >= 0 && fd <= 9) {
            acc = acc * 10 + fd;
          } else if (fc === 101 || fc === 69) {
            const e1 = i + 1 < end ? str.charCodeAt(i + 1) : 0;
            if (e1 === 43 || e1 === 45 || (e1 >= 48 && e1 <= 57)) {
              return parseFloatValidatedString(str, start, end);
            }
            return undefined;
          } else {
            return undefined;
          }
        }
        if (end - numStart > 16) return parseFloatValidatedString(str, start, end);
        const val = fracDigits > 0 ? acc / POW10_F64[fracDigits]! : acc;
        return neg && val !== 0 ? -val : val;
      } else if (ch === 101 || ch === 69) {
        const e1 = i + 1 < end ? str.charCodeAt(i + 1) : 0;
        if (e1 === 43 || e1 === 45 || (e1 >= 48 && e1 <= 57)) {
          return parseFloatValidatedString(str, start, end);
        }
        return undefined;
      } else {
        return undefined;
      }
    }
    if (end - numStart > 15) return parseFloatValidatedString(str, start, end);
    return neg && acc !== 0 ? -acc : acc;
  }

  return parseNumberFallbackString(str, start, end, str.charCodeAt(start));
}

function parseFloatValidatedString(str: string, start: number, end: number): number | undefined {
  // Validate remaining exponent/digits syntax strictly (no spaces, hex, Infinity, etc.)
  let i = start;
  const c0 = str.charCodeAt(i);
  if (c0 === 45 || c0 === 43) i++;

  let digits = 0;
  let hasDot = false;
  let hasExp = false;
  let expDigits = 0;

  while (i < end) {
    const ch = str.charCodeAt(i);
    if (ch >= 48 && ch <= 57) {
      if (hasExp) expDigits++;
      else digits++;
    } else if (ch === 46 && !hasDot && !hasExp) {
      hasDot = true;
    } else if ((ch === 101 || ch === 69) && !hasExp && digits > 0) {
      hasExp = true;
      if (i + 1 < end) {
        const next = str.charCodeAt(i + 1);
        if (next === 43 || next === 45) i++;
      }
    } else {
      return undefined;
    }
    i++;
  }

  if (digits === 0 || (hasExp && expDigits === 0)) return undefined;
  const num = Number(str.slice(start, end));
  if (!Number.isFinite(num)) return undefined;
  if (!hasDot && !hasExp && !Number.isSafeInteger(num)) return undefined;
  return num === 0 ? 0 : num;
}

function parseNumberFallbackBytes(
  bytes: Uint8Array,
  start: number,
  end: number,
  b0: number
): number | undefined {
  let i = start;
  const negative = b0 === 45;
  if (negative || b0 === 43) i++;
  if (i >= end) return undefined;

  let intPart = 0;
  let digits = 0;
  let hasDot = false;
  let fracDigits = 0;

  while (i < end) {
    const b = bytes[i]!;
    if (b >= 48 && b <= 57) {
      intPart = intPart * 10 + (b - 48);
      digits++;
      if (hasDot) fracDigits++;
      if (digits > 15) {
        return parseFloatValidatedBytes(bytes, start, end);
      }
      i++;
    } else if (b === 46 && !hasDot) {
      hasDot = true;
      i++;
    } else if ((b === 101 || b === 69) && digits > 0) {
      const e1 = i + 1 < end ? bytes[i + 1]! : 0;
      if (e1 === 43 || e1 === 45 || (e1 >= 48 && e1 <= 57)) {
        return parseFloatValidatedBytes(bytes, start, end);
      }
      return undefined;
    } else {
      return undefined;
    }
  }

  if (digits === 0) return undefined;
  let val = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
  if (negative && val !== 0) val = -val;
  return val;
}

/**
 * Zero-allocation strict finite number parser directly over Uint8Array bytes [start, end).
 */
export function parseNumberFromBytes(bytes: Uint8Array, start: number, end: number): number | undefined {
  const len = end - start;
  if (len <= 0) return undefined;

  let i = start;
  let neg = false;
  let b0 = bytes[i]!;
  if (b0 === 45) {
    if (len === 1) return undefined;
    neg = true;
    i++;
    b0 = bytes[i]!;
  }
  const numStart = i;
  if (b0 >= 48 && b0 <= 57) {
    let acc = b0 - 48;
    for (i++; i < end; i++) {
      const b = bytes[i]!;
      const d = b - 48;
      if (d >= 0 && d <= 9) {
        acc = acc * 10 + d;
      } else if (b === 46) {
        const fracDigits = end - i - 1;
        for (i++; i < end; i++) {
          const fb = bytes[i]!;
          const fd = fb - 48;
          if (fd >= 0 && fd <= 9) {
            acc = acc * 10 + fd;
          } else if (fb === 101 || fb === 69) {
            const e1 = i + 1 < end ? bytes[i + 1]! : 0;
            if (e1 === 43 || e1 === 45 || (e1 >= 48 && e1 <= 57)) {
              return parseFloatValidatedBytes(bytes, start, end);
            }
            return undefined;
          } else {
            return undefined;
          }
        }
        if (end - numStart > 16) return parseFloatValidatedBytes(bytes, start, end);
        const val = fracDigits > 0 ? acc / POW10_F64[fracDigits]! : acc;
        return neg && val !== 0 ? -val : val;
      } else if (b === 101 || b === 69) {
        const e1 = i + 1 < end ? bytes[i + 1]! : 0;
        if (e1 === 43 || e1 === 45 || (e1 >= 48 && e1 <= 57)) {
          return parseFloatValidatedBytes(bytes, start, end);
        }
        return undefined;
      } else {
        return undefined;
      }
    }
    if (end - numStart > 15) return parseFloatValidatedBytes(bytes, start, end);
    return neg && acc !== 0 ? -acc : acc;
  }

  return parseNumberFallbackBytes(bytes, start, end, bytes[start]!);
}

export function parseFloatValidatedBytes(bytes: Uint8Array, start: number, end: number): number | undefined {
  let i = start;
  const b0 = bytes[i]!;
  if (b0 === 45 || b0 === 43) i++;

  let digits = 0;
  let hasDot = false;
  let hasExp = false;
  let expDigits = 0;

  while (i < end) {
    const b = bytes[i]!;
    if (b >= 48 && b <= 57) {
      if (hasExp) expDigits++;
      else digits++;
    } else if (b === 46 && !hasDot && !hasExp) {
      hasDot = true;
    } else if ((b === 101 || b === 69) && !hasExp && digits > 0) {
      hasExp = true;
      if (i + 1 < end) {
        const next = bytes[i + 1]!;
        if (next === 43 || next === 45) i++;
      }
    } else {
      return undefined;
    }
    i++;
  }

  if (digits === 0 || (hasExp && expDigits === 0)) return undefined;
  const num = Number(ASCII_DECODER.decode(bytes.subarray(start, end)));
  if (!Number.isFinite(num)) return undefined;
  if (!hasDot && !hasExp && !Number.isSafeInteger(num)) return undefined;
  return num === 0 ? 0 : num;
}

export function parseBooleanFromString(str: string, start: number, end: number): boolean | undefined {
  const len = end - start;
  if (
    len === 4 &&
    str.charCodeAt(start) === 116 &&
    str.charCodeAt(start + 1) === 114 &&
    str.charCodeAt(start + 2) === 117 &&
    str.charCodeAt(start + 3) === 101
  ) {
    return true;
  }
  if (
    len === 5 &&
    str.charCodeAt(start) === 102 &&
    str.charCodeAt(start + 1) === 97 &&
    str.charCodeAt(start + 2) === 108 &&
    str.charCodeAt(start + 3) === 115 &&
    str.charCodeAt(start + 4) === 101
  ) {
    return false;
  }
  return undefined;
}

export function parseBooleanFromBytes(bytes: Uint8Array, start: number, end: number): boolean | undefined {
  const len = end - start;
  if (
    len === 4 &&
    bytes[start] === 116 &&
    bytes[start + 1] === 114 &&
    bytes[start + 2] === 117 &&
    bytes[start + 3] === 101
  ) {
    return true;
  }
  if (
    len === 5 &&
    bytes[start] === 102 &&
    bytes[start + 1] === 97 &&
    bytes[start + 2] === 108 &&
    bytes[start + 3] === 115 &&
    bytes[start + 4] === 101
  ) {
    return false;
  }
  return undefined;
}

export function castUnquotedString(str: string, start: number, end: number): CSVCell {
  if (start >= end) return "";
  const first = str.charCodeAt(start);
  if (first < 128) {
    const lead = CAST_LEAD[first]!;
    if (lead === 1) {
      const num = parseNumberFromString(str, start, end);
      if (num !== undefined) return num;
    } else if (lead === 2) {
      const bool = parseBooleanFromString(str, start, end);
      if (bool !== undefined) return bool;
    }
  }
  return sliceStr(str, start, end);
}

export function castUnquotedBytes(
  bytes: Uint8Array,
  start: number,
  end: number,
  decodeSlice: (bytes: Uint8Array, start: number, end: number) => string
): CSVCell {
  if (start >= end) return "";
  const lead = CAST_LEAD[bytes[start]!]!;
  if (lead === 1) {
    const num = parseNumberFromBytes(bytes, start, end);
    if (num !== undefined) return num;
  } else if (lead === 2) {
    const bool = parseBooleanFromBytes(bytes, start, end);
    if (bool !== undefined) return bool;
  }
  return decodeSlice(bytes, start, end);
}

export function inferValueKind(val: CSVCell): number {
  if (typeof val === "number") return COL_NUM;
  if (typeof val === "boolean") return COL_BOOL;
  if (val === "") return COL_UNKNOWN;
  return COL_STR;
}

export function mergeColumnKind(prev: number, next: number): number {
  if (next === COL_UNKNOWN) return prev;
  if (prev === COL_UNKNOWN) return next;
  return prev === next ? prev : COL_MIXED;
}

export type CompiledParseCastFn = (value: string) => unknown;

export function compileParseCasts(
  cast: CSVCastOption,
  deserialize: CSVDeserializeMap
): CompiledParseCastFn[] | null {
  if (!Array.isArray(cast)) return null;

  const compiled = new Array<CompiledParseCastFn>(cast.length);
  for (let i = 0; i < cast.length; i++) {
    const entry = cast[i];
    if (typeof entry === "function") {
      compiled[i] = entry as CompiledParseCastFn;
    } else if (typeof entry === "string") {
      const key = entry.toLowerCase();
      const fn = deserialize[key];
      if (typeof fn !== "function") {
        throw new Error(`Unknown cast type: ${entry}`);
      }
      compiled[i] = fn;
    } else {
      compiled[i] = DEFAULT_DESERIALIZE.string;
    }
  }
  return compiled;
}
