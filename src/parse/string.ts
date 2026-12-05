import {
  ColumnarCollector,
  createColumnProjection,
  createProjectedObjectRowBuilder,
  type ColumnProjection,
} from "./analytics";
import {
  CAST_LEAD,
  COL_BOOL,
  COL_NUM,
  COL_STR,
  POW10_F64,
  castUnquotedString,
  compileParseCasts,
  inferValueKind,
  mergeColumnKind,
  parseBooleanFromString,
  parseNumberFromString,
  type CompiledParseCastFn,
} from "./cast";
import {
  createObjectRowBuilder,
  createStringUnquotedCastChunkReader,
  createStringUnquotedCastRowReader,
  createStringUnquotedRawChunkReader,
  createStringUnquotedRawRowReader,
  type ObjectRowBuilder,
  type StringUnquotedCastRowReader,
  type StringUnquotedRawRowReader,
} from "./row-builder";
import type { CSVCell, CSVDeserializeMap, ResolvedParseOptions } from "../types";

const QUOTE_CHAR = '"';
const QUOTE_CODE = 34;
const SAMPLE_ROWS = 10;
const IS_BUN = typeof (globalThis as Record<string, unknown>).Bun !== "undefined";

function sliceStr(s: string, start: number, end: number): string {
  return IS_BUN ? s.substring(start, end) : s.slice(start, end);
}

// Inline charCodeAt scanning beats native indexOf on short <=8-char fields (iris, diamonds).
function hasShortFields(text: string, pos: number, cols: number): boolean {
  const len = text.length;
  while (pos < len && text.charCodeAt(pos) === 10) pos++;
  if (pos >= len) return false;
  const nl = text.indexOf("\n", pos);
  return (nl === -1 ? len : nl) - pos <= cols * 9;
}

function isBlankString(text: string): boolean {
  for (let i = 0, len = text.length; i < len; i++) {
    if (text.charCodeAt(i) > 32) return false;
  }
  return true;
}

function castCellByKind(
  str: string,
  start: number,
  end: number,
  colKind: number
): CSVCell {
  if (start >= end) return "";
  if (colKind === COL_NUM) {
    const num = parseNumberFromString(str, start, end);
    if (num !== undefined) return num;
    return castUnquotedString(str, start, end);
  }
  if (colKind === COL_BOOL) {
    const bool = parseBooleanFromString(str, start, end);
    if (bool !== undefined) return bool;
    return castUnquotedString(str, start, end);
  }
  if (colKind === COL_STR) {
    const first = str.charCodeAt(start);
    if (first >= 128 || CAST_LEAD[first] === 0) return sliceStr(str, start, end);
  }
  return castUnquotedString(str, start, end);
}

function unescapeQuoted(str: string, contentStart: number, contentEnd: number, hasEscaped: boolean): string {
  const raw = sliceStr(str, contentStart, contentEnd);
  return hasEscaped ? raw.replace(/""/g, '"') : raw;
}

// The JIT consumes runs of regular LF rows. Sampling, jagged rows and shapes
// that cannot compile all use the same scalar reader.
function parseUnquotedLF(
  text: string,
  startPos: number,
  delim: string,
  castBool: boolean,
  casts: CompiledParseCastFn[] | null,
  headers: readonly string[] | null,
  rowBuilder: ObjectRowBuilder | null,
  scratch: unknown[] | null,
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  const delimCode = delim.charCodeAt(0);
  let width = headers?.length ?? 0;
  let kinds = new Int32Array(width);
  const newlineAsField = delimCode === 10 && (castBool || casts !== null);
  // Array inputs infer their width from the first record before sampling.
  let sampled = headers === null && width === 0 ? -1 : 0;
  let pos = startPos;

  const readRow = () => {
    const values = scratch ?? new Array(width);
    let col = 0;
    let start = pos;
    for (;; pos++) {
      const ch = text.charCodeAt(pos);
      if (pos < len && ch !== delimCode && ch !== 10) continue;
      if (headers === null || col < width) {
        if (castBool) {
          values[col] = castUnquotedString(text, start, pos);
        } else {
          const raw = sliceStr(text, start, pos);
          values[col] = casts !== null && col < casts.length ? casts[col]!(raw) : raw;
        }
      }
      col++;
      if (pos === len || (ch === 10 && !newlineAsField)) break;
      start = pos + 1;
    }
    pos++;
    if (headers === null) {
      if (width === 0) width = col;
      values.length = col;
    } else {
      while (col < width) values[col++] = undefined;
    }
    if (castBool && sampled < SAMPLE_ROWS) {
      if (sampled >= 0) {
        const count = headers === null ? col : Math.min(col, width);
        if (kinds.length < count) {
          const grown = new Int32Array(count);
          grown.set(kinds);
          kinds = grown;
        }
        for (let i = 0; i < count; i++) {
          if (values[i] !== undefined) {
            kinds[i] = mergeColumnKind(kinds[i]!, inferValueKind(values[i] as CSVCell));
          }
        }
      }
      sampled++;
    }
    const row = rowBuilder === null ? values : rowBuilder(values);
    if (out !== null) out.push(row);
    else callback!(row, rowIndex++);
  };

  while (pos < len && ((castBool && sampled < SAMPLE_ROWS) || (headers === null && width === 0))) {
    if (text.charCodeAt(pos) === 10) pos++;
    else readRow();
  }
  if (pos >= len) return out ?? undefined;

  const shape = headers ?? width;
  let rawReader: ReturnType<typeof createStringUnquotedRawChunkReader> = null;
  let castReader: ReturnType<typeof createStringUnquotedCastChunkReader> = null;
  if (casts === null) {
    if (castBool) {
      if (headers === null) {
        if ((delimCode === 44 || delimCode === 9) && pos - startPos >= sampled * kinds.length * 10) {
          return parseLongUnquotedCastArrays(text, pos, delimCode, width, out, rowIndex, callback);
        }
        if (kinds.length > 0 && kinds.every((kind) => kind === COL_NUM)) {
          return parseNumericArrays(text, pos, delimCode, width, out, rowIndex, callback);
        }
      }
      const rows = sampled + (headers === null ? 1 : 0);
      castReader = createStringUnquotedCastChunkReader(shape, kinds, out !== null, pos - startPos <= rows * width * 9);
    } else {
      rawReader = createStringUnquotedRawChunkReader(shape, out !== null, hasShortFields(text, pos, width));
    }
  }

  const cursor = [pos, rowIndex];
  while (pos < len) {
    if (rawReader !== null || castReader !== null) {
      cursor[0] = pos;
      cursor[1] = rowIndex;
      if (rawReader !== null) rawReader(text, delim, cursor, out, callback);
      else castReader!(text, delim, cursor, out, callback, parseNumberFromString, parseBooleanFromString, CAST_LEAD, POW10_F64);
      pos = cursor[0]!;
      rowIndex = cursor[1]!;
      if (pos >= len) break;
    }
    if (text.charCodeAt(pos) === 10) pos++;
    else readRow();
  }
  return out ?? undefined;
}

function parseNumericArrays(
  text: string,
  startPos: number,
  delimCode: number,
  colCount: number,
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  let pos = startPos;
  while (pos < len) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    const row = new Array<CSVCell>(colCount);
    let cs = pos;
    let c = 0;
    let intPart = 0;
    let digits = 0;
    let hasDot = false;
    let fracDigits = 0;
    let neg = false;
    let ok = true;
    for (let i = pos;; i++) {
      const ch = text.charCodeAt(i);
      if (ch === delimCode || ch === 10 || i === len) {
        if (i === cs) {
          row[c++] = "";
        } else if (ok && digits > 0) {
          const value = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
          row[c++] = neg && value !== 0 ? -value : value;
        } else {
          row[c++] = castUnquotedString(text, cs, i);
        }
        if (ch !== delimCode) {
          if (c < colCount) row.length = c;
          pos = i + 1;
          break;
        }
        cs = i + 1;
        intPart = 0;
        digits = 0;
        hasDot = false;
        fracDigits = 0;
        neg = false;
        ok = true;
      } else if (ok) {
        if (ch >= 48 && ch <= 57) {
          intPart = intPart * 10 + (ch - 48);
          digits++;
          if (hasDot) fracDigits++;
          if (digits > 15) ok = false;
        } else if (ch === 46 && !hasDot) {
          hasDot = true;
        } else if (i === cs && ch === 45) {
          neg = true;
        } else {
          ok = false;
        }
      }
    }
    if (out !== null) out.push(row);
    else callback!(row, rowIndex++);
  }
  return out ?? undefined;
}

// Native delimiter searches amortize their call cost on long fields.
function parseLongUnquotedCastArrays(
  text: string,
  startPos: number,
  delimCode: number,
  initialWidth: number,
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  let colCount = initialWidth;
  const delimiter = String.fromCharCode(delimCode);
  let pos = startPos;
  let separator = text.indexOf(delimiter, pos);
  while (pos < len) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    const lf = text.indexOf("\n", pos);
    const end = lf < 0 ? len : lf;
    const row = new Array<CSVCell>(colCount);
    let col = 0;
    while (separator >= 0 && separator < end) {
      row[col++] = castUnquotedString(text, pos, separator);
      pos = separator + 1;
      separator = text.indexOf(delimiter, pos);
    }
    row[col++] = castUnquotedString(text, pos, end);
    if (col < colCount) row.length = col;
    colCount = col;
    if (out !== null) out.push(row);
    else callback!(row, rowIndex++);
    pos = end + 1;
  }
  return out ?? undefined;
}

// Cache each spelling independently. A missing or distant CR or LF is
// otherwise searched for again from every row in the chunk.
function nextSeparatorOffset(text: string, separator: string, pos: number): number {
  const offset = text.indexOf(separator, pos);
  return offset === -1 ? text.length : offset;
}

export interface StringStreamState {
  out: unknown[] | null;
  needHeader: boolean;
  headers: string[] | null;
  rowBuilder: ObjectRowBuilder | null;
  rawReader: StringUnquotedRawRowReader | null;
  castReader: StringUnquotedCastRowReader | null;
  colKinds: Int32Array | null;
  sampleCount: number;
  scratchValues: unknown[] | null;
  headerLen: number;
  rowIndex: number;
  cb: ((row: unknown, index: number) => void) | undefined;
  requestedColumns: readonly string[] | null;
  projection: ColumnProjection | null;
}

export function createStringStreamState(
  options: ResolvedParseOptions,
  callback?: (row: unknown, index: number) => void
): StringStreamState {
  const hasHeader = options.header === true || Array.isArray(options.header);
  const initialHeaders = Array.isArray(options.header) ? options.header.slice() : null;
  const requestedColumns = hasHeader && options.columns !== undefined ? options.columns : null;
  const projection =
    initialHeaders !== null && requestedColumns !== null
      ? createColumnProjection(initialHeaders, requestedColumns)
      : null;
  const rowBuilder =
    initialHeaders !== null
      ? projection !== null
        ? createProjectedObjectRowBuilder(projection)
        : createObjectRowBuilder(initialHeaders)
      : null;
  const rawReader =
    initialHeaders !== null && projection === null
      ? createStringUnquotedRawRowReader(initialHeaders)
      : null;
  const headerLen = initialHeaders ? initialHeaders.length : 0;
  const scratchValues = initialHeaders ? new Array(headerLen) : null;

  const state: StringStreamState = {
    out: callback ? null : [],
    needHeader: hasHeader && initialHeaders === null,
    headers: initialHeaders,
    rowBuilder,
    rawReader,
    castReader: null,
    colKinds: headerLen > 0 ? new Int32Array(headerLen) : null,
    sampleCount: 0,
    scratchValues,
    headerLen,
    rowIndex: 0,
    cb: undefined,
    requestedColumns,
    projection,
  };
  if (callback) {
    state.cb = (rec: unknown) => callback(rec, state.rowIndex++);
  }
  return state;
}

function parseUnquotedStandard(
  text: string,
  delim: string,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  callback: ((row: unknown, index: number) => void) | undefined,
  streamState?: StringStreamState
): unknown {
  const len = text.length;
  const out = streamState?.out ?? (callback ? null : []);
  let headers = streamState?.headers ?? (initialHeaders ? initialHeaders.slice() : null);
  let rowBuilder = streamState?.rowBuilder ?? (headers ? createObjectRowBuilder(headers) : null);
  let scratchValues = streamState?.scratchValues ?? (headers ? new Array(headers.length) : null);
  let pos = 0;
  const hasCR = text.includes("\r");

  if (hasHeader && rowBuilder === null) {
    while (pos < len) {
      const lf = nextSeparatorOffset(text, "\n", pos);
      const lineEnd = hasCR ? Math.min(lf, nextSeparatorOffset(text, "\r", pos)) : lf;
      const nextPos = lineEnd + (text.charCodeAt(lineEnd) === 13 && text.charCodeAt(lineEnd + 1) === 10 ? 2 : 1);
      if (lineEnd === pos) {
        pos = nextPos;
        continue;
      }
      const hdrs = text.slice(pos, lineEnd).split(delim);
      headers = hdrs;
      rowBuilder = createObjectRowBuilder(hdrs);
      scratchValues = new Array(hdrs.length);
      if (streamState !== undefined) {
        streamState.headers = hdrs;
        streamState.rowBuilder = rowBuilder;
        streamState.scratchValues = scratchValues;
        streamState.headerLen = hdrs.length;
        streamState.needHeader = false;
      }
      pos = nextPos;
      break;
    }
    if (pos >= len) {
      return out ?? undefined;
    }
  }

  if (!hasCR) {
    return parseUnquotedLF(text, pos, delim, castBool, compiledCasts, headers, rowBuilder,
      scratchValues, out, 0, callback);
  }

  return parseGeneral(
    text.slice(pos), delim, "\r", true, false, headers, castBool, compiledCasts,
    null, null, callback, streamState
  );
}

// Most quoted records fit on one physical line and contain no escaped quotes.
// Leave the position with the caller so it can retry more complex records.
function readRawQuotedLine(
  text: string,
  delim: string,
  pos: number,
  lineEnd: number,
  values: unknown[],
  headerLen: number
): boolean {
  for (let col = 0; col < headerLen; col++) {
    let start = pos;
    let end: number;
    if (text.charCodeAt(start) === QUOTE_CODE) {
      start++;
      end = text.indexOf(QUOTE_CHAR, start);
      if (end < 0 || end >= lineEnd) return false;
      pos = end + 1;
      if (pos < lineEnd && text.charCodeAt(pos) !== delim.charCodeAt(0)) return false;
    } else {
      end = text.indexOf(delim, start);
      if (end < 0 || end >= lineEnd) end = lineEnd;
      pos = end;
    }
    values[col] = sliceStr(text, start, end);
    if (pos === lineEnd) return col + 1 === headerLen;
    pos++;
  }
  // An extra column may open a quoted field that crosses this physical line.
  return false;
}

function readCastedQuotedLine(
  text: string,
  delim: string,
  pos: number,
  lineEnd: number,
  values: unknown[],
  headerLen: number,
  kinds: Int32Array
): boolean {
  for (let col = 0; col < headerLen; col++) {
    let start = pos;
    let end: number;
    if (text.charCodeAt(start) === QUOTE_CODE) {
      start++;
      end = text.indexOf(QUOTE_CHAR, start);
      if (end < 0 || end >= lineEnd) return false;
      pos = end + 1;
      if (pos < lineEnd && text.charCodeAt(pos) !== delim.charCodeAt(0)) return false;
      values[col] = sliceStr(text, start, end);
    } else {
      end = text.indexOf(delim, start);
      if (end < 0 || end >= lineEnd) end = lineEnd;
      pos = end;
      values[col] = castCellByKind(text, start, end, kinds[col]!);
    }
    if (pos === lineEnd) return col + 1 === headerLen;
    pos++;
  }
  // An extra column may open a quoted field that crosses this physical line.
  return false;
}

function readRegularRows(
  text: string, delim: string, cursor: number[], cr: number, lf: number,
  unquotedReader: StringUnquotedRawRowReader | null, rowBuilder: ObjectRowBuilder, values: unknown[],
  out: unknown[] | null, callback?: (row: unknown, index: number) => void, kinds?: Int32Array
): void {
  const len = text.length;
  let pos = cursor[0]!;
  let rowIndex = cursor[1]!;
  if (cr === len) {
    while (pos < len) {
      if (text.charCodeAt(pos) === 10) {
        pos++;
        continue;
      }
      const nl = text.indexOf("\n", pos);
      const lineEnd = nl === -1 ? len : nl;
      if (!readRawQuotedLine(text, delim, pos, lineEnd, values, values.length)) break;
      const row = rowBuilder(values);
      if (out !== null) out.push(row);
      else callback!(row, rowIndex++);
      pos = nl === -1 ? len : nl + 1;
    }
  } else {
    let quote = nextSeparatorOffset(text, QUOTE_CHAR, pos);
    // RegExp.test finds either boundary without allocating a match. Bun's raw
    // reader is faster when indexOf tracks the two offsets independently.
    const breaks = IS_BUN && !kinds ? null : /[\r\n]/g;
    while (pos < len) {
      let end: number;
      if (breaks) {
        breaks.lastIndex = pos;
        end = breaks.test(text) ? breaks.lastIndex - 1 : len;
      } else {
        if (cr < pos) cr = nextSeparatorOffset(text, "\r", pos);
        if (lf < pos) lf = nextSeparatorOffset(text, "\n", pos);
        end = Math.min(lf, cr);
      }
      if (end > pos) {
        if (quote < pos) quote = nextSeparatorOffset(text, QUOTE_CHAR, pos);
        let row;
        if (quote >= end && unquotedReader !== null) {
          row = unquotedReader(text, delim, pos, end);
          if (row === null) break;
        } else {
          const simple = kinds ? readCastedQuotedLine(text, delim, pos, end, values, values.length, kinds)
            : readRawQuotedLine(text, delim, pos, end, values, values.length);
          if (!simple) break;
          row = rowBuilder(values);
        }
        if (out !== null) out.push(row);
        else callback!(row, rowIndex++);
      }
      pos = end + (text.charCodeAt(end) === 13 && text.charCodeAt(end + 1) === 10 ? 2 : 1);
    }
  }
  cursor[0] = pos;
  cursor[1] = rowIndex;
}

// Number parsing and delimiter detection share one scan for short numeric
// cells. Retry with the general parser if a row is jagged or needs unescaping.
function readQuotedCastLF(
  text: string,
  pos: number,
  delimiter: number,
  values: unknown[]
): number {
  const len = text.length;
  for (let col = 0; col < values.length; col++) {
    const start = pos;
    const first = text.charCodeAt(pos);
    if (first === QUOTE_CODE) {
      const end = text.indexOf(QUOTE_CHAR, pos + 1);
      if (end < 0) return -1;
      values[col] = sliceStr(text, pos + 1, end);
      pos = end + 1;
    } else if (first >= 48 && first <= 57 && first !== delimiter) {
      let value = first - 48;
      let digits = 1;
      let dot = -1;
      let simple = true;
      while (++pos < len) {
        const ch = text.charCodeAt(pos);
        if (ch === delimiter || ch === 10) break;
        if (ch >= 48 && ch <= 57) {
          value = value * 10 + (ch - 48);
          digits++;
        } else if (ch === 46 && dot < 0) {
          dot = pos;
        } else {
          simple = false;
        }
      }
      values[col] = simple && digits <= 15
        ? dot < 0 ? value : value / POW10_F64[pos - dot - 1]!
        : castUnquotedString(text, start, pos);
    } else {
      while (pos < len) {
        const ch = text.charCodeAt(pos);
        if (ch === delimiter || ch === 10) break;
        pos++;
      }
      values[col] = castUnquotedString(text, start, pos);
    }
    const separator = text.charCodeAt(pos);
    if (col + 1 === values.length) return pos === len || separator === 10 ? pos + 1 : -1;
    if (separator !== delimiter) return -1;
    pos++;
  }
  return -1;
}

function parseGeneral(
  text: string,
  delim: string,
  lineDelimiter: string,
  standardNewline: boolean,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  requestedColumns: readonly string[] | null,
  columnar: ColumnarCollector | null,
  callback?: (row: unknown, index: number) => void,
  streamState?: StringStreamState
): unknown {
  const len = text.length;
  const delimLen = delim.length;
  const delim0 = delim.charCodeAt(0);
  const nlLen = lineDelimiter.length;
  const nl0 = lineDelimiter.charCodeAt(0);
  const out: unknown[] | null =
    streamState !== undefined ? streamState.out : callback || columnar !== null ? null : [];

  let headers: string[] | null = streamState?.headers ?? (initialHeaders ? initialHeaders.slice() : null);
  let projection: ColumnProjection | null =
    streamState?.projection ??
    (headers !== null && requestedColumns !== null
      ? createColumnProjection(headers, requestedColumns)
      : null);
  let keepMask: Uint8Array | null = projection !== null ? projection.keepMask : null;
  let maxKeep: number = projection !== null ? projection.maxSourceIndex : -1;
  let rowBuilder: ObjectRowBuilder | null =
    streamState?.rowBuilder ??
    (headers !== null
      ? projection !== null
        ? createProjectedObjectRowBuilder(projection)
        : createObjectRowBuilder(headers)
      : null);
  let headerLen = streamState?.headerLen ?? (headers ? headers.length : 0);
  let scratchValues: unknown[] | null =
    streamState?.scratchValues ?? (headerLen > 0 ? new Array(headerLen) : null);
  let needHeader = streamState !== undefined ? streamState.needHeader : hasHeader && headers === null;
  let colKinds: Int32Array | null = streamState?.colKinds ?? (headerLen > 0 ? new Int32Array(headerLen) : null);
  let sampleCount = streamState?.sampleCount ?? 0;

  if (columnar !== null && headers !== null) {
    columnar.initHeaders(headers, projection);
  }

  let pos = 0;
  let rowIndex = 0;
  let cr = standardNewline ? nextSeparatorOffset(text, "\r", 0) : len;
  let lf = len;
  if (cr < len) lf = nextSeparatorOffset(text, "\n", 0);
  let nextQuote = text.indexOf(QUOTE_CHAR, 0);
  let nextDelimiter = -1;

  const standardRows = standardNewline && delimLen === 1;
  const ordinaryRows = standardRows && columnar === null && requestedColumns === null;
  const syntaxDelimiter = delim0 === QUOTE_CODE || delim0 === 10 || delim0 === 13;
  const crSyntax = ordinaryRows && cr < len && syntaxDelimiter;
  const lfSyntax = ordinaryRows && cr === len && syntaxDelimiter && nextQuote >= 0;
  let truncateUnquoted = ordinaryRows && nextQuote < 0 && headers !== null;
  let trySimpleQuotes = ordinaryRows && compiledCasts === null && !syntaxDelimiter;
  let rawReader: StringUnquotedRawRowReader | null | undefined = streamState?.rawReader ?? undefined;
  let castReader: StringUnquotedCastRowReader | null | undefined = streamState?.castReader ?? undefined;

  while (pos < len) {
    if (standardNewline) {
      const ch = text.charCodeAt(pos);
      if (ch === 10) {
        pos++;
        continue;
      }
      if (ch === 13) {
        pos += pos + 1 < len && text.charCodeAt(pos + 1) === 10 ? 2 : 1;
        continue;
      }
    } else if (text.charCodeAt(pos) === nl0 && text.startsWith(lineDelimiter, pos)) {
      pos += nlLen;
      continue;
    }

    if (nextQuote !== -1 && nextQuote < pos) {
      nextQuote = text.indexOf(QUOTE_CHAR, pos);
    }

    let lineEnd = -1;
    let nextPos = -1;
    // Fast path for quote-free standard-newline single-char-delimiter rows
    if (standardRows && (!needHeader || crSyntax) && !lfSyntax) {
      if (cr === len) {
        lineEnd = nextSeparatorOffset(text, "\n", pos);
      } else {
        if (cr < pos) cr = nextSeparatorOffset(text, "\r", pos);
        if (lf < pos) lf = nextSeparatorOffset(text, "\n", pos);
        lineEnd = Math.min(cr, lf);
      }
      nextPos = lineEnd + (text.charCodeAt(lineEnd) === 13 && text.charCodeAt(lineEnd + 1) === 10 ? 2 : 1);

      if (trySimpleQuotes && headerLen > 1 && rowBuilder !== null && nextQuote !== -1 && nextQuote < lineEnd) {
        // Batch regular rows and retry the first jagged or escaped record with
        // the general scanner at its original position.
        if (!castBool) {
          const cursor = [pos, rowIndex];
          if (cr < len && rawReader === undefined) rawReader = createStringUnquotedRawRowReader(headers!);
          readRegularRows(text, delim, cursor, cr, lf, rawReader ?? null, rowBuilder, scratchValues!, out, callback);
          pos = cursor[0]!;
          rowIndex = cursor[1]!;
          trySimpleQuotes = false;
          continue;
        }
        if (cr === len) {
          while (pos < len) {
            if (text.charCodeAt(pos) === 10) {
              pos++;
              continue;
            }
            const next = readQuotedCastLF(text, pos, delim0, scratchValues!);
            if (next < 0) break;
            const row = rowBuilder(scratchValues!);
            if (out !== null) out.push(row);
            else callback!(row, rowIndex++);
            pos = next;
          }
          trySimpleQuotes = false;
          continue;
        }
        if (sampleCount >= SAMPLE_ROWS && colKinds !== null) {
          if (castReader === undefined) castReader = createStringUnquotedCastRowReader(headers!, colKinds);
          // Keep regular CR records in one loop. Switching back to the general
          // parser between quoted rows can double V8's first-pass nursery.
          const unquoted: StringUnquotedRawRowReader | null = castReader ?
            (source, separator, start, end) => castReader!(
              source, separator, start, end, parseNumberFromString, parseBooleanFromString, CAST_LEAD
            ) : null;
          const cursor = [pos, rowIndex];
          readRegularRows(text, delim, cursor, cr, lf, unquoted, rowBuilder, scratchValues!, out, callback, colKinds);
          pos = cursor[0]!;
          rowIndex = cursor[1]!;
          trySimpleQuotes = false;
          continue;
        }
      }
      if (!needHeader && (nextQuote === -1 || nextQuote >= lineEnd)) {
        if (ordinaryRows && headers !== null && compiledCasts === null) {
          let record;
          if (!castBool) {
            if (rawReader === undefined) {
              rawReader = createStringUnquotedRawRowReader(headers);
              if (streamState) streamState.rawReader = rawReader;
            }
            record = rawReader?.(text, delim, pos, lineEnd);
          } else if (sampleCount >= SAMPLE_ROWS && colKinds !== null) {
            if (castReader === undefined) {
              castReader = createStringUnquotedCastRowReader(headers, colKinds);
              if (streamState) streamState.castReader = castReader;
            }
            record = castReader?.(text, delim, pos, lineEnd, parseNumberFromString, parseBooleanFromString, CAST_LEAD);
          }
          if (record != null) {
            if (out !== null) out.push(record);
            else callback!(record, rowIndex++);
            pos = nextPos;
            continue;
          }
        }

        const vals = scratchValues ?? [];
        let col = 0;
        let cur = pos;
        const stopAfter = keepMask !== null ? maxKeep : truncateUnquoted ? headerLen - 1 : -1;

        if ((keepMask !== null || truncateUnquoted) && stopAfter < 0) {
          // Projection requests 0 existing columns (e.g. columns: [] or all missing)
          col = 0;
        } else {
          while (true) {
            if (nextDelimiter < cur) nextDelimiter = nextSeparatorOffset(text, delim, cur);
            const isLast = nextDelimiter >= lineEnd;
            const cellEnd = isLast ? lineEnd : nextDelimiter;

            if (keepMask === null || (col < keepMask.length && keepMask[col] === 1)) {
              let val: unknown;
              if (compiledCasts !== null) {
                const raw = cur < cellEnd ? text.slice(cur, cellEnd) : "";
                val = col < compiledCasts.length ? compiledCasts[col]!(raw) : raw;
              } else if (castBool) {
                if (cur >= cellEnd) {
                  val = "";
                } else if (sampleCount >= SAMPLE_ROWS && colKinds !== null && col < colKinds.length) {
                  val = castCellByKind(text, cur, cellEnd, colKinds[col]!);
                } else {
                  val = castUnquotedString(text, cur, cellEnd);
                }
              } else {
                val = cur < cellEnd ? text.slice(cur, cellEnd) : "";
              }
              vals[col] = val;
            }
            col++;
            if (isLast || (stopAfter >= 0 && col > stopAfter)) break;
            cur = nextDelimiter + 1;
          }
        }

        if (castBool && compiledCasts === null && sampleCount < SAMPLE_ROWS && colKinds !== null) {
          const lim = col < colKinds.length ? col : colKinds.length;
          for (let ci = 0; ci < lim; ci++) {
            if (keepMask === null || keepMask[ci] === 1) {
              colKinds[ci] = mergeColumnKind(colKinds[ci]!, inferValueKind(vals[ci] as CSVCell));
            }
          }
          sampleCount++;
          if (streamState !== undefined) streamState.sampleCount = sampleCount;
        }

        if (columnar !== null) {
          columnar.pushRow(vals, col);
        } else if (rowBuilder !== null) {
          while (col < headerLen) vals[col++] = undefined;
          const obj = rowBuilder(vals);
          if (out !== null) out.push(obj);
          else callback!(obj, rowIndex++);
        } else {
          const arr = vals.slice(0, col);
          if (out !== null) out.push(arr);
          else callback!(arr, rowIndex++);
        }
        pos = nextPos;
        continue;
      }
    }

    if (syntaxDelimiter && !crSyntax) lineEnd = -1;

    // General quoted/header/custom-delimiter row path
    const useScratch = (rowBuilder !== null || columnar !== null) && !needHeader && scratchValues !== null;
    const vals = useScratch ? scratchValues! : null;
    const row: unknown[] | null = useScratch ? null : [];
    let col = 0;

    while (true) {
      let hitEOL = false;
      let hitEOF = false;
      const keep = needHeader || keepMask === null || (col < keepMask.length && keepMask[col] === 1);
      let cellValue: unknown = undefined;

      const quoted = text.charCodeAt(pos) === QUOTE_CODE;
      const start = quoted ? ++pos : pos;
      let contentEnd = start;
      let escaped = false;
      if (quoted) {
        for (;;) {
          const quote = text.indexOf(QUOTE_CHAR, pos);
          if (quote < 0) {
            contentEnd = pos = len;
            break;
          }
          if (text.charCodeAt(quote + 1) !== QUOTE_CODE) {
            contentEnd = quote;
            pos = quote + 1;
            break;
          }
          escaped = true;
          pos = quote + 2;
        }
      }

      // For quoted cells, any characters between the closing quote and the
      // separator belong to the value. Both cell types end at the same tokens.
      const tailStart = pos;
      let cellEnd = len;
      if (!quoted && pos <= lineEnd) {
        if (nextDelimiter < pos) nextDelimiter = nextSeparatorOffset(text, delim, pos);
        if (nextDelimiter < lineEnd) {
          cellEnd = nextDelimiter;
          pos = nextDelimiter + 1;
        } else {
          cellEnd = lineEnd;
          pos = nextPos;
          hitEOL = true;
        }
      } else {
        while (pos < len) {
          const ch = text.charCodeAt(pos);
          if (ch === delim0 && (delimLen === 1 || text.startsWith(delim, pos))) {
            cellEnd = pos;
            pos += delimLen;
            break;
          }
          if (standardNewline ? ch === 10 || ch === 13 : ch === nl0 && text.startsWith(lineDelimiter, pos)) {
            cellEnd = pos;
            pos += standardNewline ? (ch === 13 && text.charCodeAt(pos + 1) === 10 ? 2 : 1) : nlLen;
            hitEOL = true;
            break;
          }
          pos++;
        }
        hitEOF = cellEnd === len;
      }

      if (quoted && crSyntax && !hitEOL && !hitEOF && pos > lineEnd) {
        if (cr < pos) cr = nextSeparatorOffset(text, "\r", pos);
        if (lf < pos) lf = nextSeparatorOffset(text, "\n", pos);
        lineEnd = Math.min(cr, lf);
        nextPos = lineEnd + (text.charCodeAt(lineEnd) === 13 && text.charCodeAt(lineEnd + 1) === 10 ? 2 : 1);
      }

      if (keep) {
        if (!quoted && !needHeader && castBool) {
          cellValue = sampleCount >= SAMPLE_ROWS && colKinds !== null && col < colKinds.length
            ? castCellByKind(text, start, cellEnd, colKinds[col]!)
            : castUnquotedString(text, start, cellEnd);
        } else {
          let raw = quoted ? unescapeQuoted(text, start, contentEnd, escaped) : sliceStr(text, start, cellEnd);
          if (quoted && tailStart < cellEnd) raw += text.slice(tailStart, cellEnd);
          cellValue = !needHeader && compiledCasts !== null && col < compiledCasts.length ? compiledCasts[col]!(raw) : raw;
        }
      }

      if (vals !== null) {
        if (col < headerLen) vals[col] = cellValue;
      } else {
        row!.push(cellValue);
      }
      col++;

      if (hitEOL || hitEOF) break;

      if (keepMask !== null && col > maxKeep && pos <= lineEnd &&
          columnar === null && compiledCasts === null) {
        // Past the last requested field, a closed or literal final quote
        // proves that the next physical break also ends this record.
        const lastQuote = text.lastIndexOf(QUOTE_CHAR, lineEnd - 1);
        const prev = text.charCodeAt(lastQuote - 1);
        if (lastQuote < pos || (lastQuote > pos && prev !== delim0 && prev !== QUOTE_CODE && prev !== 10 && prev !== 13)) {
          pos = nextPos;
          break;
        }
      }

      if (pos === len) {
        let trailing: unknown = "";
        if (!needHeader && compiledCasts !== null && col < compiledCasts.length) {
          trailing = compiledCasts[col]!("");
        }
        if (vals !== null) {
          if (col < headerLen) vals[col] = trailing;
        } else {
          row!.push(trailing);
        }
        col++;
        break;
      }
    }

    if (needHeader) {
      const hdrs = row as string[];
      headers = hdrs;
      headerLen = hdrs.length;
      if (requestedColumns !== null) {
        projection = createColumnProjection(hdrs, requestedColumns);
        keepMask = projection.keepMask;
        maxKeep = projection.maxSourceIndex;
        rowBuilder = createProjectedObjectRowBuilder(projection);
      } else {
        rowBuilder = createObjectRowBuilder(hdrs);
      }
      if (columnar !== null) {
        columnar.initHeaders(hdrs, projection);
      }
      scratchValues = new Array(headerLen);
      colKinds = new Int32Array(headerLen);
      needHeader = false;
      if (streamState !== undefined) {
        streamState.headers = hdrs;
        streamState.projection = projection;
        streamState.rowBuilder = rowBuilder;
        streamState.colKinds = colKinds;
        streamState.scratchValues = scratchValues;
        streamState.headerLen = headerLen;
        streamState.needHeader = false;
      }
      if (ordinaryRows && pos < len && text.indexOf(QUOTE_CHAR, pos) === -1) {
        if (text.indexOf("\r", pos) < 0) {
          return parseUnquotedLF(text, pos, delim, castBool, compiledCasts, headers, rowBuilder,
            scratchValues, out, rowIndex, callback);
        }
        truncateUnquoted = true;
      }
      continue;
    }

    const rowData = vals !== null ? vals : row!;
    if (castBool && compiledCasts === null && sampleCount < SAMPLE_ROWS && colKinds !== null) {
      const lim = col < colKinds.length ? col : colKinds.length;
      for (let ci = 0; ci < lim; ci++) {
        if (keepMask === null || keepMask[ci] === 1) {
          colKinds[ci] = mergeColumnKind(colKinds[ci]!, inferValueKind(rowData[ci] as CSVCell));
        }
      }
      sampleCount++;
      if (streamState !== undefined) streamState.sampleCount = sampleCount;
    }

    if (columnar !== null) {
      columnar.pushRow(rowData, col);
    } else if (rowBuilder !== null) {
      while (col < headerLen) rowData[col++] = undefined;
      const obj = rowBuilder(rowData);
      if (out !== null) out.push(obj);
      else callback!(obj, rowIndex++);
    } else {
      if (out !== null) out.push(rowData);
      else callback!(rowData, rowIndex++);
      if (ordinaryRows && rowIndex === 1 && pos < len && text.indexOf(QUOTE_CHAR, pos) < 0 && text.indexOf("\r", pos) < 0) {
        return parseUnquotedLF(text, pos, delim, castBool, compiledCasts, null, null, null, out, rowIndex, callback);
      }
    }
  }

  return columnar !== null ? columnar.finish() : (out ?? undefined);
}

export function parseStringChunk(
  text: string,
  options: ResolvedParseOptions,
  deserialize: CSVDeserializeMap,
  streamState: StringStreamState
): void {
  if (text.length > 0) parseString(text, options, deserialize, streamState.cb, streamState);
}

export function parseString(
  rawText: string,
  options: ResolvedParseOptions,
  deserialize: CSVDeserializeMap,
  callback?: (row: unknown, index: number) => void,
  state?: StringStreamState
): unknown {
  const text = !state && rawText.charCodeAt(0) === 0xfeff ? rawText.slice(1) : rawText;

  const hasHeader = state?.needHeader ?? (options.header === true || Array.isArray(options.header));
  const initialHeaders = !state && Array.isArray(options.header) ? options.header : null;
  const requestedColumns = state ? state.requestedColumns : hasHeader ? options.columns ?? null : null;
  const isColumnar = !state && !callback && options.layout === "columns";

  if (!state && isBlankString(text)) {
    if (callback) return undefined;
    if (isColumnar) {
      if (hasHeader) {
        const col = new ColumnarCollector(true, options.cast !== false);
        if (initialHeaders !== null) {
          const proj = requestedColumns !== null ? createColumnProjection(initialHeaders, requestedColumns) : null;
          col.initHeaders(initialHeaders, proj);
        }
        return col.finish();
      }
      return [];
    }
    return [];
  }

  const compiledCasts = compileParseCasts(options.cast, deserialize);
  const castBool = options.cast !== false && compiledCasts === null;
  const delim = options.cellDelimiter;
  const nl = options.lineDelimiter;
  const standardNewline = nl === "\r\n" || nl === "\n" || nl === "\r";

  if (!isColumnar && requestedColumns === null && standardNewline && delim.length === 1 && !text.includes(QUOTE_CHAR)) {
    return parseUnquotedStandard(text, delim, hasHeader, initialHeaders, castBool, compiledCasts, callback, state);
  }
  const columnar = isColumnar ? new ColumnarCollector(hasHeader, options.cast !== false) : null;
  return parseGeneral(
    text, delim, nl, standardNewline, hasHeader, initialHeaders, castBool, compiledCasts,
    requestedColumns, columnar, callback, state
  );
}

// The callback reader consumes completed records together, then the unfinished
// tail at EOF. This preserves cast order and separator precedence at each boundary.
export function parseStringRows(
  source: string, options: ResolvedParseOptions, deserialize: CSVDeserializeMap,
  callback?: (row: unknown, index: number) => void, readDecoded?: () => string | undefined
): void {
  if (!readDecoded && isBlankString(source)) return;
  const state = createStringStreamState(options, callback);
  const delim = options.cellDelimiter;
  const line = options.lineDelimiter;
  const standard = line === "\n" || line === "\r" || line === "\r\n";
  const fragments: string[] = [];
  let carry = "";
  let fieldStart = true;
  let quoted = false;
  let seenContent = false;
  let offset = 0;

  function emit(text: string): void {
    if (fragments.length) {
      fragments.push(text);
      text = fragments.join("");
      fragments.length = 0;
    }
    parseStringChunk(text, options, deserialize, state);
  }

  for (;;) {
    let part: string | undefined;
    if (readDecoded) {
      part = readDecoded();
      if (part === undefined) break;
    } else {
      if (offset === source.length) break;
      let end = Math.min(offset + 262144, source.length);
      if (end < source.length) {
        const lf = source.slice(end - 1024, end).lastIndexOf("\n");
        if (lf >= 0) end += lf + 1 - 1024;
      }
      const start = offset === 0 && source.charCodeAt(0) === 0xfeff ? 1 : offset;
      part = source.slice(start, end);
      offset = end;
    }
    const text = carry + part;
    if (!seenContent && isBlankString(part)) {
      carry = text;
      continue;
    }
    seenContent = true;
    let end = 0;
    let i = 0;
    while (i < text.length) {
      const ch = text.charCodeAt(i);
      if (quoted) {
        const quote = text.indexOf('"', i);
        if (quote < 0) {
          i = text.length;
          break;
        }
        i = quote;
        if (i + 1 === text.length) break;
        quoted = text.charCodeAt(i + 1) === 34;
        i += quoted ? 2 : 1;
      } else if (ch === 34) {
        quoted = fieldStart;
        fieldStart = false;
        i++;
      } else if (standard && (ch === 10 || ch === 13)) {
        if (ch === 13 && i + 1 === text.length) break;
        i += ch === 13 && text.charCodeAt(i + 1) === 10 ? 2 : 1;
        end = i;
        fieldStart = true;
      } else if (!standard && ch === line.charCodeAt(0) && i + line.length > text.length) {
        break;
      } else if (!standard && text.startsWith(line, i)) {
        i += line.length;
        end = i;
        fieldStart = true;
      } else if (ch === delim.charCodeAt(0) && i + delim.length > text.length) {
        break;
      } else if (text.startsWith(delim, i)) {
        i += delim.length;
        fieldStart = true;
      } else {
        fieldStart = false;
        i++;
      }
    }
    if (end > 0) emit(text.slice(0, end));
    // A long quoted record can span many reads. Join its scanned pieces once.
    if (i > end) fragments.push(text.slice(end, i));
    carry = text.slice(i);
  }
  if (seenContent) emit(carry);
}
