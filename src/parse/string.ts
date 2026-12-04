import {
  ColumnarCollector,
  createColumnProjection,
  createProjectedObjectRowBuilder,
  type ColumnProjection,
} from "./analytics";
import {
  CAST_LEAD,
  COL_BOOL,
  COL_MIXED,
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
const USE_SUBSTRING = typeof (globalThis as Record<string, unknown>).Bun !== "undefined";

function sliceStr(s: string, start: number, end: number): string {
  return USE_SUBSTRING ? s.substring(start, end) : s.slice(start, end);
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
    if (first < 128 && CAST_LEAD[first] !== 0) {
      return castUnquotedString(str, start, end);
    }
    return sliceStr(str, start, end);
  }
  return castUnquotedString(str, start, end);
}

function unescapeQuoted(str: string, contentStart: number, contentEnd: number, hasEscaped: boolean): string {
  const raw = sliceStr(str, contentStart, contentEnd);
  return hasEscaped ? raw.replace(/""/g, '"') : raw;
}

function castUnquotedNonEmpty(text: string, start: number, end: number): CSVCell {
  const first = text.charCodeAt(start);
  if (first < 128) {
    const lead = CAST_LEAD[first]!;
    if (lead === 1) {
      const num = parseNumberFromString(text, start, end);
      if (num !== undefined) return num;
    } else if (lead === 2 && ((first === 116 && end - start === 4) || (first === 102 && end - start === 5))) {
      const bool = parseBooleanFromString(text, start, end);
      if (bool !== undefined) return bool;
    }
  }
  return sliceStr(text, start, end);
}

function parseUnquotedLFCompiledHeaders(
  text: string,
  startPos: number,
  delimCode: number,
  compiledCasts: CompiledParseCastFn[],
  rowBuilder: ObjectRowBuilder,
  vals: unknown[],
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  const headerLen = vals.length;
  const castLen = compiledCasts.length;
  let pos = startPos;

  while (pos < len) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    let cs = pos;
    let c = 0;
    let i = pos;
    for (; i < len; i++) {
      const ch = text.charCodeAt(i);
      if (ch === delimCode) {
        if (c < headerLen) {
          const raw = sliceStr(text, cs, i);
          vals[c] = c < castLen ? compiledCasts[c]!(raw) : raw;
        }
        c++;
        cs = i + 1;
      } else if (ch === 10) {
        if (c < headerLen) {
          const raw = sliceStr(text, cs, i);
          vals[c] = c < castLen ? compiledCasts[c]!(raw) : raw;
          c++;
        }
        pos = i + 1;
        break;
      }
    }
    if (i === len) {
      if (c < headerLen) {
        const raw = sliceStr(text, cs, len);
        vals[c] = c < castLen ? compiledCasts[c]!(raw) : raw;
        c++;
      }
      pos = len;
    }
    while (c < headerLen) vals[c++] = undefined;
    const obj = rowBuilder(vals);
    if (out !== null) out.push(obj);
    else callback!(obj, rowIndex++);
  }

  return out ?? undefined;
}

function parseUnquotedLFCompiledArrays(
  text: string,
  startPos: number,
  delimCode: number,
  compiledCasts: CompiledParseCastFn[],
  initialColCount: number,
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  const castLen = compiledCasts.length;
  let colCount = initialColCount;
  let pos = startPos;

  while (pos < len) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    const row: unknown[] = colCount > 0 ? new Array(colCount) : [];
    let cs = pos;
    let c = 0;
    let i = pos;
    for (; i < len; i++) {
      const ch = text.charCodeAt(i);
      if (ch === delimCode) {
        const raw = sliceStr(text, cs, i);
        const val = c < castLen ? compiledCasts[c]!(raw) : raw;
        if (c < colCount) row[c] = val;
        else row.push(val);
        c++;
        cs = i + 1;
      } else if (ch === 10) {
        const raw = sliceStr(text, cs, i);
        const val = c < castLen ? compiledCasts[c]!(raw) : raw;
        if (c < colCount) {
          row[c++] = val;
          if (c < colCount) row.length = c;
        } else {
          row.push(val);
          c++;
        }
        pos = i + 1;
        break;
      }
    }
    if (i === len) {
      const raw = sliceStr(text, cs, len);
      const val = c < castLen ? compiledCasts[c]!(raw) : raw;
      if (c < colCount) {
        row[c++] = val;
        if (c < colCount) row.length = c;
      } else {
        row.push(val);
        c++;
      }
      pos = len;
    }
    if (colCount === 0) colCount = c;
    if (out !== null) out.push(row);
    else callback!(row, rowIndex++);
  }

  return out ?? undefined;
}

function parseUnquotedLFRawHeaders(
  text: string,
  startPos: number,
  delim: string,
  delimCode: number,
  headers: readonly string[] | null,
  rowBuilder: ObjectRowBuilder,
  rawReader: StringUnquotedRawRowReader | null,
  vals: unknown[],
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  const headerLen = vals.length;
  let pos = startPos;

  const rawChunkReader =
    headers !== null ? createStringUnquotedRawChunkReader(headers, out !== null, hasShortFields(text, pos, headers.length)) : null;
  if (rawChunkReader !== null) {
    const cur = [pos, rowIndex];
    while (cur[0]! < len) {
      rawChunkReader(text, delim, cur, out, callback);
      pos = cur[0]!;
      rowIndex = cur[1]!;
      if (pos >= len) break;
      if (text.charCodeAt(pos) === 10) {
        pos++;
        cur[0] = pos;
        continue;
      }
      const nl = text.indexOf("\n", pos);
      const lineEnd = nl === -1 ? len : nl;
      let cs = pos;
      let c = 0;
      for (let i = pos; i < lineEnd; i++) {
        if (text.charCodeAt(i) === delimCode) {
          if (c < headerLen) vals[c] = sliceStr(text, cs, i);
          c++;
          cs = i + 1;
        }
      }
      if (c < headerLen) vals[c++] = sliceStr(text, cs, lineEnd);
      while (c < headerLen) vals[c++] = undefined;
      const fallbackObj = rowBuilder(vals);
      if (out !== null) out.push(fallbackObj);
      else callback!(fallbackObj, rowIndex++);
      pos = nl === -1 ? len : nl + 1;
      cur[0] = pos;
      cur[1] = rowIndex;
    }
    return out ?? undefined;
  }

  if (rawReader !== null) {
    while (pos < len) {
      if (text.charCodeAt(pos) === 10) {
        pos++;
        continue;
      }
      const nl = text.indexOf("\n", pos);
      const lineEnd = nl === -1 ? len : nl;
      const obj = rawReader(text, delim, pos, lineEnd);
      if (obj !== null) {
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
        pos = nl === -1 ? len : nl + 1;
        continue;
      }
      let cs = pos;
      let c = 0;
      for (let i = pos; i < lineEnd; i++) {
        if (text.charCodeAt(i) === delimCode) {
          if (c < headerLen) vals[c] = sliceStr(text, cs, i);
          c++;
          cs = i + 1;
        }
      }
      if (c < headerLen) vals[c++] = sliceStr(text, cs, lineEnd);
      while (c < headerLen) vals[c++] = undefined;
      const fallbackObj = rowBuilder(vals);
      if (out !== null) out.push(fallbackObj);
      else callback!(fallbackObj, rowIndex++);
      pos = nl === -1 ? len : nl + 1;
    }
    return out ?? undefined;
  }

  while (pos < len) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    let cs = pos;
    let c = 0;
    let i = pos;
    for (; i < len; i++) {
      const ch = text.charCodeAt(i);
      if (ch === delimCode) {
        if (c < headerLen) vals[c] = sliceStr(text, cs, i);
        c++;
        cs = i + 1;
      } else if (ch === 10) {
        if (c < headerLen) vals[c++] = sliceStr(text, cs, i);
        pos = i + 1;
        break;
      }
    }
    if (i === len) {
      if (c < headerLen) vals[c++] = sliceStr(text, cs, len);
      pos = len;
    }
    while (c < headerLen) vals[c++] = undefined;
    const obj = rowBuilder(vals);
    if (out !== null) out.push(obj);
    else callback!(obj, rowIndex++);
  }

  return out ?? undefined;
}

function parseUnquotedLFRawArrays(
  text: string,
  startPos: number,
  delim: string,
  delimCode: number,
  initialColCount: number,
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  let colCount = initialColCount;
  let pos = startPos;

  while (pos < len && colCount === 0) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    const nl = text.indexOf("\n", pos);
    const lineEnd = nl === -1 ? len : nl;
    const row0 = text.slice(pos, lineEnd).split(delim);
    colCount = row0.length;
    if (out !== null) out.push(row0);
    else callback!(row0, rowIndex++);
    pos = nl === -1 ? len : nl + 1;
  }

  const rawChunkReader =
    colCount > 0 ? createStringUnquotedRawChunkReader(colCount, out !== null, hasShortFields(text, pos, colCount)) : null;
  if (rawChunkReader !== null) {
    const cur = [pos, rowIndex];
    while (cur[0]! < len) {
      rawChunkReader(text, delim, cur, out, callback);
      pos = cur[0]!;
      rowIndex = cur[1]!;
      if (pos >= len) break;
      if (text.charCodeAt(pos) === 10) {
        pos++;
        cur[0] = pos;
        continue;
      }
      const nl = text.indexOf("\n", pos);
      const lineEnd = nl === -1 ? len : nl;
      const row = text.slice(pos, lineEnd).split(delim);
      if (out !== null) out.push(row);
      else callback!(row, rowIndex++);
      pos = nl === -1 ? len : nl + 1;
      cur[0] = pos;
      cur[1] = rowIndex;
    }
    return out ?? undefined;
  }

  while (pos < len) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    const row = new Array<string>(colCount);
    let cs = pos;
    let c = 0;
    let i = pos;
    for (; i < len; i++) {
      const ch = text.charCodeAt(i);
      if (ch === delimCode) {
        const cell = sliceStr(text, cs, i);
        if (c < colCount) row[c++] = cell;
        else {
          row.push(cell);
          c++;
        }
        cs = i + 1;
      } else if (ch === 10) {
        const cell = sliceStr(text, cs, i);
        if (c < colCount) {
          row[c++] = cell;
          if (c < colCount) row.length = c;
        } else {
          row.push(cell);
        }
        pos = i + 1;
        break;
      }
    }
    if (i === len) {
      const cell = sliceStr(text, cs, len);
      if (c < colCount) {
        row[c++] = cell;
        if (c < colCount) row.length = c;
      } else {
        row.push(cell);
      }
      pos = len;
    }
    if (out !== null) out.push(row);
    else callback!(row, rowIndex++);
  }

  return out ?? undefined;
}

function parseUnquotedLFCastHeaders(
  text: string,
  startPos: number,
  delim: string,
  delimCode: number,
  headers: readonly string[] | null,
  rowBuilder: ObjectRowBuilder,
  vals: unknown[],
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  const headerLen = vals.length;
  const kinds = new Int32Array(headerLen);
  let sampleCount = 0;
  let pos = startPos;

  while (pos < len && sampleCount < SAMPLE_ROWS) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    let cs = pos;
    let c = 0;
    let i = pos;
    for (; i < len; i++) {
      const ch = text.charCodeAt(i);
      if (ch === delimCode) {
        if (c < headerLen) {
          const val = i === cs ? "" : castUnquotedNonEmpty(text, cs, i);
          vals[c] = val;
          kinds[c] = mergeColumnKind(kinds[c]!, inferValueKind(val));
        }
        c++;
        cs = i + 1;
      } else if (ch === 10) {
        if (c < headerLen) {
          const val = i === cs ? "" : castUnquotedNonEmpty(text, cs, i);
          vals[c] = val;
          kinds[c] = mergeColumnKind(kinds[c]!, inferValueKind(val));
          c++;
        }
        pos = i + 1;
        break;
      }
    }
    if (i === len) {
      if (c < headerLen) {
        const val = len === cs ? "" : castUnquotedNonEmpty(text, cs, len);
        vals[c] = val;
        kinds[c] = mergeColumnKind(kinds[c]!, inferValueKind(val));
        c++;
      }
      pos = len;
    }
    while (c < headerLen) vals[c++] = undefined;
    sampleCount++;
    const obj = rowBuilder(vals);
    if (out !== null) out.push(obj);
    else callback!(obj, rowIndex++);
  }

  if (pos < len && headers !== null) {
    const charScan = pos - startPos <= sampleCount * headerLen * 9;
    const castChunkReader = createStringUnquotedCastChunkReader(headers, kinds, out !== null, charScan);
    if (castChunkReader !== null) {
      const cur = [pos, rowIndex];
      while (cur[0]! < len) {
        castChunkReader(
          text,
          delim,
          cur,
          out,
          callback,
          parseNumberFromString,
          parseBooleanFromString,
          CAST_LEAD,
          POW10_F64
        );
        pos = cur[0]!;
        rowIndex = cur[1]!;
        if (pos >= len) break;
        if (text.charCodeAt(pos) === 10) {
          pos++;
          cur[0] = pos;
          continue;
        }
        const nl = text.indexOf("\n", pos);
        const lineEnd = nl === -1 ? len : nl;
        let cs = pos;
        let c = 0;
        for (let i = pos; i < lineEnd; i++) {
          if (text.charCodeAt(i) === delimCode) {
            if (c < headerLen) {
              vals[c] = i === cs ? "" : castUnquotedNonEmpty(text, cs, i);
            }
            c++;
            cs = i + 1;
          }
        }
        if (c < headerLen) {
          vals[c++] = lineEnd === cs ? "" : castUnquotedNonEmpty(text, cs, lineEnd);
        }
        while (c < headerLen) vals[c++] = undefined;
        const fallbackObj = rowBuilder(vals);
        if (out !== null) out.push(fallbackObj);
        else callback!(fallbackObj, rowIndex++);
        pos = nl === -1 ? len : nl + 1;
        cur[0] = pos;
        cur[1] = rowIndex;
      }
      return out ?? undefined;
    }

    const castReader = createStringUnquotedCastRowReader(headers, kinds);
    if (castReader !== null) {
      while (pos < len) {
        if (text.charCodeAt(pos) === 10) {
          pos++;
          continue;
        }
        const nl = text.indexOf("\n", pos);
        const lineEnd = nl === -1 ? len : nl;
        const obj = castReader(
          text,
          delim,
          pos,
          lineEnd,
          parseNumberFromString,
          parseBooleanFromString,
          CAST_LEAD
        );
        if (obj !== null) {
          if (out !== null) out.push(obj);
          else callback!(obj, rowIndex++);
          pos = nl === -1 ? len : nl + 1;
          continue;
        }
        let cs = pos;
        let c = 0;
        for (let i = pos; i < lineEnd; i++) {
          if (text.charCodeAt(i) === delimCode) {
            if (c < headerLen) {
              vals[c] = i === cs ? "" : castUnquotedNonEmpty(text, cs, i);
            }
            c++;
            cs = i + 1;
          }
        }
        if (c < headerLen) {
          vals[c++] = lineEnd === cs ? "" : castUnquotedNonEmpty(text, cs, lineEnd);
        }
        while (c < headerLen) vals[c++] = undefined;
        const fallbackObj = rowBuilder(vals);
        if (out !== null) out.push(fallbackObj);
        else callback!(fallbackObj, rowIndex++);
        pos = nl === -1 ? len : nl + 1;
      }
      return out ?? undefined;
    }
  }

  let allNum = headerLen > 0;
  for (let k = 0; k < headerLen; k++) {
    if (kinds[k] !== COL_NUM) {
      allNum = false;
      break;
    }
  }

  if (allNum) {
    while (pos < len) {
      if (text.charCodeAt(pos) === 10) {
        pos++;
        continue;
      }
      let cs = pos;
      let c = 0;
      let intPart = 0;
      let digits = 0;
      let hasDot = false;
      let fracDigits = 0;
      let neg = false;
      let ok = true;
      let i = pos;
      for (; i < len; i++) {
        const ch = text.charCodeAt(i);
        if (ch === delimCode) {
          if (c < headerLen) {
            if (i === cs) {
              vals[c] = "";
            } else if (ok && digits > 0) {
              const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
              vals[c] = neg && v !== 0 ? -v : v;
            } else {
              vals[c] = castUnquotedNonEmpty(text, cs, i);
            }
          }
          c++;
          cs = i + 1;
          intPart = 0;
          digits = 0;
          hasDot = false;
          fracDigits = 0;
          neg = false;
          ok = true;
        } else if (ch === 10) {
          if (c < headerLen) {
            if (i === cs) {
              vals[c] = "";
            } else if (ok && digits > 0) {
              const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
              vals[c] = neg && v !== 0 ? -v : v;
            } else {
              vals[c] = castUnquotedNonEmpty(text, cs, i);
            }
            c++;
          }
          pos = i + 1;
          break;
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
      if (i === len) {
        if (c < headerLen) {
          if (len === cs) {
            vals[c] = "";
          } else if (ok && digits > 0) {
            const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
            vals[c] = neg && v !== 0 ? -v : v;
          } else {
            vals[c] = castUnquotedNonEmpty(text, cs, len);
          }
          c++;
        }
        pos = len;
      }
      while (c < headerLen) vals[c++] = undefined;
      const obj = rowBuilder(vals);
      if (out !== null) out.push(obj);
      else callback!(obj, rowIndex++);
    }
    return out ?? undefined;
  }

  while (pos < len) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    let c = 0;
    let eol = false;
    while (c < headerLen) {
      const k = kinds[c]!;
      if (k === COL_NUM) {
        let i = pos;
        let neg = false;
        if (i < len && text.charCodeAt(i) === 45) {
          neg = true;
          i++;
        }
        let intPart = 0;
        let digits = 0;
        let hasDot = false;
        let fracDigits = 0;
        let ok = true;
        for (; i < len; i++) {
          const ch = text.charCodeAt(i);
          if (ch === delimCode) {
            if (i === pos) {
              vals[c] = "";
            } else if (ok && digits > 0) {
              const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
              vals[c] = neg && v !== 0 ? -v : v;
            } else {
              vals[c] = castUnquotedNonEmpty(text, pos, i);
            }
            pos = i + 1;
            break;
          }
          if (ch === 10) {
            if (i === pos) {
              vals[c] = "";
            } else if (ok && digits > 0) {
              const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
              vals[c] = neg && v !== 0 ? -v : v;
            } else {
              vals[c] = castUnquotedNonEmpty(text, pos, i);
            }
            pos = i + 1;
            eol = true;
            break;
          }
          if (ok) {
            if (ch >= 48 && ch <= 57) {
              intPart = intPart * 10 + (ch - 48);
              digits++;
              if (hasDot) fracDigits++;
              if (digits > 15) ok = false;
            } else if (ch === 46 && !hasDot) {
              hasDot = true;
            } else {
              ok = false;
            }
          }
        }
        if (i === len) {
          if (len === pos) {
            vals[c] = "";
          } else if (ok && digits > 0) {
            const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
            vals[c] = neg && v !== 0 ? -v : v;
          } else {
            vals[c] = castUnquotedNonEmpty(text, pos, len);
          }
          pos = len;
          eol = true;
        }
      } else if (k === COL_BOOL) {
        const c0 = pos < len ? text.charCodeAt(pos) : 0;
        if (
          c0 === 116 &&
          pos + 4 < len &&
          text.charCodeAt(pos + 1) === 114 &&
          text.charCodeAt(pos + 2) === 117 &&
          text.charCodeAt(pos + 3) === 101
        ) {
          const next = text.charCodeAt(pos + 4);
          if (next === delimCode) {
            vals[c++] = true;
            pos += 5;
            continue;
          }
          if (next === 10) {
            vals[c++] = true;
            pos += 5;
            eol = true;
            break;
          }
        } else if (
          c0 === 102 &&
          pos + 5 < len &&
          text.charCodeAt(pos + 1) === 97 &&
          text.charCodeAt(pos + 2) === 108 &&
          text.charCodeAt(pos + 3) === 115 &&
          text.charCodeAt(pos + 4) === 101
        ) {
          const next = text.charCodeAt(pos + 5);
          if (next === delimCode) {
            vals[c++] = false;
            pos += 6;
            continue;
          }
          if (next === 10) {
            vals[c++] = false;
            pos += 6;
            eol = true;
            break;
          }
        }
        let i = pos;
        for (; i < len; i++) {
          const ch = text.charCodeAt(i);
          if (ch === delimCode) {
            vals[c] = i === pos ? "" : castUnquotedNonEmpty(text, pos, i);
            pos = i + 1;
            break;
          }
          if (ch === 10) {
            vals[c] = i === pos ? "" : castUnquotedNonEmpty(text, pos, i);
            pos = i + 1;
            eol = true;
            break;
          }
        }
        if (i === len) {
          vals[c] = len === pos ? "" : castUnquotedNonEmpty(text, pos, len);
          pos = len;
          eol = true;
        }
      } else if (k === COL_STR) {
        let i = pos;
        for (; i < len; i++) {
          const ch = text.charCodeAt(i);
          if (ch === delimCode) {
            if (i === pos) {
              vals[c] = "";
            } else {
              const first = text.charCodeAt(pos);
              vals[c] =
                first < 128 && CAST_LEAD[first] !== 0
                  ? castUnquotedNonEmpty(text, pos, i)
                  : sliceStr(text, pos, i);
            }
            pos = i + 1;
            break;
          }
          if (ch === 10) {
            if (i === pos) {
              vals[c] = "";
            } else {
              const first = text.charCodeAt(pos);
              vals[c] =
                first < 128 && CAST_LEAD[first] !== 0
                  ? castUnquotedNonEmpty(text, pos, i)
                  : sliceStr(text, pos, i);
            }
            pos = i + 1;
            eol = true;
            break;
          }
        }
        if (i === len) {
          if (len === pos) {
            vals[c] = "";
          } else {
            const first = text.charCodeAt(pos);
            vals[c] =
              first < 128 && CAST_LEAD[first] !== 0
                ? castUnquotedNonEmpty(text, pos, len)
                : sliceStr(text, pos, len);
          }
          pos = len;
          eol = true;
        }
      } else {
        let i = pos;
        for (; i < len; i++) {
          const ch = text.charCodeAt(i);
          if (ch === delimCode) {
            vals[c] = i === pos ? "" : castUnquotedNonEmpty(text, pos, i);
            pos = i + 1;
            break;
          }
          if (ch === 10) {
            vals[c] = i === pos ? "" : castUnquotedNonEmpty(text, pos, i);
            pos = i + 1;
            eol = true;
            break;
          }
        }
        if (i === len) {
          vals[c] = len === pos ? "" : castUnquotedNonEmpty(text, pos, len);
          pos = len;
          eol = true;
        }
      }
      c++;
      if (eol) break;
    }
    if (!eol) {
      const nl = text.indexOf("\n", pos);
      pos = nl === -1 ? len : nl + 1;
    }
    while (c < headerLen) vals[c++] = undefined;
    const obj = rowBuilder(vals);
    if (out !== null) out.push(obj);
    else callback!(obj, rowIndex++);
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
      row[col++] = pos === separator ? "" : castUnquotedNonEmpty(text, pos, separator);
      pos = separator + 1;
      separator = text.indexOf(delimiter, pos);
    }
    row[col++] = pos === end ? "" : castUnquotedNonEmpty(text, pos, end);
    if (col < colCount) row.length = col;
    colCount = col;
    if (out !== null) out.push(row);
    else callback!(row, rowIndex++);
    pos = end + 1;
  }
  return out ?? undefined;
}

function parseUnquotedLFCastArrays(
  text: string,
  startPos: number,
  delim: string,
  delimCode: number,
  initialColCount: number,
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  let colCount = initialColCount;
  let colKinds: Int32Array | null = null;
  let sampleCount = initialColCount === 0 ? -1 : 0;
  let pos = startPos;

  while (pos < len && sampleCount < SAMPLE_ROWS) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }
    const row: CSVCell[] = colCount > 0 ? new Array(colCount) : [];
    let cs = pos;
    let c = 0;
    let i = pos;
    for (; i < len; i++) {
      const ch = text.charCodeAt(i);
      if (ch === delimCode) {
        const val = i === cs ? "" : castUnquotedNonEmpty(text, cs, i);
        if (c < colCount) row[c] = val;
        else row.push(val);
        c++;
        cs = i + 1;
      } else if (ch === 10) {
        const val = i === cs ? "" : castUnquotedNonEmpty(text, cs, i);
        if (c < colCount) {
          row[c++] = val;
          if (c < colCount) row.length = c;
        } else {
          row.push(val);
          c++;
        }
        pos = i + 1;
        break;
      }
    }
    if (i === len) {
      const val = len === cs ? "" : castUnquotedNonEmpty(text, cs, len);
      if (c < colCount) {
        row[c++] = val;
        if (c < colCount) row.length = c;
      } else {
        row.push(val);
        c++;
      }
      pos = len;
    }
    if (colCount === 0) colCount = c;
    if (sampleCount >= 0) {
      if (colKinds === null || colKinds.length < c) {
        const nextKinds: Int32Array = new Int32Array(Math.max(c, colKinds ? colKinds.length : 0));
        if (colKinds) nextKinds.set(colKinds);
        colKinds = nextKinds;
      }
      for (let k = 0; k < c; k++) {
        colKinds[k] = mergeColumnKind(colKinds[k]!, inferValueKind(row[k]!));
      }
    }
    sampleCount++;
    if (out !== null) out.push(row);
    else callback!(row, rowIndex++);
  }

  if (pos < len && colKinds !== null) {
    const kLen = colKinds.length;
    if ((delimCode === 44 || delimCode === 9) && pos - startPos >= sampleCount * kLen * 10) {
      return parseLongUnquotedCastArrays(text, pos, delimCode, colCount, out, rowIndex, callback);
    }
    let allNum = kLen > 0;
    for (let k = 0; k < kLen; k++) {
      if (colKinds[k] !== COL_NUM) {
        allNum = false;
        break;
      }
    }

    if (!allNum && colCount > 0) {
      const charScan = pos - startPos <= (sampleCount + (initialColCount === 0 ? 1 : 0)) * colCount * 9;
      const castChunkReader = createStringUnquotedCastChunkReader(colCount, colKinds, out !== null, charScan);
      if (castChunkReader !== null) {
        const cur = [pos, rowIndex];
        while (cur[0]! < len) {
          castChunkReader(
            text,
            delim,
            cur,
            out,
            callback,
            parseNumberFromString,
            parseBooleanFromString,
            CAST_LEAD,
            POW10_F64
          );
          pos = cur[0]!;
          rowIndex = cur[1]!;
          if (pos >= len) break;
          if (text.charCodeAt(pos) === 10) {
            pos++;
            cur[0] = pos;
            continue;
          }
          const nl = text.indexOf("\n", pos);
          const lineEnd = nl === -1 ? len : nl;
          const row = new Array<CSVCell>(colCount);
          let cs = pos;
          let c = 0;
          for (let i = pos; i < lineEnd; i++) {
            if (text.charCodeAt(i) === delimCode) {
              const val = i === cs ? "" : castUnquotedNonEmpty(text, cs, i);
              if (c < colCount) row[c++] = val;
              else {
                row.push(val);
                c++;
              }
              cs = i + 1;
            }
          }
          const lastVal = lineEnd === cs ? "" : castUnquotedNonEmpty(text, cs, lineEnd);
          if (c < colCount) {
            row[c++] = lastVal;
            if (c < colCount) row.length = c;
          } else {
            row.push(lastVal);
          }
          if (out !== null) out.push(row);
          else callback!(row, rowIndex++);
          pos = nl === -1 ? len : nl + 1;
          cur[0] = pos;
          cur[1] = rowIndex;
        }
        return out ?? undefined;
      }
    }

    if (allNum) {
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
        let i = pos;
        for (; i < len; i++) {
          const ch = text.charCodeAt(i);
          if (ch === delimCode) {
            let val: CSVCell;
            if (i === cs) {
              val = "";
            } else if (ok && digits > 0) {
              const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
              val = neg && v !== 0 ? -v : v;
            } else {
              val = castUnquotedNonEmpty(text, cs, i);
            }
            if (c < colCount) row[c] = val;
            else row.push(val);
            c++;
            cs = i + 1;
            intPart = 0;
            digits = 0;
            hasDot = false;
            fracDigits = 0;
            neg = false;
            ok = true;
          } else if (ch === 10) {
            let val: CSVCell;
            if (i === cs) {
              val = "";
            } else if (ok && digits > 0) {
              const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
              val = neg && v !== 0 ? -v : v;
            } else {
              val = castUnquotedNonEmpty(text, cs, i);
            }
            if (c < colCount) {
              row[c++] = val;
              if (c < colCount) row.length = c;
            } else {
              row.push(val);
            }
            pos = i + 1;
            break;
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
        if (i === len) {
          let val: CSVCell;
          if (len === cs) {
            val = "";
          } else if (ok && digits > 0) {
            const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
            val = neg && v !== 0 ? -v : v;
          } else {
            val = castUnquotedNonEmpty(text, cs, len);
          }
          if (c < colCount) {
            row[c++] = val;
            if (c < colCount) row.length = c;
          } else {
            row.push(val);
          }
          pos = len;
        }
        if (out !== null) out.push(row);
        else callback!(row, rowIndex++);
      }
      return out ?? undefined;
    }

    while (pos < len) {
      if (text.charCodeAt(pos) === 10) {
        pos++;
        continue;
      }
      const row = new Array<CSVCell>(colCount);
      let c = 0;
      let eol = false;
      while (true) {
        const k = c < kLen ? colKinds[c]! : COL_MIXED;
        let val: CSVCell;
        if (k === COL_NUM) {
          let i = pos;
          let neg = false;
          if (i < len && text.charCodeAt(i) === 45) {
            neg = true;
            i++;
          }
          let intPart = 0;
          let digits = 0;
          let hasDot = false;
          let fracDigits = 0;
          let ok = true;
          for (; i < len; i++) {
            const ch = text.charCodeAt(i);
            if (ch === delimCode) {
              if (i === pos) {
                val = "";
              } else if (ok && digits > 0) {
                const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
                val = neg && v !== 0 ? -v : v;
              } else {
                val = castUnquotedNonEmpty(text, pos, i);
              }
              pos = i + 1;
              break;
            }
            if (ch === 10) {
              if (i === pos) {
                val = "";
              } else if (ok && digits > 0) {
                const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
                val = neg && v !== 0 ? -v : v;
              } else {
                val = castUnquotedNonEmpty(text, pos, i);
              }
              pos = i + 1;
              eol = true;
              break;
            }
            if (ok) {
              if (ch >= 48 && ch <= 57) {
                intPart = intPart * 10 + (ch - 48);
                digits++;
                if (hasDot) fracDigits++;
                if (digits > 15) ok = false;
              } else if (ch === 46 && !hasDot) {
                hasDot = true;
              } else {
                ok = false;
              }
            }
          }
          if (i === len) {
            if (len === pos) {
              val = "";
            } else if (ok && digits > 0) {
              const v = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
              val = neg && v !== 0 ? -v : v;
            } else {
              val = castUnquotedNonEmpty(text, pos, len);
            }
            pos = len;
            eol = true;
          }
        } else if (k === COL_BOOL) {
          const c0 = pos < len ? text.charCodeAt(pos) : 0;
          if (
            c0 === 116 &&
            pos + 4 < len &&
            text.charCodeAt(pos + 1) === 114 &&
            text.charCodeAt(pos + 2) === 117 &&
            text.charCodeAt(pos + 3) === 101
          ) {
            const next = text.charCodeAt(pos + 4);
            if (next === delimCode) {
              if (c < colCount) row[c] = true;
              else row.push(true);
              c++;
              pos += 5;
              continue;
            }
            if (next === 10) {
              if (c < colCount) {
                row[c++] = true;
                if (c < colCount) row.length = c;
              } else {
                row.push(true);
              }
              pos += 5;
              eol = true;
              break;
            }
          } else if (
            c0 === 102 &&
            pos + 5 < len &&
            text.charCodeAt(pos + 1) === 97 &&
            text.charCodeAt(pos + 2) === 108 &&
            text.charCodeAt(pos + 3) === 115 &&
            text.charCodeAt(pos + 4) === 101
          ) {
            const next = text.charCodeAt(pos + 5);
            if (next === delimCode) {
              if (c < colCount) row[c] = false;
              else row.push(false);
              c++;
              pos += 6;
              continue;
            }
            if (next === 10) {
              if (c < colCount) {
                row[c++] = false;
                if (c < colCount) row.length = c;
              } else {
                row.push(false);
              }
              pos += 6;
              eol = true;
              break;
            }
          }
          let i = pos;
          val = "";
          for (; i < len; i++) {
            const ch = text.charCodeAt(i);
            if (ch === delimCode) {
              val = i === pos ? "" : castUnquotedNonEmpty(text, pos, i);
              pos = i + 1;
              break;
            }
            if (ch === 10) {
              val = i === pos ? "" : castUnquotedNonEmpty(text, pos, i);
              pos = i + 1;
              eol = true;
              break;
            }
          }
          if (i === len) {
            val = len === pos ? "" : castUnquotedNonEmpty(text, pos, len);
            pos = len;
            eol = true;
          }
        } else if (k === COL_STR) {
          let i = pos;
          val = "";
          for (; i < len; i++) {
            const ch = text.charCodeAt(i);
            if (ch === delimCode) {
              if (i > pos) {
                const first = text.charCodeAt(pos);
                val =
                  first < 128 && CAST_LEAD[first] !== 0
                    ? castUnquotedNonEmpty(text, pos, i)
                    : sliceStr(text, pos, i);
              }
              pos = i + 1;
              break;
            }
            if (ch === 10) {
              if (i > pos) {
                const first = text.charCodeAt(pos);
                val =
                  first < 128 && CAST_LEAD[first] !== 0
                    ? castUnquotedNonEmpty(text, pos, i)
                    : sliceStr(text, pos, i);
              }
              pos = i + 1;
              eol = true;
              break;
            }
          }
          if (i === len) {
            if (len > pos) {
              const first = text.charCodeAt(pos);
              val =
                first < 128 && CAST_LEAD[first] !== 0
                  ? castUnquotedNonEmpty(text, pos, len)
                  : sliceStr(text, pos, len);
            }
            pos = len;
            eol = true;
          }
        } else {
          let i = pos;
          val = "";
          for (; i < len; i++) {
            const ch = text.charCodeAt(i);
            if (ch === delimCode) {
              val = i === pos ? "" : castUnquotedNonEmpty(text, pos, i);
              pos = i + 1;
              break;
            }
            if (ch === 10) {
              val = i === pos ? "" : castUnquotedNonEmpty(text, pos, i);
              pos = i + 1;
              eol = true;
              break;
            }
          }
          if (i === len) {
            val = len === pos ? "" : castUnquotedNonEmpty(text, pos, len);
            pos = len;
            eol = true;
          }
        }

        if (c < colCount) row[c] = val!;
        else row.push(val!);
        c++;
        if (eol) {
          if (c < colCount) row.length = c;
          break;
        }
      }
      if (out !== null) out.push(row);
      else callback!(row, rowIndex++);
    }
  }

  return out ?? undefined;
}

// Cache each spelling independently. A missing or distant CR or LF is
// otherwise searched for again from every row in the chunk.
function nextSeparatorOffset(text: string, separator: string, pos: number): number {
  const offset = text.indexOf(separator, pos);
  return offset === -1 ? text.length : offset;
}

function parseUnquotedCR(
  text: string,
  startPos: number,
  delim: string,
  delimCode: number,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  headers: readonly string[] | null,
  rowBuilder: ObjectRowBuilder | null,
  rawReader: StringUnquotedRawRowReader | null,
  scratchValues: unknown[] | null,
  initialColCount: number,
  out: unknown[] | null,
  rowIndex: number,
  callback?: (row: unknown, index: number) => void
): unknown[] | undefined {
  const len = text.length;
  const headerLen = scratchValues ? scratchValues.length : 0;
  let colKinds: Int32Array | null = headerLen > 0 ? new Int32Array(headerLen) : null;
  let sampleCount = 0;
  let castReader: StringUnquotedCastRowReader | null = null;
  let castReaderCompiled = false;
  let colCount = initialColCount;
  let pos = startPos;
  let lfIdx = -1;
  let crIdx = -1;

  while (pos < len) {
    if (lfIdx < pos) {
      const o = text.indexOf("\n", pos);
      lfIdx = o === -1 ? len : o;
    }
    if (crIdx < pos) {
      const o = text.indexOf("\r", pos);
      crIdx = o === -1 ? len : o;
    }
    const lineEnd = Math.min(crIdx, lfIdx);
    const nextPos = Math.min(len, lineEnd + (lfIdx === crIdx + 1 ? 2 : 1));

    if (lineEnd === pos) {
      pos = nextPos;
      continue;
    }

    if (rowBuilder !== null) {
      if (compiledCasts === null && !castBool && rawReader !== null) {
        const obj = rawReader(text, delim, pos, lineEnd);
        if (obj !== null) {
          if (out !== null) out.push(obj);
          else callback!(obj, rowIndex++);
          pos = nextPos;
          continue;
        }
      } else if (
        compiledCasts === null &&
        castBool &&
        sampleCount >= SAMPLE_ROWS &&
        colKinds !== null &&
        headers !== null
      ) {
        if (!castReaderCompiled) {
          castReader = createStringUnquotedCastRowReader(headers, colKinds);
          castReaderCompiled = true;
        }
        if (castReader !== null) {
          const obj = castReader(
            text,
            delim,
            pos,
            lineEnd,
            parseNumberFromString,
            parseBooleanFromString,
            CAST_LEAD
          );
          if (obj !== null) {
            if (out !== null) out.push(obj);
            else callback!(obj, rowIndex++);
            pos = nextPos;
            continue;
          }
        }
      }
      const vals = scratchValues!;
      let col = 0;
      let cellStart = pos;

      if (compiledCasts !== null) {
        const castLen = compiledCasts.length;
        for (let i = pos; i < lineEnd && col < headerLen; i++) {
          if (text.charCodeAt(i) === delimCode) {
            const raw = sliceStr(text, cellStart, i);
            vals[col] = col < castLen ? compiledCasts[col]!(raw) : raw;
            col++;
            cellStart = i + 1;
          }
        }
        if (col < headerLen) {
          const raw = sliceStr(text, cellStart, lineEnd);
          vals[col] = col < castLen ? compiledCasts[col]!(raw) : raw;
          col++;
        }
      } else if (!castBool) {
        for (let i = pos; i < lineEnd && col < headerLen; i++) {
          if (text.charCodeAt(i) === delimCode) {
            vals[col++] = sliceStr(text, cellStart, i);
            cellStart = i + 1;
          }
        }
        if (col < headerLen) {
          vals[col++] = sliceStr(text, cellStart, lineEnd);
        }
      } else if (sampleCount >= SAMPLE_ROWS && colKinds !== null && colKinds.length >= headerLen) {
        for (let i = pos; i < lineEnd && col < headerLen; i++) {
          if (text.charCodeAt(i) === delimCode) {
            vals[col] = castCellByKind(text, cellStart, i, colKinds[col]!);
            col++;
            cellStart = i + 1;
          }
        }
        if (col < headerLen) {
          vals[col] = castCellByKind(text, cellStart, lineEnd, colKinds[col]!);
          col++;
        }
      } else {
        const kinds = colKinds!;
        for (let i = pos; i < lineEnd && col < headerLen; i++) {
          if (text.charCodeAt(i) === delimCode) {
            const val = castUnquotedString(text, cellStart, i);
            vals[col] = val;
            kinds[col] = mergeColumnKind(kinds[col]!, inferValueKind(val));
            col++;
            cellStart = i + 1;
          }
        }
        if (col < headerLen) {
          const val = castUnquotedString(text, cellStart, lineEnd);
          vals[col] = val;
          kinds[col] = mergeColumnKind(kinds[col]!, inferValueKind(val));
          col++;
        }
        sampleCount++;
      }

      while (col < headerLen) vals[col++] = undefined;
      const obj = rowBuilder(vals);
      if (out !== null) out.push(obj);
      else callback!(obj, rowIndex++);
    } else {
      const row: unknown[] = colCount > 0 ? new Array(colCount) : [];
      let col = 0;
      let cellStart = pos;

      if (compiledCasts !== null) {
        const castLen = compiledCasts.length;
        for (let i = pos; i < lineEnd; i++) {
          if (text.charCodeAt(i) === delimCode) {
            const raw = sliceStr(text, cellStart, i);
            const val = col < castLen ? compiledCasts[col]!(raw) : raw;
            if (col < colCount) row[col] = val;
            else row.push(val);
            col++;
            cellStart = i + 1;
          }
        }
        const raw = sliceStr(text, cellStart, lineEnd);
        const val = col < castLen ? compiledCasts[col]!(raw) : raw;
        if (col < colCount) {
          row[col++] = val;
          if (col < colCount) row.length = col;
        } else {
          row.push(val);
          col++;
        }
      } else if (!castBool) {
        for (let i = pos; i < lineEnd; i++) {
          if (text.charCodeAt(i) === delimCode) {
            const val = sliceStr(text, cellStart, i);
            if (col < colCount) row[col] = val;
            else row.push(val);
            col++;
            cellStart = i + 1;
          }
        }
        const val = sliceStr(text, cellStart, lineEnd);
        if (col < colCount) {
          row[col++] = val;
          if (col < colCount) row.length = col;
        } else {
          row.push(val);
          col++;
        }
      } else if (sampleCount >= SAMPLE_ROWS && colKinds !== null) {
        const kLen = colKinds.length;
        for (let i = pos; i < lineEnd; i++) {
          if (text.charCodeAt(i) === delimCode) {
            const kind = col < kLen ? colKinds[col]! : COL_MIXED;
            const val = castCellByKind(text, cellStart, i, kind);
            if (col < colCount) row[col] = val;
            else row.push(val);
            col++;
            cellStart = i + 1;
          }
        }
        const kind = col < kLen ? colKinds[col]! : COL_MIXED;
        const val = castCellByKind(text, cellStart, lineEnd, kind);
        if (col < colCount) {
          row[col++] = val;
          if (col < colCount) row.length = col;
        } else {
          row.push(val);
          col++;
        }
      } else {
        for (let i = pos; i < lineEnd; i++) {
          if (text.charCodeAt(i) === delimCode) {
            const val = castUnquotedString(text, cellStart, i);
            if (col < colCount) row[col] = val;
            else row.push(val);
            col++;
            cellStart = i + 1;
          }
        }
        const val = castUnquotedString(text, cellStart, lineEnd);
        if (col < colCount) {
          row[col++] = val;
          if (col < colCount) row.length = col;
        } else {
          row.push(val);
          col++;
        }
        if (colKinds === null || colKinds.length < col) {
          const nextKinds = new Int32Array(Math.max(col, colKinds ? colKinds.length : 0));
          if (colKinds) nextKinds.set(colKinds);
          colKinds = nextKinds;
        }
        for (let k = 0; k < col; k++) {
          colKinds[k] = mergeColumnKind(colKinds[k]!, inferValueKind(row[k] as CSVCell));
        }
        sampleCount++;
      }

      if (colCount === 0) colCount = col;
      if (out !== null) out.push(row);
      else callback!(row, rowIndex++);
    }

    pos = nextPos;
  }

  return out ?? undefined;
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
  expectedCols: number;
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
    expectedCols: 0,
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
  startPos: number,
  delim: string,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  callback: ((row: unknown, index: number) => void) | undefined,
  initialOut: unknown[] | null,
  initialRowIndex: number,
  initialColCount: number,
  existingHeaders: string[] | null,
  existingRowBuilder: ObjectRowBuilder | null,
  existingRawReader: StringUnquotedRawRowReader | null,
  existingScratch: unknown[] | null,
  streamState?: StringStreamState
): unknown[] | undefined {
  const len = text.length;
  const delimCode = delim.charCodeAt(0);
  const out: unknown[] | null = initialOut ?? (callback ? null : []);

  let headers: string[] | null = existingHeaders;
  let rowBuilder: ObjectRowBuilder | null = existingRowBuilder;
  let rawReader: StringUnquotedRawRowReader | null = existingRawReader;
  let scratchValues: unknown[] | null = existingScratch;

  if (rowBuilder === null && initialHeaders !== null) {
    headers = initialHeaders.slice();
    rowBuilder = createObjectRowBuilder(headers);
    rawReader = createStringUnquotedRawRowReader(headers);
    scratchValues = new Array(headers.length);
  }

  let pos = startPos;
  const hasCR = text.indexOf("\r", pos) !== -1;

  if (hasHeader && rowBuilder === null) {
    while (pos < len) {
      let lineEnd: number;
      let nextPos: number;
      if (!hasCR) {
        const nlIdx = text.indexOf("\n", pos);
        lineEnd = nlIdx === -1 ? len : nlIdx;
        nextPos = nlIdx === -1 ? len : nlIdx + 1;
      } else {
        const lfIdx = text.indexOf("\n", pos);
        const crIdx = text.indexOf("\r", pos);
        if (crIdx === -1 && lfIdx === -1) {
          lineEnd = len;
          nextPos = len;
        } else if (crIdx !== -1 && (lfIdx === -1 || crIdx < lfIdx)) {
          lineEnd = crIdx;
          nextPos = crIdx + 1 < len && text.charCodeAt(crIdx + 1) === 10 ? crIdx + 2 : crIdx + 1;
        } else {
          lineEnd = lfIdx;
          nextPos = lfIdx + 1;
        }
      }
      if (lineEnd === pos) {
        pos = nextPos;
        continue;
      }
      const hdrs = text.slice(pos, lineEnd).split(delim);
      headers = hdrs;
      rowBuilder = createObjectRowBuilder(hdrs);
      rawReader =
        (!castBool && compiledCasts === null) || hasCR || streamState !== undefined
          ? createStringUnquotedRawRowReader(hdrs)
          : null;
      scratchValues = new Array(hdrs.length);
      if (streamState !== undefined) {
        streamState.headers = hdrs;
        streamState.rowBuilder = rowBuilder;
        streamState.rawReader = rawReader;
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
    if (compiledCasts !== null) {
      return rowBuilder !== null
        ? parseUnquotedLFCompiledHeaders(text, pos, delimCode, compiledCasts, rowBuilder, scratchValues!, out, initialRowIndex, callback)
        : parseUnquotedLFCompiledArrays(text, pos, delimCode, compiledCasts, initialColCount, out, initialRowIndex, callback);
    }
    if (!castBool) {
      return rowBuilder !== null
        ? parseUnquotedLFRawHeaders(text, pos, delim, delimCode, headers, rowBuilder, rawReader, scratchValues!, out, initialRowIndex, callback)
        : parseUnquotedLFRawArrays(text, pos, delim, delimCode, initialColCount, out, initialRowIndex, callback);
    }
    return rowBuilder !== null
      ? parseUnquotedLFCastHeaders(text, pos, delim, delimCode, headers, rowBuilder, scratchValues!, out, initialRowIndex, callback)
      : parseUnquotedLFCastArrays(text, pos, delim, delimCode, initialColCount, out, initialRowIndex, callback);
  }

  return parseUnquotedCR(
    text,
    pos,
    delim,
    delimCode,
    castBool,
    compiledCasts,
    headers,
    rowBuilder,
    rawReader,
    scratchValues,
    initialColCount,
    out,
    initialRowIndex,
    callback
  );
}

function parseGeneralFastLF(
  text: string,
  delim: string,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  callback?: (row: unknown, index: number) => void,
  initialOut?: unknown[] | null,
  existingRowBuilder?: ObjectRowBuilder | null,
  existingScratch?: unknown[] | null,
  existingHeaderLen?: number,
  streamState?: StringStreamState
): unknown[] | undefined {
  const len = text.length;
  const delim0 = delim.charCodeAt(0);
  const out: unknown[] | null = initialOut ?? (callback ? null : []);

  let rowBuilder: ObjectRowBuilder | null = existingRowBuilder ?? null;
  let headerLen = existingHeaderLen ?? 0;
  let scratchValues: unknown[] | null = existingScratch ?? null;
  if (rowBuilder === null && initialHeaders !== null) {
    const hdrs = initialHeaders.slice();
    rowBuilder = createObjectRowBuilder(hdrs);
    headerLen = hdrs.length;
    scratchValues = new Array(headerLen);
  }
  let needHeader = hasHeader && rowBuilder === null;
  let trySimpleQuotes =
    !castBool && compiledCasts === null && delim0 !== QUOTE_CODE && delim0 !== 10 && delim0 !== 13;

  let pos = 0;
  let rowIndex = 0;

  while (pos < len) {
    if (text.charCodeAt(pos) === 10) {
      pos++;
      continue;
    }

    if (trySimpleQuotes && headerLen > 1 && rowBuilder !== null && !needHeader) {
      const nl = text.indexOf("\n", pos);
      const lineEnd = nl === -1 ? len : nl;
      if (readRawQuotedLine(text, delim, pos, lineEnd, scratchValues!, headerLen)) {
        const obj = rowBuilder(scratchValues!);
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
        pos = nl === -1 ? len : nl + 1;
        continue;
      }
      trySimpleQuotes = false;
    }

    const useScratch = rowBuilder !== null && !needHeader;
    const vals = useScratch ? scratchValues! : null;
    const row: unknown[] | null = useScratch ? null : [];
    let col = 0;

    while (true) {
      let cellValue: unknown;
      let hitEOL = false;
      let hitEOF = false;
      const c0 = pos < len ? text.charCodeAt(pos) : -1;

      if (c0 === QUOTE_CODE) {
        const contentStart = pos + 1;
        let scan = contentStart;
        let hasEscaped = false;
        let contentEnd = len;
        let afterQuote = len;

        while (true) {
          const qIdx = text.indexOf(QUOTE_CHAR, scan);
          if (qIdx === -1) {
            contentEnd = len;
            afterQuote = len;
            break;
          }
          if (qIdx + 1 < len && text.charCodeAt(qIdx + 1) === QUOTE_CODE) {
            hasEscaped = true;
            scan = qIdx + 2;
            continue;
          }
          contentEnd = qIdx;
          afterQuote = qIdx + 1;
          break;
        }

        let strVal = unescapeQuoted(text, contentStart, contentEnd, hasEscaped);

        if (afterQuote < len) {
          const nextCh = text.charCodeAt(afterQuote);
          if (nextCh === delim0) {
            pos = afterQuote + 1;
          } else if (nextCh === 10) {
            pos = afterQuote + 1;
            hitEOL = true;
          } else {
            const tailStart = afterQuote;
            while (afterQuote < len) {
              const ch = text.charCodeAt(afterQuote);
              if (ch === delim0) {
                strVal += text.slice(tailStart, afterQuote);
                pos = afterQuote + 1;
                break;
              }
              if (ch === 10) {
                strVal += text.slice(tailStart, afterQuote);
                pos = afterQuote + 1;
                hitEOL = true;
                break;
              }
              afterQuote++;
            }
            if (afterQuote >= len) {
              strVal += text.slice(tailStart, len);
              pos = len;
              hitEOF = true;
            }
          }
        } else {
          pos = len;
          hitEOF = true;
        }

        if (!needHeader && compiledCasts !== null && col < compiledCasts.length) {
          cellValue = compiledCasts[col]!(strVal);
        } else {
          cellValue = strVal;
        }
      } else if (
        castBool &&
        !needHeader &&
        compiledCasts === null &&
        c0 >= 48 &&
        c0 <= 57
      ) {
        const cellStart = pos;
        let intPart = c0 - 48;
        let digits = 1;
        let hasDot = false;
        let fracDigits = 0;
        let ok = true;
        let i = pos + 1;
        for (; i < len; i++) {
          const ch = text.charCodeAt(i);
          if (ch === delim0) {
            pos = i + 1;
            break;
          }
          if (ch === 10) {
            pos = i + 1;
            hitEOL = true;
            break;
          }
          if (ok) {
            if (ch >= 48 && ch <= 57) {
              intPart = intPart * 10 + (ch - 48);
              digits++;
              if (hasDot) fracDigits++;
              if (digits > 15) ok = false;
            } else if (ch === 46 && !hasDot) {
              hasDot = true;
            } else {
              ok = false;
            }
          }
        }
        if (i === len) {
          pos = len;
          hitEOF = true;
        }
        if (ok) {
          cellValue = hasDot && fracDigits > 0 ? intPart / POW10_F64[fracDigits]! : intPart;
        } else {
          const num = parseNumberFromString(text, cellStart, i);
          cellValue = num !== undefined ? num : sliceStr(text, cellStart, i);
        }
      } else {
        const cellStart = pos;
        let cellEnd = len;
        let i = pos;
        for (; i < len; i++) {
          const ch = text.charCodeAt(i);
          if (ch === delim0) {
            cellEnd = i;
            pos = i + 1;
            break;
          }
          if (ch === 10) {
            cellEnd = i;
            pos = i + 1;
            hitEOL = true;
            break;
          }
        }
        if (i === len) {
          pos = len;
          hitEOF = true;
        }

        if (needHeader) {
          cellValue = sliceStr(text, cellStart, cellEnd);
        } else if (compiledCasts !== null) {
          const raw = sliceStr(text, cellStart, cellEnd);
          cellValue = col < compiledCasts.length ? compiledCasts[col]!(raw) : raw;
        } else if (castBool) {
          cellValue = cellStart < cellEnd ? castUnquotedNonEmpty(text, cellStart, cellEnd) : "";
        } else {
          cellValue = sliceStr(text, cellStart, cellEnd);
        }
      }

      if (vals !== null) {
        if (col < headerLen) vals[col] = cellValue;
      } else {
        row!.push(cellValue);
      }
      col++;

      if (hitEOL || hitEOF) break;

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
      headerLen = hdrs.length;
      rowBuilder = createObjectRowBuilder(hdrs);
      const rawReader = createStringUnquotedRawRowReader(hdrs);
      scratchValues = new Array(headerLen);
      needHeader = false;
      if (streamState !== undefined) {
        streamState.headers = hdrs;
        streamState.rowBuilder = rowBuilder;
        streamState.rawReader = rawReader;
        streamState.scratchValues = scratchValues;
        streamState.headerLen = headerLen;
        streamState.needHeader = false;
      }
      if (pos < len && text.indexOf(QUOTE_CHAR, pos) === -1) {
        return parseUnquotedStandard(
          text,
          pos,
          delim,
          false,
          null,
          castBool,
          compiledCasts,
          callback,
          out,
          rowIndex,
          0,
          hdrs,
          rowBuilder,
          rawReader,
          scratchValues,
          streamState
        );
      }
      continue;
    }

    if (vals !== null) {
      while (col < headerLen) vals[col++] = undefined;
      const obj = rowBuilder!(vals);
      if (out !== null) out.push(obj);
      else callback!(obj, rowIndex++);
    } else {
      if (out !== null) out.push(row!);
      else callback!(row!, rowIndex++);
      if (rowIndex === 1 && pos < len && text.indexOf(QUOTE_CHAR, pos) === -1) {
        return parseUnquotedStandard(
          text,
          pos,
          delim,
          false,
          null,
          castBool,
          compiledCasts,
          callback,
          out,
          rowIndex,
          col,
          null,
          null,
          null,
          null,
          streamState
        );
      }
    }
  }

  return out ?? undefined;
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

function parseGeneralFastCR(
  text: string,
  delim: string,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  callback?: (row: unknown, index: number) => void,
  initialOut?: unknown[] | null,
  existingRowBuilder?: ObjectRowBuilder | null,
  existingScratch?: unknown[] | null,
  existingHeaderLen?: number,
  streamState?: StringStreamState
): unknown[] | undefined {
  const len = text.length;
  const delim0 = delim.charCodeAt(0);
  const out: unknown[] | null = initialOut ?? (callback ? null : []);

  let headers: string[] | null = streamState?.headers ?? null;
  let rowBuilder: ObjectRowBuilder | null = existingRowBuilder ?? null;
  let rawReader: StringUnquotedRawRowReader | null = streamState?.rawReader ?? null;
  let castReader: StringUnquotedCastRowReader | null = streamState?.castReader ?? null;
  let colKinds: Int32Array | null = streamState?.colKinds ?? null;
  let sampleCount = streamState?.sampleCount ?? 0;
  let headerLen = existingHeaderLen ?? 0;
  let scratchValues: unknown[] | null = existingScratch ?? null;
  if (rowBuilder === null && initialHeaders !== null) {
    headers = initialHeaders.slice();
    rowBuilder = createObjectRowBuilder(headers);
    rawReader = createStringUnquotedRawRowReader(headers);
    headerLen = headers.length;
    scratchValues = new Array(headerLen);
    colKinds = new Int32Array(headerLen);
  } else if (rowBuilder !== null && colKinds === null && headerLen > 0) {
    colKinds = new Int32Array(headerLen);
  }
  let needHeader = hasHeader && rowBuilder === null;

  let pos = 0;
  let rowIndex = 0;
  let nextQuote = text.indexOf(QUOTE_CHAR, 0);
  let trySimpleQuotes = !castBool && compiledCasts === null &&
    delim0 !== QUOTE_CODE && delim0 !== 10 && delim0 !== 13;
  let lfIdx = -1;
  let crIdx = -1;

  while (pos < len) {
    const ch0 = text.charCodeAt(pos);
    if (ch0 === 10) {
      pos++;
      continue;
    }
    if (ch0 === 13) {
      pos += pos + 1 < len && text.charCodeAt(pos + 1) === 10 ? 2 : 1;
      continue;
    }

    if (nextQuote !== -1 && nextQuote < pos) {
      nextQuote = text.indexOf(QUOTE_CHAR, pos);
    }

    if (lfIdx < pos) {
      const o = text.indexOf("\n", pos);
      lfIdx = o === -1 ? len : o;
    }
    if (crIdx < pos) {
      const o = text.indexOf("\r", pos);
      crIdx = o === -1 ? len : o;
    }
    let lineEnd = Math.min(crIdx, lfIdx);
    let nextLinePos = Math.min(len, lineEnd + (lfIdx === crIdx + 1 ? 2 : 1));

    // Whole-row unquoted JIT fast path for quote-free CRLF/CR/LF rows
    if (
      rowBuilder !== null &&
      !needHeader &&
      compiledCasts === null &&
      (nextQuote === -1 || nextQuote >= lineEnd)
    ) {
      if (!castBool && rawReader !== null) {
        const obj = rawReader(text, delim, pos, lineEnd);
        if (obj !== null) {
          if (out !== null) out.push(obj);
          else callback!(obj, rowIndex++);
          pos = nextLinePos;
          continue;
        }
      } else if (castBool && sampleCount >= SAMPLE_ROWS && headers !== null) {
        if (castReader === null && colKinds !== null) {
          castReader = createStringUnquotedCastRowReader(headers, colKinds);
          if (streamState !== undefined) streamState.castReader = castReader;
        }
        if (castReader !== null) {
          const obj = castReader(
            text,
            delim,
            pos,
            lineEnd,
            parseNumberFromString,
            parseBooleanFromString,
            CAST_LEAD
          );
          if (obj !== null) {
            if (out !== null) out.push(obj);
            else callback!(obj, rowIndex++);
            pos = nextLinePos;
            continue;
          }
        }
      }
    }

    if (trySimpleQuotes && headerLen > 1 && rowBuilder !== null && nextQuote !== -1 && nextQuote < lineEnd) {
      if (readRawQuotedLine(text, delim, pos, lineEnd, scratchValues!, headerLen)) {
        const obj = rowBuilder(scratchValues!);
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
        pos = nextLinePos;
        continue;
      }
      // Multiline and escaped records need the general parser for this chunk.
      trySimpleQuotes = false;
    }

    const useScratch = rowBuilder !== null && !needHeader;
    const vals = useScratch ? scratchValues! : null;
    const row: unknown[] | null = useScratch ? null : [];
    let col = 0;

    while (true) {
      let cellValue: unknown;
      let hitEOL = false;
      let hitEOF = false;
      const c0 = pos < len ? text.charCodeAt(pos) : -1;

      if (c0 === QUOTE_CODE) {
        const contentStart = pos + 1;
        let scan = contentStart;
        let hasEscaped = false;
        let contentEnd = len;
        let afterQuote = len;

        while (true) {
          const qIdx = text.indexOf(QUOTE_CHAR, scan);
          if (qIdx === -1) {
            contentEnd = len;
            afterQuote = len;
            break;
          }
          if (qIdx + 1 < len && text.charCodeAt(qIdx + 1) === QUOTE_CODE) {
            hasEscaped = true;
            scan = qIdx + 2;
            continue;
          }
          contentEnd = qIdx;
          afterQuote = qIdx + 1;
          break;
        }

        let strVal = unescapeQuoted(text, contentStart, contentEnd, hasEscaped);

        if (afterQuote < len) {
          const nextCh = text.charCodeAt(afterQuote);
          if (nextCh === delim0) {
            pos = afterQuote + 1;
          } else if (nextCh === 10) {
            pos = afterQuote + 1;
            hitEOL = true;
          } else if (nextCh === 13) {
            pos =
              afterQuote + 1 < len && text.charCodeAt(afterQuote + 1) === 10
                ? afterQuote + 2
                : afterQuote + 1;
            hitEOL = true;
          } else {
            const tailStart = afterQuote;
            while (afterQuote < len) {
              const ch = text.charCodeAt(afterQuote);
              if (ch === delim0) {
                strVal += text.slice(tailStart, afterQuote);
                pos = afterQuote + 1;
                break;
              }
              if (ch === 10) {
                strVal += text.slice(tailStart, afterQuote);
                pos = afterQuote + 1;
                hitEOL = true;
                break;
              }
              if (ch === 13) {
                strVal += text.slice(tailStart, afterQuote);
                pos =
                  afterQuote + 1 < len && text.charCodeAt(afterQuote + 1) === 10
                    ? afterQuote + 2
                    : afterQuote + 1;
                hitEOL = true;
                break;
              }
              afterQuote++;
            }
            if (afterQuote >= len) {
              strVal += text.slice(tailStart, len);
              pos = len;
              hitEOF = true;
            }
          }
        } else {
          pos = len;
          hitEOF = true;
        }

        if (!hitEOL && !hitEOF && pos > lineEnd) {
          if (lfIdx < pos) {
            const o = text.indexOf("\n", pos);
            lfIdx = o === -1 ? len : o;
          }
          if (crIdx < pos) {
            const o = text.indexOf("\r", pos);
            crIdx = o === -1 ? len : o;
          }
          lineEnd = Math.min(crIdx, lfIdx);
          nextLinePos = Math.min(len, lineEnd + (lfIdx === crIdx + 1 ? 2 : 1));
        }

        if (!needHeader && compiledCasts !== null && col < compiledCasts.length) {
          cellValue = compiledCasts[col]!(strVal);
        } else {
          cellValue = strVal;
        }
      } else {
        const cellStart = pos;
        const dIdx = text.indexOf(delim, pos);
        let cellEnd: number;
        if (dIdx !== -1 && dIdx < lineEnd) {
          cellEnd = dIdx;
          pos = dIdx + 1;
        } else {
          cellEnd = lineEnd;
          if (lineEnd < len) {
            pos = nextLinePos;
            hitEOL = true;
          } else {
            pos = len;
            hitEOF = true;
          }
        }

        if (needHeader) {
          cellValue = cellStart < cellEnd ? sliceStr(text, cellStart, cellEnd) : "";
        } else if (compiledCasts !== null) {
          const raw = cellStart < cellEnd ? sliceStr(text, cellStart, cellEnd) : "";
          cellValue = col < compiledCasts.length ? compiledCasts[col]!(raw) : raw;
        } else if (castBool) {
          if (cellStart >= cellEnd) {
            cellValue = "";
          } else if (sampleCount >= SAMPLE_ROWS && colKinds !== null && col < colKinds.length) {
            cellValue = castCellByKind(text, cellStart, cellEnd, colKinds[col]!);
          } else {
            cellValue = castUnquotedNonEmpty(text, cellStart, cellEnd);
          }
        } else {
          cellValue = cellStart < cellEnd ? sliceStr(text, cellStart, cellEnd) : "";
        }
      }

      if (vals !== null) {
        if (col < headerLen) vals[col] = cellValue;
      } else {
        row!.push(cellValue);
      }
      col++;

      if (hitEOL || hitEOF) break;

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
      rowBuilder = createObjectRowBuilder(hdrs);
      rawReader = createStringUnquotedRawRowReader(hdrs);
      scratchValues = new Array(headerLen);
      colKinds = new Int32Array(headerLen);
      needHeader = false;
      if (streamState !== undefined) {
        streamState.headers = hdrs;
        streamState.rowBuilder = rowBuilder;
        streamState.rawReader = rawReader;
        streamState.colKinds = colKinds;
        streamState.scratchValues = scratchValues;
        streamState.headerLen = headerLen;
        streamState.needHeader = false;
      }
      if (pos < len && text.indexOf(QUOTE_CHAR, pos) === -1) {
        return parseUnquotedStandard(
          text,
          pos,
          delim,
          false,
          null,
          castBool,
          compiledCasts,
          callback,
          out,
          rowIndex,
          0,
          hdrs,
          rowBuilder,
          rawReader,
          scratchValues,
          streamState
        );
      }
      continue;
    }

    if (vals !== null) {
      if (castBool && compiledCasts === null && sampleCount < SAMPLE_ROWS && colKinds !== null) {
        const lim = col < headerLen ? col : headerLen;
        for (let ci = 0; ci < lim; ci++) {
          colKinds[ci] = mergeColumnKind(colKinds[ci]!, inferValueKind(vals[ci] as CSVCell));
        }
        sampleCount++;
        if (streamState !== undefined) streamState.sampleCount = sampleCount;
      }
      while (col < headerLen) vals[col++] = undefined;
      const obj = rowBuilder!(vals);
      if (out !== null) out.push(obj);
      else callback!(obj, rowIndex++);
    } else {
      if (out !== null) out.push(row!);
      else callback!(row!, rowIndex++);
      if (rowIndex === 1 && pos < len && text.indexOf(QUOTE_CHAR, pos) === -1) {
        return parseUnquotedStandard(
          text,
          pos,
          delim,
          false,
          null,
          castBool,
          compiledCasts,
          callback,
          out,
          rowIndex,
          col,
          null,
          null,
          null,
          null,
          streamState
        );
      }
    }
  }

  return out ?? undefined;
}

function parseGeneralSlow(
  text: string,
  delim: string,
  lineDelimiter: string,
  standardNewline: boolean,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  callback?: (row: unknown, index: number) => void,
  initialOut?: unknown[] | null,
  existingRowBuilder?: ObjectRowBuilder | null,
  existingScratch?: unknown[] | null,
  existingHeaderLen?: number,
  streamState?: StringStreamState
): unknown[] | undefined {
  const len = text.length;
  const delimLen = delim.length;
  const delim0 = delim.charCodeAt(0);
  const nlLen = lineDelimiter.length;
  const nl0 = lineDelimiter.charCodeAt(0);
  const out: unknown[] | null = initialOut ?? (callback ? null : []);

  let rowBuilder: ObjectRowBuilder | null = existingRowBuilder ?? null;
  let headerLen = existingHeaderLen ?? 0;
  let scratchValues: unknown[] | null = existingScratch ?? null;
  if (rowBuilder === null && initialHeaders !== null) {
    const hdrs = initialHeaders.slice();
    rowBuilder = createObjectRowBuilder(hdrs);
    headerLen = hdrs.length;
    scratchValues = new Array(headerLen);
  }
  let needHeader = hasHeader && rowBuilder === null;

  let pos = 0;
  let rowIndex = 0;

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

    const useScratch = rowBuilder !== null && !needHeader;
    const vals = useScratch ? scratchValues! : null;
    const row: unknown[] | null = useScratch ? null : [];
    let col = 0;

    while (true) {
      let cellValue: unknown;
      let hitEOL = false;
      let hitEOF = false;

      if (pos < len && text.charCodeAt(pos) === QUOTE_CODE) {
        const contentStart = pos + 1;
        let scan = contentStart;
        let hasEscaped = false;
        let contentEnd = len;
        let afterQuote = len;

        while (true) {
          const qIdx = text.indexOf(QUOTE_CHAR, scan);
          if (qIdx === -1) {
            contentEnd = len;
            afterQuote = len;
            break;
          }
          if (qIdx + 1 < len && text.charCodeAt(qIdx + 1) === QUOTE_CODE) {
            hasEscaped = true;
            scan = qIdx + 2;
            continue;
          }
          contentEnd = qIdx;
          afterQuote = qIdx + 1;
          break;
        }

        let strVal = unescapeQuoted(text, contentStart, contentEnd, hasEscaped);

        const tailStart = afterQuote;
        while (afterQuote < len) {
          const ch = text.charCodeAt(afterQuote);
          if (ch === delim0 && (delimLen === 1 || text.startsWith(delim, afterQuote))) {
            if (afterQuote > tailStart) {
              strVal += text.slice(tailStart, afterQuote);
            }
            pos = afterQuote + delimLen;
            break;
          }
          if (standardNewline) {
            if (ch === 10) {
              if (afterQuote > tailStart) strVal += text.slice(tailStart, afterQuote);
              pos = afterQuote + 1;
              hitEOL = true;
              break;
            }
            if (ch === 13) {
              if (afterQuote > tailStart) strVal += text.slice(tailStart, afterQuote);
              pos =
                afterQuote + 1 < len && text.charCodeAt(afterQuote + 1) === 10
                  ? afterQuote + 2
                  : afterQuote + 1;
              hitEOL = true;
              break;
            }
          } else if (ch === nl0 && text.startsWith(lineDelimiter, afterQuote)) {
            if (afterQuote > tailStart) strVal += text.slice(tailStart, afterQuote);
            pos = afterQuote + nlLen;
            hitEOL = true;
            break;
          }
          afterQuote++;
        }

        if (afterQuote >= len) {
          if (afterQuote > tailStart) strVal += text.slice(tailStart, len);
          pos = len;
          hitEOF = true;
        }

        if (!needHeader && compiledCasts !== null && col < compiledCasts.length) {
          cellValue = compiledCasts[col]!(strVal);
        } else {
          cellValue = strVal;
        }
      } else {
        const cellStart = pos;
        let cellEnd = len;

        while (pos < len) {
          const ch = text.charCodeAt(pos);
          if (ch === delim0 && (delimLen === 1 || text.startsWith(delim, pos))) {
            cellEnd = pos;
            pos += delimLen;
            break;
          }
          if (standardNewline) {
            if (ch === 10) {
              cellEnd = pos;
              pos += 1;
              hitEOL = true;
              break;
            }
            if (ch === 13) {
              cellEnd = pos;
              pos += pos + 1 < len && text.charCodeAt(pos + 1) === 10 ? 2 : 1;
              hitEOL = true;
              break;
            }
          } else if (ch === nl0 && text.startsWith(lineDelimiter, pos)) {
            cellEnd = pos;
            pos += nlLen;
            hitEOL = true;
            break;
          }
          pos++;
        }

        if (pos >= len && !hitEOL && cellEnd === len) {
          hitEOF = true;
        }

        if (needHeader) {
          cellValue = text.slice(cellStart, cellEnd);
        } else if (compiledCasts !== null) {
          const raw = text.slice(cellStart, cellEnd);
          cellValue = col < compiledCasts.length ? compiledCasts[col]!(raw) : raw;
        } else if (castBool) {
          cellValue = cellStart < cellEnd ? castUnquotedNonEmpty(text, cellStart, cellEnd) : "";
        } else {
          cellValue = text.slice(cellStart, cellEnd);
        }
      }

      if (vals !== null) {
        if (col < headerLen) vals[col] = cellValue;
      } else {
        row!.push(cellValue);
      }
      col++;

      if (hitEOL || hitEOF) break;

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
      headerLen = hdrs.length;
      rowBuilder = createObjectRowBuilder(hdrs);
      scratchValues = new Array(headerLen);
      needHeader = false;
      if (streamState !== undefined) {
        streamState.headers = hdrs;
        streamState.rowBuilder = rowBuilder;
        streamState.rawReader = createStringUnquotedRawRowReader(hdrs);
        streamState.scratchValues = scratchValues;
        streamState.headerLen = headerLen;
        streamState.needHeader = false;
      }
      if (standardNewline && delimLen === 1 && pos < len && text.indexOf(QUOTE_CHAR, pos) === -1) {
        return parseUnquotedStandard(
          text,
          pos,
          delim,
          false,
          null,
          castBool,
          compiledCasts,
          callback,
          out,
          rowIndex,
          0,
          hdrs,
          rowBuilder,
          createStringUnquotedRawRowReader(hdrs),
          scratchValues,
          streamState
        );
      }
      continue;
    }

    if (vals !== null) {
      while (col < headerLen) vals[col++] = undefined;
      const obj = rowBuilder!(vals);
      if (out !== null) out.push(obj);
      else callback!(obj, rowIndex++);
    } else {
      if (out !== null) out.push(row!);
      else callback!(row!, rowIndex++);
      if (
        rowIndex === 1 &&
        standardNewline &&
        delimLen === 1 &&
        pos < len &&
        text.indexOf(QUOTE_CHAR, pos) === -1
      ) {
        return parseUnquotedStandard(
          text,
          pos,
          delim,
          false,
          null,
          castBool,
          compiledCasts,
          callback,
          out,
          rowIndex,
          col,
          null,
          null,
          null,
          null,
          streamState
        );
      }
    }
  }

  return out ?? undefined;
}

function parseStringAnalytics(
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
    if (standardNewline && delimLen === 1 && !needHeader) {
      if (cr === len) {
        lineEnd = nextSeparatorOffset(text, "\n", pos);
      } else {
        if (cr < pos) cr = nextSeparatorOffset(text, "\r", pos);
        if (lf < pos) lf = nextSeparatorOffset(text, "\n", pos);
        lineEnd = Math.min(cr, lf);
      }
      nextPos = lineEnd + (text.charCodeAt(lineEnd) === 13 && text.charCodeAt(lineEnd + 1) === 10 ? 2 : 1);

      if (nextQuote === -1 || nextQuote >= lineEnd) {
        const vals = scratchValues ?? [];
        let col = 0;
        let cur = pos;
        const stopAfter = keepMask !== null ? maxKeep : -1;

        if (keepMask !== null && maxKeep < 0) {
          // Projection requests 0 existing columns (e.g. columns: [] or all missing)
          col = 0;
        } else {
          while (true) {
            const dIdx = text.indexOf(delim, cur);
            const isLast = dIdx === -1 || dIdx >= lineEnd;
            const cellEnd = isLast ? lineEnd : dIdx;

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
                  val = castUnquotedNonEmpty(text, cur, cellEnd);
                }
              } else {
                val = cur < cellEnd ? text.slice(cur, cellEnd) : "";
              }
              vals[col] = val;
            }
            col++;
            if (isLast || (stopAfter >= 0 && col > stopAfter)) break;
            cur = dIdx + 1;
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

    if (delim0 === QUOTE_CODE || delim0 === 10 || delim0 === 13) lineEnd = -1;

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

      if (pos < len && text.charCodeAt(pos) === QUOTE_CODE) {
        const contentStart = pos + 1;
        let scan = contentStart;
        let hasEscaped = false;
        let contentEnd = len;
        let afterQuote = len;

        while (true) {
          const qIdx = text.indexOf(QUOTE_CHAR, scan);
          if (qIdx === -1) {
            contentEnd = len;
            afterQuote = len;
            break;
          }
          if (qIdx + 1 < len && text.charCodeAt(qIdx + 1) === QUOTE_CODE) {
            hasEscaped = true;
            scan = qIdx + 2;
            continue;
          }
          contentEnd = qIdx;
          afterQuote = qIdx + 1;
          break;
        }

        const tailStart = afterQuote;
        let tailEnd = afterQuote;
        while (afterQuote < len) {
          const ch = text.charCodeAt(afterQuote);
          if (ch === delim0 && (delimLen === 1 || text.startsWith(delim, afterQuote))) {
            tailEnd = afterQuote;
            pos = afterQuote + delimLen;
            break;
          }
          if (standardNewline) {
            if (ch === 10) {
              tailEnd = afterQuote;
              pos = afterQuote + 1;
              hitEOL = true;
              break;
            }
            if (ch === 13) {
              tailEnd = afterQuote;
              pos =
                afterQuote + 1 < len && text.charCodeAt(afterQuote + 1) === 10
                  ? afterQuote + 2
                  : afterQuote + 1;
              hitEOL = true;
              break;
            }
          } else if (ch === nl0 && text.startsWith(lineDelimiter, afterQuote)) {
            tailEnd = afterQuote;
            pos = afterQuote + nlLen;
            hitEOL = true;
            break;
          }
          afterQuote++;
        }

        if (afterQuote >= len) {
          tailEnd = len;
          pos = len;
          hitEOF = true;
        }

        if (keep) {
          let strVal = unescapeQuoted(text, contentStart, contentEnd, hasEscaped);
          if (tailEnd > tailStart) strVal += text.slice(tailStart, tailEnd);
          if (!needHeader && compiledCasts !== null && col < compiledCasts.length) {
            cellValue = compiledCasts[col]!(strVal);
          } else {
            cellValue = strVal;
          }
        }
      } else {
        const cellStart = pos;
        let cellEnd = len;

        if (pos <= lineEnd) {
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
            if (standardNewline) {
              if (ch === 10) {
                cellEnd = pos;
                pos += 1;
                hitEOL = true;
                break;
              }
              if (ch === 13) {
                cellEnd = pos;
                pos += pos + 1 < len && text.charCodeAt(pos + 1) === 10 ? 2 : 1;
                hitEOL = true;
                break;
              }
            } else if (ch === nl0 && text.startsWith(lineDelimiter, pos)) {
              cellEnd = pos;
              pos += nlLen;
              hitEOL = true;
              break;
            }
            pos++;
          }
        }

        if (pos >= len && !hitEOL && cellEnd === len) {
          hitEOF = true;
        }

        if (keep) {
          if (needHeader) {
            cellValue = text.slice(cellStart, cellEnd);
          } else if (compiledCasts !== null) {
            const raw = text.slice(cellStart, cellEnd);
            cellValue = col < compiledCasts.length ? compiledCasts[col]!(raw) : raw;
          } else if (castBool) {
            if (cellStart >= cellEnd) {
              cellValue = "";
            } else if (sampleCount >= SAMPLE_ROWS && colKinds !== null && col < colKinds.length) {
              cellValue = castCellByKind(text, cellStart, cellEnd, colKinds[col]!);
            } else {
              cellValue = castUnquotedNonEmpty(text, cellStart, cellEnd);
            }
          } else {
            cellValue = text.slice(cellStart, cellEnd);
          }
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
  if (text.length === 0) return;

  const compiledCasts = compileParseCasts(options.cast, deserialize);
  const castBool = options.cast !== false && compiledCasts === null;
  const delim = options.cellDelimiter;
  const nl = options.lineDelimiter;
  const standardNewline = nl === "\r\n" || nl === "\n" || nl === "\r";

  if (streamState.requestedColumns !== null) {
    parseStringAnalytics(
      text,
      delim,
      nl,
      standardNewline,
      streamState.needHeader,
      null,
      castBool,
      compiledCasts,
      streamState.requestedColumns,
      null,
      streamState.cb,
      streamState
    );
    return;
  }

  if (standardNewline && delim.length === 1) {
    if (text.indexOf(QUOTE_CHAR) === -1) {
      parseUnquotedStandard(
        text,
        0,
        delim,
        streamState.needHeader,
        null,
        castBool,
        compiledCasts,
        streamState.cb,
        streamState.out,
        0,
        streamState.expectedCols,
        streamState.headers,
        streamState.rowBuilder,
        streamState.rawReader,
        streamState.scratchValues,
        streamState
      );
      return;
    }
    if (text.indexOf("\r") === -1) {
      parseGeneralFastLF(
        text,
        delim,
        streamState.needHeader,
        null,
        castBool,
        compiledCasts,
        streamState.cb,
        streamState.out,
        streamState.rowBuilder,
        streamState.scratchValues,
        streamState.headerLen,
        streamState
      );
      return;
    }
    parseGeneralFastCR(
      text,
      delim,
      streamState.needHeader,
      null,
      castBool,
      compiledCasts,
      streamState.cb,
      streamState.out,
      streamState.rowBuilder,
      streamState.scratchValues,
      streamState.headerLen,
      streamState
    );
    return;
  }

  parseGeneralSlow(
    text,
    delim,
    nl,
    standardNewline,
    streamState.needHeader,
    null,
    castBool,
    compiledCasts,
    streamState.cb,
    streamState.out,
    streamState.rowBuilder,
    streamState.scratchValues,
    streamState.headerLen,
    streamState
  );
}

export function parseString(
  rawText: string,
  options: ResolvedParseOptions,
  deserialize: CSVDeserializeMap,
  callback?: (row: unknown, index: number) => void
): unknown {
  const text = rawText.charCodeAt(0) === 0xfeff ? rawText.slice(1) : rawText;

  const hasHeader = options.header === true || Array.isArray(options.header);
  const initialHeaders = Array.isArray(options.header) ? options.header : null;
  const requestedColumns = hasHeader && options.columns !== undefined ? options.columns : null;
  const isColumnar = !callback && options.layout === "columns";

  if (text.length === 0 || isBlankString(text)) {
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

  if (requestedColumns !== null || isColumnar) {
    const columnar = isColumnar ? new ColumnarCollector(hasHeader, castBool || compiledCasts !== null) : null;
    return parseStringAnalytics(
      text,
      delim,
      nl,
      standardNewline,
      hasHeader,
      initialHeaders,
      castBool,
      compiledCasts,
      requestedColumns,
      columnar,
      callback
    );
  }

  if (standardNewline && delim.length === 1) {
    if (text.indexOf(QUOTE_CHAR) === -1) {
      return parseUnquotedStandard(
        text,
        0,
        delim,
        hasHeader,
        initialHeaders,
        castBool,
        compiledCasts,
        callback,
        null,
        0,
        0,
        null,
        null,
        null,
        null
      );
    }
    if (text.indexOf("\r") === -1) {
      return parseGeneralFastLF(
        text,
        delim,
        hasHeader,
        initialHeaders,
        castBool,
        compiledCasts,
        callback
      );
    }
    return parseGeneralFastCR(
      text,
      delim,
      hasHeader,
      initialHeaders,
      castBool,
      compiledCasts,
      callback
    );
  }

  return parseGeneralSlow(
    text,
    delim,
    nl,
    standardNewline,
    hasHeader,
    initialHeaders,
    castBool,
    compiledCasts,
    callback
  );
}
