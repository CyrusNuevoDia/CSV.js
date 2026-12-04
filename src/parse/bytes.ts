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
  POW10_F64,
  castUnquotedBytes,
  compileParseCasts,
  inferValueKind,
  mergeColumnKind,
  parseBooleanFromBytes,
  parseNumberFromBytes,
  type CompiledParseCastFn,
} from "./cast";
import {
  createObjectRowBuilder,
  createWASMColumnarChunkReader,
  createWASMProjectedRowChunkReader,
  createWASMQuotedCastChunkReader,
  createWASMQuotedRawChunkReader,
  createWASMUnquotedCastChunkReader,
  createWASMUnquotedRawChunkReader,
  findNextQuoteEvent,
  type CompiledWASMColumnarReader,
  type CompiledWASMRowChunkReader,
  type ObjectRowBuilder,
  type WASMUnquotedRawChunkReader,
} from "./row-builder";
import { parseString } from "./string";
import { skipRowsBytes as skipRowsBytesJS, skipRowsString as skipRowsStringJS, type SkipState } from "./skip";
import type { CSVCell, CSVDeserializeMap, ResolvedParseOptions } from "../types";
import {
  WASM_CHUNK_SIZE,
  WASM_CROSSOVER_BYTES,
  WASM_INPUT_OFFSET,
  getWASMSIMDScanner,
  type WASMSIMDScanner,
} from "./wasm-simd";

const UTF8_DECODER = new TextDecoder("utf-8");
const ASCII_DECODER = new TextDecoder("ascii");
const LATIN1_DECODER = new TextDecoder("latin1");
const HAS_NODE_BUFFER = typeof Buffer !== "undefined";
const USE_SUBSTRING = typeof (globalThis as Record<string, unknown>).Bun !== "undefined";
const SAMPLE_ROWS = 10;
const CALLBACK_BLOCK_SIZE = 32640; // < 32 KiB including StringImpl header, 64B-aligned

function allocBytes(size: number): Uint8Array {
  return HAS_NODE_BUFFER ? Buffer.allocUnsafe(size) : new Uint8Array(size);
}

function copyIntoWASM(memoryU8: Uint8Array, bytes: Uint8Array, start: number, end: number): void {
  if (HAS_NODE_BUFFER && Buffer.isBuffer(bytes)) {
    (bytes as Buffer).copy(memoryU8, WASM_INPUT_OFFSET, start, end);
  } else {
    memoryU8.set(bytes.subarray(start, end), WASM_INPUT_OFFSET);
  }
}

function decodeASCIIChunk(bytes: Uint8Array, chunkStart: number, chunkEnd: number): string {
  if (chunkStart >= chunkEnd) return "";
  if (HAS_NODE_BUFFER) {
    if (Buffer.isBuffer(bytes)) {
      return (bytes as Buffer).toString("latin1", chunkStart, chunkEnd);
    }
    return Buffer.from(bytes.buffer, bytes.byteOffset + chunkStart, chunkEnd - chunkStart).toString("latin1");
  }
  return ASCII_DECODER.decode(bytes.subarray(chunkStart, chunkEnd));
}

function sliceStr(s: string, start: number, end: number): string {
  return USE_SUBSTRING ? s.substring(start, end) : s.slice(start, end);
}

function isRangeASCII(nonAsciiMap: Uint8Array, localStart: number, localEnd: number): boolean {
  if (localStart >= localEnd) return true;
  const b0 = localStart >>> 6;
  const b1 = (localEnd - 1) >>> 6;
  if (b0 === b1) return nonAsciiMap[b0] === 0;
  for (let b = b0; b <= b1; b++) {
    if (nonAsciiMap[b] !== 0) return false;
  }
  return true;
}

// A marked SIMD block can contain several ASCII fields beside one UTF-8 field.
// Checking the short field costs less than constructing a separate decoded string.
function isShortASCIIField(bytes: Uint8Array, start: number, end: number): boolean {
  if (end - start > 64) return false;
  for (let i = start; i < end; i++) {
    if (bytes[i]! >= 128) return false;
  }
  return true;
}

function stripBOMBytes(bytes: Uint8Array): Uint8Array {
  if (
    bytes.length >= 3 &&
    bytes[0] === 0xef &&
    bytes[1] === 0xbb &&
    bytes[2] === 0xbf
  ) {
    return bytes.subarray(3);
  }
  return bytes;
}

function isBlankBytes(bytes: Uint8Array): boolean {
  for (let i = 0, len = bytes.length; i < len; i++) {
    if (bytes[i]! > 32) return false;
  }
  return true;
}

function decodeUTF8(bytes: Uint8Array, start: number, end: number): string {
  if (start >= end) return "";
  return UTF8_DECODER.decode(bytes.subarray(start, end));
}

function decodeBufferUTF8(bytes: Uint8Array, start: number, end: number): string {
  // Match TextDecoder's BOM handling even when a quoted cell begins with a BOM.
  if (end - start >= 3 && bytes[start] === 0xef && bytes[start + 1] === 0xbb && bytes[start + 2] === 0xbf) {
    start += 3;
  }
  return (bytes as Buffer).toString("utf8", start, end);
}

function decodeQuotedBytes(
  bytes: Uint8Array,
  start: number,
  end: number,
  hasEscaped: boolean,
  decoder: (b: Uint8Array, s: number, e: number) => string
): string {
  const str = decoder(bytes, start, end);
  return hasEscaped ? str.replace(/""/g, '"') : str;
}

function recordSampledRowKinds(
  prevKinds: Int32Array | null,
  row: readonly unknown[],
  count: number,
  sampleCount: number
): Int32Array | null {
  // Skip row 0 in headerless array mode so an unparsed header row never taints numeric columns.
  if (sampleCount < 0) return prevKinds;
  let kinds = prevKinds;
  if (kinds === null || kinds.length < count) {
    const next = new Int32Array(count);
    if (kinds !== null) next.set(kinds);
    kinds = next;
  }
  for (let i = 0; i < count; i++) {
    kinds[i] = mergeColumnKind(kinds[i]!, inferValueKind(row[i] as CSVCell));
  }
  return kinds;
}

function castLeadCellBytes(
  bytes: Uint8Array,
  chunkStr: string,
  chunkStart: number,
  localStart: number,
  localEnd: number
): unknown {
  const absStart = chunkStart + localStart;
  const absEnd = chunkStart + localEnd;
  const ch = bytes[absStart]!;
  if (ch === 116 || ch === 102) {
    const b =
      (ch === 116 && absEnd - absStart === 4) || (ch === 102 && absEnd - absStart === 5)
        ? parseBooleanFromBytes(bytes, absStart, absEnd)
        : undefined;
    return b !== undefined ? b : sliceStr(chunkStr, localStart, localEnd);
  }
  const last = bytes[absEnd - 1]!;
  if ((last < 48 || last > 57) && last !== 46) {
    return sliceStr(chunkStr, localStart, localEnd);
  }
  const num = parseNumberFromBytes(bytes, absStart, absEnd);
  return num !== undefined ? num : sliceStr(chunkStr, localStart, localEnd);
}

function castLeadCellBytesUTF8(
  bytes: Uint8Array,
  chunkStr: string,
  chunkStart: number,
  localStart: number,
  localEnd: number,
  nonAsciiMap?: Uint8Array,
  decodeField?: (b: Uint8Array, start: number, end: number) => string
): unknown {
  const absStart = chunkStart + localStart;
  const absEnd = chunkStart + localEnd;
  const ch = bytes[absStart]!;
  if (ch === 116 || ch === 102) {
    const b =
      (ch === 116 && absEnd - absStart === 4) || (ch === 102 && absEnd - absStart === 5)
        ? parseBooleanFromBytes(bytes, absStart, absEnd)
        : undefined;
    if (b !== undefined) return b;
  } else {
    const last = bytes[absEnd - 1]!;
    if ((last >= 48 && last <= 57) || last === 46) {
      const num = parseNumberFromBytes(bytes, absStart, absEnd);
      if (num !== undefined) return num;
    }
  }
  return localEnd - localStart <= 64 &&
    nonAsciiMap !== undefined &&
    (nonAsciiMap[localStart >>> 6]! | nonAsciiMap[(localEnd - 1) >>> 6]!) === 0
    ? sliceStr(chunkStr, localStart, localEnd)
    : decodeField!(bytes, absStart, absEnd);
}

function growF64Column(fc: (Float64Array | null)[], j: number, need: number): Float64Array {
  const old = fc[j]!;
  let nc = old.length || 1024;
  while (nc < need) nc *= 2;
  const g = new Float64Array(nc);
  g.set(old);
  fc[j] = g;
  return g;
}

function growArrColumn(ac: (unknown[] | null)[], j: number, need: number): unknown[] {
  const arr = ac[j]!;
  let nc = arr.length || 1024;
  while (nc < need) nc *= 2;
  arr.length = nc;
  return arr;
}

function tryCastBytesByKind(
  bytes: Uint8Array,
  start: number,
  end: number,
  colKind: number
): number | boolean | undefined {
  if (colKind === COL_NUM) {
    const num = parseNumberFromBytes(bytes, start, end);
    if (num !== undefined) return num;
    return parseBooleanFromBytes(bytes, start, end);
  }
  if (colKind === COL_BOOL) {
    const b = parseBooleanFromBytes(bytes, start, end);
    if (b !== undefined) return b;
    return parseNumberFromBytes(bytes, start, end);
  }
  const lead = CAST_LEAD[bytes[start]!]!;
  if (lead === 1) {
    const last = bytes[end - 1]!;
    if ((last < 48 || last > 57) && last !== 46) return undefined;
    return parseNumberFromBytes(bytes, start, end);
  }
  if (lead === 2) return parseBooleanFromBytes(bytes, start, end);
  return undefined;
}

const STATE_CELL_START = 0;
const STATE_IN_QUOTE = 1;
const STATE_AFTER_QUOTE = 2;

interface WASMParseState {
  bytes: Uint8Array;
  totalLen: number;
  tapeU32: Uint32Array;
  nonAsciiMap: Uint8Array;
  out: unknown[] | null;
  callback: ((row: unknown, index: number) => void) | undefined;
  headers: string[] | null;
  needHeader: boolean;
  rowBuilder: ObjectRowBuilder | null;
  wasmRawReader: WASMUnquotedRawChunkReader | null;
  wasmQuotedRawReader: WASMUnquotedRawChunkReader | null;
  wasmQuotedRawCompiled: boolean;
  wasmQuotedCastReader: CompiledWASMRowChunkReader | null;
  wasmQuotedCastCompiled: boolean;
  wasmUtf8RawReader: WASMUnquotedRawChunkReader | null;
  wasmUtf8RawCompiled: boolean;
  wasmUtf8CastReader: CompiledWASMRowChunkReader | null;
  wasmUtf8CastCompiled: boolean;
  wasmProjRowReader: CompiledWASMRowChunkReader | null;
  wasmProjRowReaderQuoted: CompiledWASMRowChunkReader | null;
  wasmProjRowCompiled: boolean;
  wasmCastReader: CompiledWASMRowChunkReader | null;
  wasmCastReaderCompiled: boolean;
  batchCursor: number[] | Int32Array;
  headerLen: number;
  scratchValues: unknown[] | null;
  expectedCols: number;
  activeRow: unknown[];
  col: number;
  rowIndex: number;
  colKinds: Int32Array | null;
  sampleCount: number;
  state: number;
  cellStart: number;
  contentStart: number;
  contentEnd: number;
  tailStart: number;
  hasEscaped: boolean;
  skipPos: number;
  requestedColumns: readonly string[] | null;
  projection: ColumnProjection | null;
  keepMask: Uint8Array | null;
  columnar: ColumnarCollector | null;
  wasmColReader: CompiledWASMColumnarReader | null;
  wasmColReaderQuoted: CompiledWASMColumnarReader | null;
  wasmColReaderVersion: number;
}

function applyWASMHeaderRow(st: WASMParseState, headers: string[]): unknown[] {
  st.headers = headers;
  st.headerLen = headers.length;
  st.rowBuilder = createObjectRowBuilder(headers);
  st.wasmRawReader = createWASMUnquotedRawChunkReader(headers, st.out !== null);
  const scratch = new Array<unknown>(st.headerLen);
  st.scratchValues = scratch;
  st.needHeader = false;
  return scratch;
}

function applyWASMQuotedRawHeaderRow(st: WASMParseState, headers: string[]): unknown[] {
  const scratch = applyWASMHeaderRow(st, headers);
  st.wasmQuotedRawCompiled = true;
  st.wasmQuotedRawReader = createWASMQuotedRawChunkReader(st.headers!, st.out !== null);
  return scratch;
}

function parseChunkUnquotedRawASCII(
  st: WASMParseState,
  chunkStart: number,
  chunkEnd: number,
  eventCount: number
): void {
  const { bytes, totalLen, tapeU32, out, callback } = st;
  const chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);

  let rowBuilder = st.rowBuilder;
  let wasmRawReader = st.wasmRawReader;
  let needHeader = st.needHeader;
  let headerLen = st.headerLen;
  let expectedCols = st.expectedCols;
  let activeRow = st.activeRow;
  let col = st.col;
  let rowIndex = st.rowIndex;
  let skipPos = st.skipPos;
  let localCellStart = st.cellStart - chunkStart;

  for (let k = 0; k < eventCount; k++) {
    const ev = tapeU32[k]!;
    const localPos = ev >>> 2;
    const absPos = chunkStart + localPos;
    if (absPos === skipPos) {
      skipPos = -1;
      continue;
    }
    if (
      wasmRawReader !== null &&
      col === 0 &&
      localCellStart >= 0 &&
      k + headerLen <= eventCount
    ) {
      const cur = st.batchCursor;
      cur[0] = k;
      cur[1] = localCellStart;
      cur[2] = rowIndex;
      cur[3] = -1;
      wasmRawReader(chunkStr, bytes, chunkStart, totalLen, tapeU32, eventCount, cur, out, callback);
      if (cur[0]! > k) {
        k = cur[0]! - 1;
        localCellStart = cur[1]!;
        rowIndex = cur[2]!;
        if (cur[3]! !== -1) skipPos = cur[3]!;
        continue;
      }
    }
    const kind = ev & 3;
    if (kind === 0) {
      activeRow[col++] =
        localCellStart >= 0
          ? localCellStart === localPos
            ? ""
            : sliceStr(chunkStr, localCellStart, localPos)
          : decodeUTF8(bytes, chunkStart + localCellStart, absPos);
      localCellStart = localPos + 1;
    } else {
      let nextLocal = localPos + 1;
      if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
        skipPos = absPos + 1;
        nextLocal = localPos + 2;
      }
      if (col === 0 && localPos === localCellStart) {
        localCellStart = nextLocal;
        continue;
      }
      activeRow[col++] =
        localCellStart >= 0
          ? localCellStart === localPos
            ? ""
            : sliceStr(chunkStr, localCellStart, localPos)
          : decodeUTF8(bytes, chunkStart + localCellStart, absPos);

      if (needHeader) {
        activeRow = applyWASMHeaderRow(st, activeRow as string[]);
        headerLen = st.headerLen;
        rowBuilder = st.rowBuilder;
        wasmRawReader = st.wasmRawReader;
        needHeader = false;
      } else if (rowBuilder !== null) {
        while (col < headerLen) activeRow[col++] = undefined;
        const obj = rowBuilder(activeRow);
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
      } else {
        if (expectedCols === 0) expectedCols = col;
        else if (col < expectedCols) activeRow.length = col;
        if (out !== null) out.push(activeRow);
        else callback!(activeRow, rowIndex++);
        activeRow = new Array(expectedCols);
      }
      col = 0;
      localCellStart = nextLocal;
    }
  }

  st.needHeader = needHeader;
  st.expectedCols = expectedCols;
  st.activeRow = activeRow;
  st.col = col;
  st.rowIndex = rowIndex;
  st.skipPos = skipPos;
  st.cellStart = chunkStart + localCellStart;
}

function parseChunkUnquotedCastASCII(
  st: WASMParseState,
  chunkStart: number,
  chunkEnd: number,
  eventCount: number
): void {
  const { bytes, totalLen, tapeU32, out, callback } = st;
  let chunkStr: string | null = null;

  let needHeader = st.needHeader;
  let rowBuilder = st.rowBuilder;
  let headerLen = st.headerLen;
  let expectedCols = st.expectedCols;
  let activeRow = st.activeRow;
  let col = st.col;
  let rowIndex = st.rowIndex;
  let colKinds = st.colKinds;
  let sampleCount = st.sampleCount;
  let skipPos = st.skipPos;
  let localCellStart = st.cellStart - chunkStart;
  let k = 0;

  // Sampling phase: header row (if needed) + first 10 data rows
  for (; k < eventCount && sampleCount < SAMPLE_ROWS; k++) {
    const ev = tapeU32[k]!;
    const localPos = ev >>> 2;
    const absPos = chunkStart + localPos;
    if (absPos === skipPos) {
      skipPos = -1;
      continue;
    }
    const kind = ev & 3;
    let nextLocal = localPos + 1;
    if (kind !== 0) {
      if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
        skipPos = absPos + 1;
        nextLocal = localPos + 2;
      }
      if (col === 0 && localPos === localCellStart) {
        localCellStart = nextLocal;
        continue;
      }
    }

    let val: unknown;
    if (localCellStart < 0) {
      val = needHeader
        ? decodeUTF8(bytes, chunkStart + localCellStart, absPos)
        : castUnquotedBytes(bytes, chunkStart + localCellStart, absPos, decodeUTF8);
    } else if (localCellStart >= localPos) {
      val = "";
    } else {
      const casted = needHeader ? undefined : tryCastBytesByKind(bytes, chunkStart + localCellStart, absPos, 0);
      if (casted !== undefined) {
        val = casted;
      } else {
        if (chunkStr === null) chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
        val = sliceStr(chunkStr, localCellStart, localPos);
      }
    }
    activeRow[col++] = val;
    localCellStart = nextLocal;

    if (kind !== 0) {
      if (needHeader) {
        activeRow = applyWASMHeaderRow(st, activeRow as string[]);
        rowBuilder = st.rowBuilder;
        headerLen = st.headerLen;
        needHeader = false;
        col = 0;
        continue;
      }
      const limit = rowBuilder !== null && col > headerLen ? headerLen : col;
      colKinds = recordSampledRowKinds(colKinds, activeRow, limit, sampleCount);
      sampleCount++;
      if (rowBuilder !== null) {
        while (col < headerLen) activeRow[col++] = undefined;
        const obj = rowBuilder(activeRow);
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
      } else {
        if (expectedCols === 0) expectedCols = col;
        else if (col < expectedCols) activeRow.length = col;
        if (out !== null) out.push(activeRow);
        else callback!(activeRow, rowIndex++);
        activeRow = new Array(expectedCols);
      }
      col = 0;
    }
  }

  // Specialized hot loop (sampleCount >= SAMPLE_ROWS)
  if (k < eventCount) {
    const kinds = colKinds!;
    const kLen = kinds.length;
    const rowWidth = headerLen || expectedCols;
    if (!st.wasmCastReaderCompiled && rowWidth > 0) {
      st.wasmCastReader = createWASMUnquotedCastChunkReader(st.headers ?? rowWidth, kinds, out !== null);
      st.wasmCastReaderCompiled = true;
    }
    const wasmCastReader = st.wasmCastReader;
    if (wasmCastReader !== null && wasmCastReader.needsStr && chunkStr === null) {
      chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
    }

    for (; k < eventCount; k++) {
      const ev = tapeU32[k]!;
      const localPos = ev >>> 2;
      const absPos = chunkStart + localPos;
      if (absPos === skipPos) {
        skipPos = -1;
        continue;
      }
      if (
        wasmCastReader !== null &&
        col === 0 &&
        localCellStart >= 0 &&
        k + rowWidth <= eventCount
      ) {
        const cur = st.batchCursor;
        cur[0] = k;
        cur[1] = localCellStart;
        cur[2] = rowIndex;
        cur[3] = -1;
        wasmCastReader.fn(
          chunkStr,
          bytes,
          chunkStart,
          totalLen,
          tapeU32,
          eventCount,
          cur,
          out,
          callback,
          parseNumberFromBytes,
          parseBooleanFromBytes,
          CAST_LEAD,
          POW10_F64,
          castLeadCellBytes
        );
        if (cur[0]! > k) {
          k = cur[0]! - 1;
          localCellStart = cur[1]!;
          rowIndex = cur[2]!;
          if (cur[3]! !== -1) skipPos = cur[3]!;
          continue;
        }
      }
      const kind = ev & 3;
      let nextLocal = localPos + 1;
      if (kind !== 0) {
        if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
          skipPos = absPos + 1;
          nextLocal = localPos + 2;
        }
        if (col === 0 && localPos === localCellStart) {
          localCellStart = nextLocal;
          continue;
        }
      }

      let val: unknown;
      if (localCellStart < 0) {
        val = castUnquotedBytes(bytes, chunkStart + localCellStart, absPos, decodeUTF8);
      } else if (localCellStart >= localPos) {
        val = "";
      } else {
        const absStart = chunkStart + localCellStart;
        const ck = col < kLen ? kinds[col]! : 0;
        if (ck === COL_NUM) {
          const num = parseNumberFromBytes(bytes, absStart, absPos);
          if (num !== undefined) {
            val = num;
          } else {
            const b = parseBooleanFromBytes(bytes, absStart, absPos);
            if (b !== undefined) val = b;
            else {
              if (chunkStr === null) chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
              val = sliceStr(chunkStr, localCellStart, localPos);
            }
          }
        } else {
          const casted = tryCastBytesByKind(bytes, absStart, absPos, ck);
          if (casted !== undefined) {
            val = casted;
          } else {
            if (chunkStr === null) chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
            val = sliceStr(chunkStr, localCellStart, localPos);
          }
        }
      }

      activeRow[col++] = val;
      if (kind === 0) {
        localCellStart = localPos + 1;
        continue;
      }

      if (rowBuilder !== null) {
        while (col < headerLen) activeRow[col++] = undefined;
        const obj = rowBuilder(activeRow);
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
      } else {
        if (expectedCols === 0) expectedCols = col;
        else if (col < expectedCols) activeRow.length = col;
        if (out !== null) out.push(activeRow);
        else callback!(activeRow, rowIndex++);
        activeRow = new Array(expectedCols);
      }
      col = 0;
      localCellStart = nextLocal;
    }
  }

  st.needHeader = needHeader;
  st.expectedCols = expectedCols;
  st.activeRow = activeRow;
  st.col = col;
  st.rowIndex = rowIndex;
  st.colKinds = colKinds;
  st.sampleCount = sampleCount;
  st.skipPos = skipPos;
  st.cellStart = chunkStart + localCellStart;
}

function parseChunkQuotedRawASCII(
  st: WASMParseState,
  chunkStart: number,
  chunkEnd: number,
  eventCount: number
): void {
  const { bytes, totalLen, tapeU32, out, callback } = st;
  let needHeader = st.needHeader;
  let rowBuilder = st.rowBuilder;
  let headerLen = st.headerLen;
  if (!st.wasmQuotedRawCompiled && st.headers !== null) {
    st.wasmQuotedRawCompiled = true;
    st.wasmQuotedRawReader = createWASMQuotedRawChunkReader(st.headers, out !== null);
  }
  let quotedRawReader = st.wasmQuotedRawReader ?? st.wasmRawReader;
  const chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);

  let expectedCols = st.expectedCols;
  let activeRow = st.activeRow;
  let col = st.col;
  let rowIndex = st.rowIndex;

  let state = st.state;
  let cellStart = st.cellStart;
  let contentStart = st.contentStart;
  let contentEnd = st.contentEnd;
  let tailStart = st.tailStart;
  let hasEscaped = st.hasEscaped;
  let skipPos = st.skipPos;
  let colRowStart = st.cellStart;

  for (let k = 0; k < eventCount; k++) {
    const ev = tapeU32[k]!;
    const absPos = chunkStart + (ev >>> 2);
    if (absPos === skipPos) {
      skipPos = -1;
      continue;
    }
    if (
      !needHeader &&
      quotedRawReader !== null &&
      state === STATE_CELL_START &&
      col === 0 &&
      cellStart >= chunkStart &&
      k + (headerLen || expectedCols) <= eventCount
    ) {
      const cur = st.batchCursor;
      cur[0] = k;
      cur[1] = cellStart - chunkStart;
      cur[2] = rowIndex;
      cur[3] = -1;
      quotedRawReader(chunkStr, bytes, chunkStart, totalLen, tapeU32, eventCount, cur, out, callback, findNextQuoteEvent);
      if (cur[0]! > k) {
        k = cur[0]! - 1;
        cellStart = chunkStart + cur[1]!;
        rowIndex = cur[2]!;
        if (cur[3]! !== -1) skipPos = cur[3]!;
        continue;
      }
    }
    const kind = ev & 3;

    if (state === STATE_CELL_START) {
      if (kind === 3) {
        if (absPos === cellStart) {
          if (k + 2 < eventCount) {
            const ev1 = tapeU32[k + 1]!;
            const ev2 = tapeU32[k + 2]!;
            const local1 = ev1 >>> 2;
            const kind2 = ev2 & 3;
            if ((ev1 & 3) === 3 && kind2 <= 1 && (ev2 >>> 2) === local1 + 1) {
              const local0 = ev >>> 2;
              activeRow[col++] = local0 + 1 === local1 ? "" : sliceStr(chunkStr, local0 + 1, local1);
              cellStart = chunkStart + local1 + 2;
              k += 2;
              if (kind2 === 0) continue;
              if (needHeader) {
                activeRow = applyWASMQuotedRawHeaderRow(st, activeRow as string[]);
                rowBuilder = st.rowBuilder;
                headerLen = st.headerLen;
                quotedRawReader = st.wasmQuotedRawReader;
                needHeader = false;
              } else if (rowBuilder !== null) {
                while (col < headerLen) activeRow[col++] = undefined;
                const obj = rowBuilder(activeRow);
                if (out !== null) out.push(obj);
                else callback!(obj, rowIndex++);
              } else {
                if (expectedCols === 0) expectedCols = col;
                else if (col < expectedCols) activeRow.length = col;
                if (out !== null) out.push(activeRow);
                else callback!(activeRow, rowIndex++);
                activeRow = new Array(expectedCols);
              }
              col = 0;
              continue;
            }
          }
          state = STATE_IN_QUOTE;
          contentStart = absPos + 1;
          hasEscaped = false;
        }
        continue;
      }

      let nextCellStart = absPos + 1;
      if (kind !== 0) {
        if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
          skipPos = absPos + 1;
          nextCellStart = absPos + 2;
        }
        if (col === 0 && absPos === cellStart) {
          cellStart = nextCellStart;
          continue;
        }
      }

      activeRow[col++] =
        cellStart >= absPos
          ? ""
          : cellStart >= chunkStart
            ? sliceStr(chunkStr, cellStart - chunkStart, absPos - chunkStart)
            : decodeUTF8(bytes, cellStart, absPos);
      cellStart = nextCellStart;
      if (kind === 0) continue;

      if (needHeader) {
        activeRow = applyWASMQuotedRawHeaderRow(st, activeRow as string[]);
        rowBuilder = st.rowBuilder;
        headerLen = st.headerLen;
        quotedRawReader = st.wasmQuotedRawReader;
        needHeader = false;
      } else if (rowBuilder !== null) {
        while (col < headerLen) activeRow[col++] = undefined;
        const obj = rowBuilder(activeRow);
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
      } else {
        if (expectedCols === 0) expectedCols = col;
        else if (col < expectedCols) activeRow.length = col;
        if (out !== null) out.push(activeRow);
        else callback!(activeRow, rowIndex++);
        activeRow = new Array(expectedCols);
      }
      col = 0;
      continue;
    }

    if (state === STATE_IN_QUOTE) {
      if (kind === 3) {
        if (absPos + 1 < totalLen && bytes[absPos + 1] === 34) {
          hasEscaped = true;
          skipPos = absPos + 1;
        } else {
          contentEnd = absPos;
          tailStart = absPos + 1;
          state = STATE_AFTER_QUOTE;
        }
      }
      continue;
    }

    if (kind === 3) continue;

    let nextCellStart = absPos + 1;
    if (kind !== 0 && kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
      skipPos = absPos + 1;
      nextCellStart = absPos + 2;
    }

    let str: string;
    if (contentStart === contentEnd && tailStart >= absPos) {
      str = "";
    } else if (contentStart >= chunkStart) {
      const raw = sliceStr(chunkStr, contentStart - chunkStart, contentEnd - chunkStart);
      str = hasEscaped ? raw.replace(/""/g, '"') : raw;
      if (tailStart < absPos) {
        str += sliceStr(chunkStr, tailStart - chunkStart, absPos - chunkStart);
      }
    } else {
      str = decodeQuotedBytes(bytes, contentStart, contentEnd, hasEscaped, decodeUTF8);
      if (tailStart < absPos) {
        str += decodeUTF8(bytes, tailStart, absPos);
      }
    }

    activeRow[col++] = str;
    state = STATE_CELL_START;
    cellStart = nextCellStart;
    if (kind === 0) continue;

    if (needHeader) {
      activeRow = applyWASMQuotedRawHeaderRow(st, activeRow as string[]);
      rowBuilder = st.rowBuilder;
      headerLen = st.headerLen;
      quotedRawReader = st.wasmQuotedRawReader;
      needHeader = false;
    } else if (rowBuilder !== null) {
      while (col < headerLen) activeRow[col++] = undefined;
      const obj = rowBuilder(activeRow);
      if (out !== null) out.push(obj);
      else callback!(obj, rowIndex++);
    } else {
      if (expectedCols === 0) expectedCols = col;
      else if (col < expectedCols) activeRow.length = col;
      if (out !== null) out.push(activeRow);
      else callback!(activeRow, rowIndex++);
      activeRow = new Array(expectedCols);
    }
    col = 0;
  }

  st.needHeader = needHeader;
  st.expectedCols = expectedCols;
  st.activeRow = activeRow;
  st.col = col;
  st.rowIndex = rowIndex;
  st.state = state;
  st.cellStart = cellStart;
  st.contentStart = contentStart;
  st.contentEnd = contentEnd;
  st.tailStart = tailStart;
  st.hasEscaped = hasEscaped;
  st.skipPos = skipPos;
}

function parseChunkQuotedCastASCII(
  st: WASMParseState,
  chunkStart: number,
  chunkEnd: number,
  eventCount: number
): void {
  const { bytes, totalLen, tapeU32, out, callback } = st;
  let chunkStr: string | null = null;

  let needHeader = st.needHeader;
  let rowBuilder = st.rowBuilder;
  let headerLen = st.headerLen;
  let expectedCols = st.expectedCols;
  let activeRow = st.activeRow;
  let col = st.col;
  let rowIndex = st.rowIndex;
  let colKinds = st.colKinds;
  let sampleCount = st.sampleCount;

  let state = st.state;
  let cellStart = st.cellStart;
  let contentStart = st.contentStart;
  let contentEnd = st.contentEnd;
  let tailStart = st.tailStart;
  let hasEscaped = st.hasEscaped;
  let skipPos = st.skipPos;
  let colRowStart = st.cellStart;

  for (let k = 0; k < eventCount; k++) {
    const ev = tapeU32[k]!;
    const absPos = chunkStart + (ev >>> 2);
    if (absPos === skipPos) {
      skipPos = -1;
      continue;
    }
    if (
      !needHeader &&
      state === STATE_CELL_START &&
      col === 0 &&
      cellStart >= chunkStart &&
      sampleCount >= SAMPLE_ROWS &&
      (headerLen || expectedCols) > 0 &&
      k + (headerLen || expectedCols) <= eventCount
    ) {
      if (!st.wasmQuotedCastCompiled && colKinds !== null) {
        st.wasmQuotedCastCompiled = true;
        st.wasmQuotedCastReader = createWASMQuotedCastChunkReader(st.headers ?? expectedCols, colKinds, out !== null);
      }
      const qCast = st.wasmQuotedCastReader;
      if (qCast !== null) {
        if (qCast.needsStr && chunkStr === null) {
          chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
        }
        const cur = st.batchCursor;
        cur[0] = k;
        cur[1] = cellStart - chunkStart;
        cur[2] = rowIndex;
        cur[3] = -1;
        qCast.fn(
          chunkStr,
          bytes,
          chunkStart,
          totalLen,
          tapeU32,
          eventCount,
          cur,
          out,
          callback,
          parseNumberFromBytes,
          parseBooleanFromBytes,
          CAST_LEAD,
          POW10_F64,
          castLeadCellBytes,
          findNextQuoteEvent
        );
        if (cur[0]! > k) {
          k = cur[0]! - 1;
          cellStart = chunkStart + cur[1]!;
          rowIndex = cur[2]!;
          if (cur[3]! !== -1) skipPos = cur[3]!;
          continue;
        }
      }
    }
    const kind = ev & 3;

    if (state === STATE_CELL_START) {
      if (kind === 3) {
        if (absPos === cellStart) {
          if (k + 2 < eventCount) {
            const ev1 = tapeU32[k + 1]!;
            const ev2 = tapeU32[k + 2]!;
            const local1 = ev1 >>> 2;
            const kind2 = ev2 & 3;
            if ((ev1 & 3) === 3 && kind2 <= 1 && (ev2 >>> 2) === local1 + 1) {
              const local0 = ev >>> 2;
              let qVal: string;
              if (local0 + 1 === local1) {
                qVal = "";
              } else {
                if (chunkStr === null) chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
                qVal = sliceStr(chunkStr, local0 + 1, local1);
              }
              activeRow[col++] = qVal;
              cellStart = chunkStart + local1 + 2;
              k += 2;
              if (kind2 === 0) continue;
              if (needHeader) {
                activeRow = applyWASMHeaderRow(st, activeRow as string[]);
                rowBuilder = st.rowBuilder;
                headerLen = st.headerLen;
                needHeader = false;
                col = 0;
                continue;
              }
              if (sampleCount < SAMPLE_ROWS) {
                const limit = rowBuilder !== null && col > headerLen ? headerLen : col;
                colKinds = recordSampledRowKinds(colKinds, activeRow, limit, sampleCount);
                sampleCount++;
              }
              if (rowBuilder !== null) {
                while (col < headerLen) activeRow[col++] = undefined;
                const obj = rowBuilder(activeRow);
                if (out !== null) out.push(obj);
                else callback!(obj, rowIndex++);
              } else {
                if (expectedCols === 0) expectedCols = col;
                else if (col < expectedCols) activeRow.length = col;
                if (out !== null) out.push(activeRow);
                else callback!(activeRow, rowIndex++);
                activeRow = new Array(expectedCols);
              }
              col = 0;
              continue;
            }
          }
          state = STATE_IN_QUOTE;
          contentStart = absPos + 1;
          hasEscaped = false;
        }
        continue;
      }

      let nextCellStart = absPos + 1;
      if (kind !== 0) {
        if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
          skipPos = absPos + 1;
          nextCellStart = absPos + 2;
        }
        if (col === 0 && absPos === cellStart) {
          cellStart = nextCellStart;
          continue;
        }
      }

      let val: unknown;
      if (cellStart >= absPos) {
        val = "";
      } else if (needHeader) {
        if (cellStart >= chunkStart) {
          if (chunkStr === null) chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
          val = sliceStr(chunkStr, cellStart - chunkStart, absPos - chunkStart);
        } else {
          val = decodeUTF8(bytes, cellStart, absPos);
        }
      } else {
        const ck =
          sampleCount >= SAMPLE_ROWS && colKinds !== null && col < colKinds.length
            ? colKinds[col]!
            : 0;
        if (ck === COL_NUM) {
          const num = parseNumberFromBytes(bytes, cellStart, absPos);
          if (num !== undefined) {
            val = num;
          } else {
            const b = parseBooleanFromBytes(bytes, cellStart, absPos);
            if (b !== undefined) val = b;
            else if (cellStart >= chunkStart) {
              if (chunkStr === null) chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
              val = sliceStr(chunkStr, cellStart - chunkStart, absPos - chunkStart);
            } else {
              val = decodeUTF8(bytes, cellStart, absPos);
            }
          }
        } else {
          const casted = tryCastBytesByKind(bytes, cellStart, absPos, ck);
          if (casted !== undefined) {
            val = casted;
          } else if (cellStart >= chunkStart) {
            if (chunkStr === null) chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
            val = sliceStr(chunkStr, cellStart - chunkStart, absPos - chunkStart);
          } else {
            val = decodeUTF8(bytes, cellStart, absPos);
          }
        }
      }

      activeRow[col++] = val;
      cellStart = nextCellStart;
      if (kind === 0) continue;

      if (needHeader) {
        activeRow = applyWASMHeaderRow(st, activeRow as string[]);
        rowBuilder = st.rowBuilder;
        headerLen = st.headerLen;
        needHeader = false;
        col = 0;
        continue;
      }
      if (sampleCount < SAMPLE_ROWS) {
        const limit = rowBuilder !== null && col > headerLen ? headerLen : col;
        colKinds = recordSampledRowKinds(colKinds, activeRow, limit, sampleCount);
        sampleCount++;
      }
      if (rowBuilder !== null) {
        while (col < headerLen) activeRow[col++] = undefined;
        const obj = rowBuilder(activeRow);
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
      } else {
        if (expectedCols === 0) expectedCols = col;
        else if (col < expectedCols) activeRow.length = col;
        if (out !== null) out.push(activeRow);
        else callback!(activeRow, rowIndex++);
        activeRow = new Array(expectedCols);
      }
      col = 0;
      continue;
    }

    if (state === STATE_IN_QUOTE) {
      if (kind === 3) {
        if (absPos + 1 < totalLen && bytes[absPos + 1] === 34) {
          hasEscaped = true;
          skipPos = absPos + 1;
        } else {
          contentEnd = absPos;
          tailStart = absPos + 1;
          state = STATE_AFTER_QUOTE;
        }
      }
      continue;
    }

    // STATE_AFTER_QUOTE
    if (kind === 3) continue;

    let nextCellStart = absPos + 1;
    if (kind !== 0) {
      if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
        skipPos = absPos + 1;
        nextCellStart = absPos + 2;
      }
    }

    let str: string;
    if (contentStart === contentEnd && tailStart >= absPos) {
      str = "";
    } else if (contentStart >= chunkStart) {
      if (chunkStr === null) chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
      const raw = sliceStr(chunkStr, contentStart - chunkStart, contentEnd - chunkStart);
      str = hasEscaped ? raw.replace(/""/g, '"') : raw;
      if (tailStart < absPos) {
        str += sliceStr(chunkStr, tailStart - chunkStart, absPos - chunkStart);
      }
    } else {
      str = decodeQuotedBytes(bytes, contentStart, contentEnd, hasEscaped, decodeUTF8);
      if (tailStart < absPos) {
        str += decodeUTF8(bytes, tailStart, absPos);
      }
    }

    activeRow[col++] = str;
    state = STATE_CELL_START;
    cellStart = nextCellStart;

    if (kind !== 0) {
      if (needHeader) {
        activeRow = applyWASMHeaderRow(st, activeRow as string[]);
        rowBuilder = st.rowBuilder;
        headerLen = st.headerLen;
        needHeader = false;
        col = 0;
        continue;
      }
      if (sampleCount < SAMPLE_ROWS) {
        const limit = rowBuilder !== null && col > headerLen ? headerLen : col;
        colKinds = recordSampledRowKinds(colKinds, activeRow, limit, sampleCount);
        sampleCount++;
      }
      if (rowBuilder !== null) {
        while (col < headerLen) activeRow[col++] = undefined;
        const obj = rowBuilder(activeRow);
        if (out !== null) out.push(obj);
        else callback!(obj, rowIndex++);
      } else {
        if (expectedCols === 0) expectedCols = col;
        else if (col < expectedCols) activeRow.length = col;
        if (out !== null) out.push(activeRow);
        else callback!(activeRow, rowIndex++);
        activeRow = new Array(expectedCols);
      }
      col = 0;
    }
  }

  st.needHeader = needHeader;
  st.expectedCols = expectedCols;
  st.activeRow = activeRow;
  st.col = col;
  st.rowIndex = rowIndex;
  st.colKinds = colKinds;
  st.sampleCount = sampleCount;
  st.state = state;
  st.cellStart = cellStart;
  st.contentStart = contentStart;
  st.contentEnd = contentEnd;
  st.tailStart = tailStart;
  st.hasEscaped = hasEscaped;
  st.skipPos = skipPos;
}

function decodeChunkStr(
  bytes: Uint8Array,
  chunkStart: number,
  chunkEnd: number,
  chunkNonAscii: boolean
): string {
  if (HAS_NODE_BUFFER || !chunkNonAscii) {
    return decodeASCIIChunk(bytes, chunkStart, chunkEnd);
  }
  return LATIN1_DECODER.decode(bytes.subarray(chunkStart, chunkEnd));
}

function parseChunkGeneral(
  st: WASMParseState,
  chunkStart: number,
  chunkEnd: number,
  eventCount: number,
  chunkNonAscii: boolean,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null
): void {
  const { bytes, totalLen, tapeU32, nonAsciiMap, out, callback } = st;
  const decodeField =
    chunkNonAscii && HAS_NODE_BUFFER && Buffer.isBuffer(bytes) ? decodeBufferUTF8 : decodeUTF8;
  let chunkStr: string | null = null;

  let needHeader = st.needHeader;
  let rowBuilder = st.rowBuilder;
  let headerLen = st.headerLen;
  let expectedCols = st.expectedCols;
  let activeRow = st.activeRow;
  let col = st.col;
  let rowIndex = st.rowIndex;
  let colKinds = st.colKinds;
  let sampleCount = st.sampleCount;

  let state = st.state;
  let cellStart = st.cellStart;
  let contentStart = st.contentStart;
  let contentEnd = st.contentEnd;
  let tailStart = st.tailStart;
  let hasEscaped = st.hasEscaped;
  let skipPos = st.skipPos;
  let colRowStart = st.cellStart;

  for (let k = 0; k < eventCount; k++) {
    const ev = tapeU32[k]!;
    const absPos = chunkStart + (ev >>> 2);
    if (absPos === skipPos) {
      skipPos = -1;
      continue;
    }
    if (
      chunkNonAscii &&
      !needHeader &&
      compiledCasts === null &&
      state === STATE_CELL_START &&
      col === 0 &&
      cellStart >= chunkStart &&
      (headerLen || expectedCols) > 0 &&
      k + (headerLen || expectedCols) <= eventCount
    ) {
      if (!castBool) {
        if (!st.wasmUtf8RawCompiled) {
          st.wasmUtf8RawCompiled = true;
          st.wasmUtf8RawReader = createWASMQuotedRawChunkReader(st.headers ?? expectedCols, out !== null, true);
        }
        const uRaw = st.wasmUtf8RawReader;
        if (uRaw !== null) {
          if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
          const cur = st.batchCursor;
          cur[0] = k;
          cur[1] = cellStart - chunkStart;
          cur[2] = rowIndex;
          cur[3] = -1;
          uRaw(
            chunkStr,
            bytes,
            chunkStart,
            totalLen,
            tapeU32,
            eventCount,
            cur,
            out,
            callback,
            findNextQuoteEvent,
            nonAsciiMap,
            decodeField
          );
          if (cur[0]! > k) {
            k = cur[0]! - 1;
            cellStart = chunkStart + cur[1]!;
            rowIndex = cur[2]!;
            if (cur[3]! !== -1) skipPos = cur[3]!;
            continue;
          }
        }
      } else if (sampleCount >= SAMPLE_ROWS && colKinds !== null) {
        if (!st.wasmUtf8CastCompiled) {
          st.wasmUtf8CastCompiled = true;
          st.wasmUtf8CastReader = createWASMQuotedCastChunkReader(st.headers ?? expectedCols, colKinds, out !== null, true);
        }
        const uCast = st.wasmUtf8CastReader;
        if (uCast !== null) {
          if (uCast.needsStr && chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
          const cur = st.batchCursor;
          cur[0] = k;
          cur[1] = cellStart - chunkStart;
          cur[2] = rowIndex;
          cur[3] = -1;
          uCast.fn(
            chunkStr,
            bytes,
            chunkStart,
            totalLen,
            tapeU32,
            eventCount,
            cur,
            out,
            callback,
            parseNumberFromBytes,
            parseBooleanFromBytes,
            CAST_LEAD,
            POW10_F64,
            castLeadCellBytesUTF8,
            findNextQuoteEvent,
            nonAsciiMap,
            decodeField
          );
          if (cur[0]! > k) {
            k = cur[0]! - 1;
            cellStart = chunkStart + cur[1]!;
            rowIndex = cur[2]!;
            if (cur[3]! !== -1) skipPos = cur[3]!;
            continue;
          }
        }
      }
    }
    const kind = ev & 3;

    if (state === STATE_IN_QUOTE) {
      if (kind === 3) {
        if (absPos + 1 < totalLen && bytes[absPos + 1] === 34) {
          hasEscaped = true;
          skipPos = absPos + 1;
        } else {
          contentEnd = absPos;
          tailStart = absPos + 1;
          state = STATE_AFTER_QUOTE;
        }
      }
      continue;
    }

    if (state === STATE_CELL_START && kind === 3) {
      if (absPos === cellStart) {
        if (!needHeader && compiledCasts === null && k + 2 < eventCount) {
          const ev1 = tapeU32[k + 1]!;
          const ev2 = tapeU32[k + 2]!;
          const local1 = ev1 >>> 2;
          const kind2 = ev2 & 3;
          if ((ev1 & 3) === 3 && kind2 <= 1 && (ev2 >>> 2) === local1 + 1) {
            const local0 = ev >>> 2;
            let qVal: string;
            if (local0 + 1 === local1) {
              qVal = "";
            } else if (!chunkNonAscii || isRangeASCII(nonAsciiMap, local0 + 1, local1) || isShortASCIIField(bytes, chunkStart + local0 + 1, chunkStart + local1)) {
              if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
              qVal = sliceStr(chunkStr, local0 + 1, local1);
            } else {
              qVal = decodeField(bytes, chunkStart + local0 + 1, chunkStart + local1);
            }
            activeRow[col++] = qVal;
            cellStart = chunkStart + local1 + 2;
            k += 2;
            if (kind2 === 0) continue;
            if (castBool && sampleCount < SAMPLE_ROWS) {
              const limit = rowBuilder !== null && col > headerLen ? headerLen : col;
              colKinds = recordSampledRowKinds(colKinds, activeRow, limit, sampleCount);
              sampleCount++;
            }
            if (rowBuilder !== null) {
              while (col < headerLen) activeRow[col++] = undefined;
              const obj = rowBuilder(activeRow);
              if (out !== null) out.push(obj);
              else callback!(obj, rowIndex++);
            } else {
              if (expectedCols === 0) expectedCols = col;
              else if (col < expectedCols) activeRow.length = col;
              if (out !== null) out.push(activeRow);
              else callback!(activeRow, rowIndex++);
              activeRow = new Array(expectedCols);
            }
            col = 0;
            continue;
          }
        }
        state = STATE_IN_QUOTE;
        contentStart = absPos + 1;
        hasEscaped = false;
      }
      continue;
    }

    if (state === STATE_AFTER_QUOTE && kind === 3) {
      continue;
    }

    let isEOL = false;
    let nextCellStart = absPos + 1;
    if (kind !== 0) {
      isEOL = true;
      if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
        skipPos = absPos + 1;
        nextCellStart = absPos + 2;
      }
      if (state === STATE_CELL_START && col === 0 && absPos === cellStart) {
        cellStart = nextCellStart;
        continue;
      }
    }

    let val: unknown;
    if (state === STATE_CELL_START) {
      if (cellStart >= absPos) {
        val =
          !needHeader && compiledCasts !== null && col < compiledCasts.length
            ? compiledCasts[col]!("")
            : "";
      } else if (castBool && !needHeader && compiledCasts === null) {
        const ck =
          sampleCount >= SAMPLE_ROWS && colKinds !== null && col < colKinds.length
            ? colKinds[col]!
            : 0;
        const casted = tryCastBytesByKind(bytes, cellStart, absPos, ck);
        if (casted !== undefined) {
          val = casted;
        } else if (
          cellStart >= chunkStart &&
          (!chunkNonAscii || isRangeASCII(nonAsciiMap, cellStart - chunkStart, absPos - chunkStart) || isShortASCIIField(bytes, cellStart, absPos))
        ) {
          if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
          val = sliceStr(chunkStr, cellStart - chunkStart, absPos - chunkStart);
        } else {
          val = decodeField(bytes, cellStart, absPos);
        }
      } else {
        let raw: string;
        if (
          cellStart >= chunkStart &&
          (!chunkNonAscii || isRangeASCII(nonAsciiMap, cellStart - chunkStart, absPos - chunkStart) || isShortASCIIField(bytes, cellStart, absPos))
        ) {
          if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
          raw = sliceStr(chunkStr, cellStart - chunkStart, absPos - chunkStart);
        } else {
          raw = decodeField(bytes, cellStart, absPos);
        }
        val =
          !needHeader && compiledCasts !== null && col < compiledCasts.length
            ? compiledCasts[col]!(raw)
            : raw;
      }
    } else {
      let str: string;
      if (contentStart === contentEnd && tailStart >= absPos) {
        str = "";
      } else if (
        contentStart >= chunkStart &&
        (!chunkNonAscii || isRangeASCII(nonAsciiMap, contentStart - chunkStart, absPos - chunkStart) || isShortASCIIField(bytes, contentStart, absPos))
      ) {
        if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
        const raw = sliceStr(chunkStr, contentStart - chunkStart, contentEnd - chunkStart);
        str = hasEscaped ? raw.replace(/""/g, '"') : raw;
        if (tailStart < absPos) {
          str += sliceStr(chunkStr, tailStart - chunkStart, absPos - chunkStart);
        }
      } else {
        str = decodeQuotedBytes(bytes, contentStart, contentEnd, hasEscaped, decodeField);
        if (tailStart < absPos) {
          str += decodeField(bytes, tailStart, absPos);
        }
      }
      val =
        !needHeader && compiledCasts !== null && col < compiledCasts.length
          ? compiledCasts[col]!(str)
          : str;
      state = STATE_CELL_START;
    }

    activeRow[col++] = val;
    cellStart = nextCellStart;

    if (isEOL) {
      if (needHeader) {
        activeRow = applyWASMHeaderRow(st, activeRow as string[]);
        headerLen = st.headerLen;
        rowBuilder = st.rowBuilder;
        needHeader = false;
      } else {
        if (castBool && compiledCasts === null && sampleCount < SAMPLE_ROWS) {
          const limit = rowBuilder !== null && col > headerLen ? headerLen : col;
          colKinds = recordSampledRowKinds(colKinds, activeRow, limit, sampleCount);
          sampleCount++;
        }
        if (rowBuilder !== null) {
          while (col < headerLen) activeRow[col++] = undefined;
          const obj = rowBuilder(activeRow);
          if (out !== null) out.push(obj);
          else callback!(obj, rowIndex++);
        } else {
          if (expectedCols === 0) expectedCols = col;
          else if (col < expectedCols) activeRow.length = col;
          if (out !== null) out.push(activeRow);
          else callback!(activeRow, rowIndex++);
          activeRow = new Array(expectedCols);
        }
      }
      col = 0;
    }
  }

  st.needHeader = needHeader;
  st.expectedCols = expectedCols;
  st.activeRow = activeRow;
  st.col = col;
  st.rowIndex = rowIndex;
  st.colKinds = colKinds;
  st.sampleCount = sampleCount;
  st.state = state;
  st.cellStart = cellStart;
  st.contentStart = contentStart;
  st.contentEnd = contentEnd;
  st.tailStart = tailStart;
  st.hasEscaped = hasEscaped;
  st.skipPos = skipPos;
}

function parseChunkAnalytics(
  st: WASMParseState,
  chunkStart: number,
  chunkEnd: number,
  eventCount: number,
  chunkNonAscii: boolean,
  chunkHasQuotes: boolean,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null
): void {
  const { bytes, totalLen, tapeU32, nonAsciiMap, out, callback, columnar } = st;
  const decodeField =
    chunkNonAscii && HAS_NODE_BUFFER && Buffer.isBuffer(bytes) ? decodeBufferUTF8 : decodeUTF8;
  let chunkStr: string | null = null;

  let needHeader = st.needHeader;
  let rowBuilder = st.rowBuilder;
  let keepMask = st.keepMask;
  let headerLen = st.headerLen;
  let expectedCols = st.expectedCols;
  let activeRow = st.activeRow;
  let col = st.col;
  let rowIndex = st.rowIndex;
  let colKinds = st.colKinds;
  let sampleCount = st.sampleCount;

  let state = st.state;
  let cellStart = st.cellStart;
  let contentStart = st.contentStart;
  let contentEnd = st.contentEnd;
  let tailStart = st.tailStart;
  let hasEscaped = st.hasEscaped;
  let skipPos = st.skipPos;
  let colRowStart = st.cellStart;

  for (let k = 0; k < eventCount; k++) {
    const ev = tapeU32[k]!;
    const absPos = chunkStart + (ev >>> 2);
    if (absPos === skipPos) {
      skipPos = -1;
      continue;
    }

    if (
      columnar !== null &&
      !needHeader &&
      !chunkNonAscii &&
      compiledCasts === null &&
      state === STATE_CELL_START &&
      col === 0 &&
      cellStart >= chunkStart
    ) {
      const inputCols = headerLen > 0 ? headerLen : columnar.colCount;
      if (inputCols > 0 && k + inputCols <= eventCount && (!castBool || columnar.rowCount > 0)) {
        if (st.wasmColReaderVersion !== columnar.modeVersion) {
          st.wasmColReader = createWASMColumnarChunkReader(
            inputCols,
            columnar.sourceIndices,
            columnar.modes,
            columnar.colCount,
            castBool,
            false
          );
          st.wasmColReaderQuoted = createWASMColumnarChunkReader(
            inputCols,
            columnar.sourceIndices,
            columnar.modes,
            columnar.colCount,
            castBool,
            true
          );
          st.wasmColReaderVersion = columnar.modeVersion;
        }
        const colReader = chunkHasQuotes ? st.wasmColReaderQuoted : st.wasmColReader;
        if (colReader !== null) {
          if (colReader.needsStr && chunkStr === null) {
            chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
          }
          const cur = st.batchCursor;
          cur[0] = k;
          cur[1] = cellStart - chunkStart;
          cur[2] = columnar.rowCount;
          cur[3] = -1;
          colReader.fn(
            chunkStr,
            bytes,
            chunkStart,
            totalLen,
            tapeU32,
            eventCount,
            cur,
            columnar.arrCols,
            columnar.f64Cols,
            parseNumberFromBytes,
            parseBooleanFromBytes,
            CAST_LEAD,
            POW10_F64,
            castLeadCellBytes,
            growF64Column,
            growArrColumn,
            findNextQuoteEvent
          );
          if (cur[0]! > k) {
            k = cur[0]! - 1;
            cellStart = chunkStart + cur[1]!;
            columnar.rowCount = cur[2]!;
            if (cur[3]! !== -1) skipPos = cur[3]!;
            continue;
          }
        }
      }
    } else if (
      columnar === null &&
      st.projection !== null &&
      !needHeader &&
      !chunkNonAscii &&
      compiledCasts === null &&
      state === STATE_CELL_START &&
      col === 0 &&
      cellStart >= chunkStart &&
      headerLen > 0 &&
      k + headerLen <= eventCount
    ) {
      if (!st.wasmProjRowCompiled) {
        st.wasmProjRowCompiled = true;
        st.wasmProjRowReader = createWASMProjectedRowChunkReader(
          headerLen,
          st.projection.names,
          st.projection.sourceIndices,
          castBool,
          false,
          out !== null
        );
        st.wasmProjRowReaderQuoted = createWASMProjectedRowChunkReader(
          headerLen,
          st.projection.names,
          st.projection.sourceIndices,
          castBool,
          true,
          out !== null
        );
      }
      const projReader = chunkHasQuotes ? st.wasmProjRowReaderQuoted : st.wasmProjRowReader;
      if (projReader !== null) {
        if (projReader.needsStr && chunkStr === null) {
          chunkStr = decodeASCIIChunk(bytes, chunkStart, chunkEnd);
        }
        const cur = st.batchCursor;
        cur[0] = k;
        cur[1] = cellStart - chunkStart;
        cur[2] = rowIndex;
        cur[3] = -1;
        projReader.fn(
          chunkStr,
          bytes,
          chunkStart,
          totalLen,
          tapeU32,
          eventCount,
          cur,
          out,
          callback,
          parseNumberFromBytes,
          parseBooleanFromBytes,
          CAST_LEAD,
          POW10_F64,
          castLeadCellBytes,
          findNextQuoteEvent
        );
        if (cur[0]! > k) {
          k = cur[0]! - 1;
          cellStart = chunkStart + cur[1]!;
          rowIndex = cur[2]!;
          if (cur[3]! !== -1) skipPos = cur[3]!;
          continue;
        }
      }
    }

    const kind = ev & 3;

    if (state === STATE_IN_QUOTE) {
      if (kind === 3) {
        if (absPos + 1 < totalLen && bytes[absPos + 1] === 34) {
          hasEscaped = true;
          skipPos = absPos + 1;
        } else {
          contentEnd = absPos;
          tailStart = absPos + 1;
          state = STATE_AFTER_QUOTE;
        }
      }
      continue;
    }

    if (state === STATE_CELL_START && kind === 3) {
      if (absPos === cellStart) {
        // Fast-path skip or decode for simple single-chunk quoted cell
        if (!needHeader && compiledCasts === null && k + 2 < eventCount) {
          const ev1 = tapeU32[k + 1]!;
          const ev2 = tapeU32[k + 2]!;
          const local1 = ev1 >>> 2;
          const kind2 = ev2 & 3;
          if ((ev1 & 3) === 3 && kind2 <= 1 && (ev2 >>> 2) === local1 + 1) {
            const keep = keepMask === null || (col < keepMask.length && keepMask[col] === 1);
            if (keep) {
              const local0 = ev >>> 2;
              let qVal: string;
              if (local0 + 1 === local1) {
                qVal = "";
              } else if (!chunkNonAscii || isRangeASCII(nonAsciiMap, local0 + 1, local1) || isShortASCIIField(bytes, chunkStart + local0 + 1, chunkStart + local1)) {
                if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
                qVal = sliceStr(chunkStr, local0 + 1, local1);
              } else {
                qVal = decodeField(bytes, chunkStart + local0 + 1, chunkStart + local1);
              }
              activeRow[col] = qVal;
            }
            col++;
            cellStart = chunkStart + local1 + 2;
            k += 2;
            if (kind2 === 0) continue;
            if (castBool && sampleCount < SAMPLE_ROWS) {
              const limit = rowBuilder !== null && col > headerLen ? headerLen : col;
              colKinds = recordSampledRowKinds(colKinds, activeRow, limit, sampleCount);
              sampleCount++;
            }
            if (columnar !== null) {
              if (columnar.rowCount === 0) {
                const rowBytes = Math.max(col * 4, cellStart - colRowStart);
                columnar.setInitialRowEstimate(Math.ceil((totalLen / rowBytes) * 1.15));
              }
              columnar.pushRow(activeRow, col);
            } else if (rowBuilder !== null) {
              while (col < headerLen) activeRow[col++] = undefined;
              const obj = rowBuilder(activeRow);
              if (out !== null) out.push(obj);
              else callback!(obj, rowIndex++);
            } else {
              if (expectedCols === 0) expectedCols = col;
              else if (col < expectedCols) activeRow.length = col;
              if (out !== null) out.push(activeRow);
              else callback!(activeRow, rowIndex++);
              activeRow = new Array(expectedCols);
            }
            col = 0;
            continue;
          }
        }
        state = STATE_IN_QUOTE;
        contentStart = absPos + 1;
        hasEscaped = false;
      }
      continue;
    }

    if (state === STATE_AFTER_QUOTE && kind === 3) {
      continue;
    }

    let isEOL = false;
    let nextCellStart = absPos + 1;
    if (kind !== 0) {
      isEOL = true;
      if (kind === 2 && absPos + 1 < totalLen && bytes[absPos + 1] === 10) {
        skipPos = absPos + 1;
        nextCellStart = absPos + 2;
      }
      if (state === STATE_CELL_START && col === 0 && absPos === cellStart) {
        cellStart = nextCellStart;
        continue;
      }
    }

    const keep =
      needHeader || keepMask === null || (col < keepMask.length && keepMask[col] === 1);

    if (keep) {
      let val: unknown;
      if (state === STATE_CELL_START) {
        if (cellStart >= absPos) {
          val =
            !needHeader && compiledCasts !== null && col < compiledCasts.length
              ? compiledCasts[col]!("")
              : "";
        } else if (castBool && !needHeader && compiledCasts === null) {
          const ck =
            sampleCount >= SAMPLE_ROWS && colKinds !== null && col < colKinds.length
              ? colKinds[col]!
              : 0;
          const casted = tryCastBytesByKind(bytes, cellStart, absPos, ck);
          if (casted !== undefined) {
            val = casted;
          } else if (
            cellStart >= chunkStart &&
            (!chunkNonAscii || isRangeASCII(nonAsciiMap, cellStart - chunkStart, absPos - chunkStart) || isShortASCIIField(bytes, cellStart, absPos))
          ) {
            if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
            val = sliceStr(chunkStr, cellStart - chunkStart, absPos - chunkStart);
          } else {
            val = decodeField(bytes, cellStart, absPos);
          }
        } else {
          let raw: string;
          if (
            cellStart >= chunkStart &&
            (!chunkNonAscii || isRangeASCII(nonAsciiMap, cellStart - chunkStart, absPos - chunkStart) || isShortASCIIField(bytes, cellStart, absPos))
          ) {
            if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
            raw = sliceStr(chunkStr, cellStart - chunkStart, absPos - chunkStart);
          } else {
            raw = decodeField(bytes, cellStart, absPos);
          }
          val =
            !needHeader && compiledCasts !== null && col < compiledCasts.length
              ? compiledCasts[col]!(raw)
              : raw;
        }
      } else {
        let str: string;
        if (contentStart === contentEnd && tailStart >= absPos) {
          str = "";
        } else if (
          contentStart >= chunkStart &&
          (!chunkNonAscii || isRangeASCII(nonAsciiMap, contentStart - chunkStart, absPos - chunkStart) || isShortASCIIField(bytes, contentStart, absPos))
        ) {
          if (chunkStr === null) chunkStr = decodeChunkStr(bytes, chunkStart, chunkEnd, chunkNonAscii);
          const raw = sliceStr(chunkStr, contentStart - chunkStart, contentEnd - chunkStart);
          str = hasEscaped ? raw.replace(/""/g, '"') : raw;
          if (tailStart < absPos) {
            str += sliceStr(chunkStr, tailStart - chunkStart, absPos - chunkStart);
          }
        } else {
          str = decodeQuotedBytes(bytes, contentStart, contentEnd, hasEscaped, decodeField);
          if (tailStart < absPos) {
            str += decodeField(bytes, tailStart, absPos);
          }
        }
        val =
          !needHeader && compiledCasts !== null && col < compiledCasts.length
            ? compiledCasts[col]!(str)
            : str;
        state = STATE_CELL_START;
      }
      activeRow[col] = val;
    } else if (state !== STATE_CELL_START) {
      state = STATE_CELL_START;
    }

    col++;
    cellStart = nextCellStart;

    if (isEOL) {
      if (needHeader) {
        const hdrs = activeRow as string[];
        st.headers = hdrs;
        headerLen = hdrs.length;
        st.headerLen = headerLen;
        if (st.requestedColumns !== null) {
          const proj = createColumnProjection(hdrs, st.requestedColumns);
          st.projection = proj;
          st.keepMask = proj.keepMask;
          keepMask = proj.keepMask;
          rowBuilder = createProjectedObjectRowBuilder(proj);
        } else {
          rowBuilder = createObjectRowBuilder(hdrs);
        }
        st.rowBuilder = rowBuilder;
        if (columnar !== null) {
          columnar.initHeaders(hdrs, st.projection);
        }
        st.scratchValues = new Array(headerLen);
        activeRow = st.scratchValues;
        needHeader = false;
        colRowStart = nextCellStart;
      } else {
        if (castBool && compiledCasts === null && sampleCount < SAMPLE_ROWS) {
          const limit = rowBuilder !== null && col > headerLen ? headerLen : col;
          colKinds = recordSampledRowKinds(colKinds, activeRow, limit, sampleCount);
          sampleCount++;
        }
        if (columnar !== null) {
          if (columnar.rowCount === 0) {
            const rowBytes = Math.max(col * 4, nextCellStart - colRowStart);
            columnar.setInitialRowEstimate(Math.ceil((totalLen / rowBytes) * 1.15));
          }
          columnar.pushRow(activeRow, col);
        } else if (rowBuilder !== null) {
          while (col < headerLen) activeRow[col++] = undefined;
          const obj = rowBuilder(activeRow);
          if (out !== null) out.push(obj);
          else callback!(obj, rowIndex++);
        } else {
          if (expectedCols === 0) expectedCols = col;
          else if (col < expectedCols) activeRow.length = col;
          if (out !== null) out.push(activeRow);
          else callback!(activeRow, rowIndex++);
          activeRow = new Array(expectedCols);
        }
      }
      col = 0;
    }
  }

  st.needHeader = needHeader;
  st.expectedCols = expectedCols;
  st.activeRow = activeRow;
  st.col = col;
  st.rowIndex = rowIndex;
  st.colKinds = colKinds;
  st.sampleCount = sampleCount;
  st.state = state;
  st.cellStart = cellStart;
  st.contentStart = contentStart;
  st.contentEnd = contentEnd;
  st.tailStart = tailStart;
  st.hasEscaped = hasEscaped;
  st.skipPos = skipPos;
}

function createWASMParseState(
  scanner: WASMSIMDScanner,
  bytes: Uint8Array,
  totalLen: number,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  callback?: (row: unknown, index: number) => void,
  requestedColumns: readonly string[] | null = null,
  columnar: ColumnarCollector | null = null
): WASMParseState {
  const out: unknown[] | null = callback || columnar !== null ? null : [];
  const headers: string[] | null = initialHeaders ? initialHeaders.slice() : null;
  const needHeader = hasHeader && headers === null;
  const projection: ColumnProjection | null =
    headers !== null && requestedColumns !== null
      ? createColumnProjection(headers, requestedColumns)
      : null;
  const keepMask: Uint8Array | null = projection !== null ? projection.keepMask : null;
  const rowBuilder: ObjectRowBuilder | null =
    headers !== null
      ? projection !== null
        ? createProjectedObjectRowBuilder(projection)
        : createObjectRowBuilder(headers)
      : null;
  if (columnar !== null && headers !== null) {
    columnar.initHeaders(headers, projection);
  }
  const wasmRawReader: WASMUnquotedRawChunkReader | null =
    headers !== null && projection === null && columnar === null
      ? createWASMUnquotedRawChunkReader(headers, out !== null)
      : null;
  const headerLen = headers ? headers.length : 0;
  const scratchValues: unknown[] | null = headers ? new Array(headerLen) : null;

  return {
    bytes,
    totalLen,
    tapeU32: scanner.tapeU32,
    nonAsciiMap: scanner.nonAsciiMap,
    out,
    callback,
    headers,
    needHeader,
    rowBuilder,
    wasmRawReader,
    wasmQuotedRawReader: null,
    wasmQuotedRawCompiled: false,
    wasmQuotedCastReader: null,
    wasmQuotedCastCompiled: false,
    wasmUtf8RawReader: null,
    wasmUtf8RawCompiled: false,
    wasmUtf8CastReader: null,
    wasmUtf8CastCompiled: false,
    wasmProjRowReader: null,
    wasmProjRowReaderQuoted: null,
    wasmProjRowCompiled: false,
    wasmCastReader: null,
    wasmCastReaderCompiled: false,
    batchCursor: callback || totalLen >= 2 ** 31 ? [0, 0, 0, -1] : new Int32Array(4),
    headerLen,
    scratchValues,
    expectedCols: 0,
    activeRow: scratchValues !== null ? scratchValues : [],
    col: 0,
    rowIndex: 0,
    colKinds: null,
    sampleCount: !hasHeader && initialHeaders === null ? -1 : 0,
    state: STATE_CELL_START,
    cellStart: 0,
    contentStart: 0,
    contentEnd: 0,
    tailStart: 0,
    hasEscaped: false,
    skipPos: -1,
    requestedColumns,
    projection,
    keepMask,
    columnar,
    wasmColReader: null,
    wasmColReaderQuoted: null,
    wasmColReaderVersion: -1,
  };
}

let activeTapeLength = 0;
let activeMapLength = 0;

/** Scan only quotes and record separators when discarding a long byte prefix. */
export function skipRowsBytes(
  bytes: Uint8Array,
  remaining: number,
  inQuote = false,
  pendingCR = false,
  lineDelimiter?: string
): SkipState {
  const standardLine = !lineDelimiter || lineDelimiter === "\n" ||
    lineDelimiter === "\r\n" || lineDelimiter === "\r";
  const scanner = remaining >= 64 && bytes.length >= WASM_CROSSOVER_BYTES &&
    standardLine && activeTapeLength === 0 ? getWASMSIMDScanner() : null;
  if (scanner === null) {
    return skipRowsBytesJS(bytes, remaining, inQuote, pendingCR, lineDelimiter);
  }

  return scanSkippedBytes(scanner, bytes, remaining, inQuote, pendingCR);
}

function scanSkippedBytes(
  scanner: WASMSIMDScanner, bytes: Uint8Array, remaining: number, inQuote: boolean, pendingCR: boolean
): SkipState {
  const { memoryU8, tapeU32 } = scanner;
  const length = bytes.length;
  let start = pendingCR && bytes[0] === 10 ? 1 : 0;
  while (start < length) {
    // Bound the speculative scan when the target lies near the beginning.
    const size = Math.min(length - start, WASM_CHUNK_SIZE, Math.max(WASM_CROSSOVER_BYTES, remaining * 128));
    if (bytes.buffer !== memoryU8.buffer || bytes.byteOffset + start !== WASM_INPUT_OFFSET) {
      copyIntoWASM(memoryU8, bytes, start, start + size);
    }
    // The scanner gives quotes precedence over the requested cell delimiter.
    const count = scanner.scan(size, 34);
    for (let k = 0; k < count; k++) {
      const event = tapeU32[k]!;
      const kind = event & 3;
      if (kind === 3) {
        inQuote = !inQuote;
        continue;
      }
      if (inQuote) continue;
      const pos = start + (event >>> 2);
      if (kind === 1 && pos > 0 && bytes[pos - 1] === 13) continue;
      if (--remaining === 0) {
        let offset = pos + 1;
        const pendingCR = kind === 2 && offset === length;
        if (kind === 2 && bytes[offset] === 10) offset++;
        return { offset, remaining, inQuote, pendingCR };
      }
    }
    start += size;
  }
  return { offset: length, remaining, inQuote, pendingCR: !inQuote && bytes[length - 1] === 13 };
}

let skipEncoder: TextEncoder | undefined;

export function skipRowsString(
  text: string, remaining: number, inQuote = false, pendingCR = false, lineDelimiter?: string
): SkipState {
  const standardLine = !lineDelimiter || lineDelimiter === "\n" ||
    lineDelimiter === "\r\n" || lineDelimiter === "\r";
  if (remaining < 64 || text.length < WASM_CROSSOVER_BYTES || !standardLine || activeTapeLength !== 0) {
    return skipRowsStringJS(text, remaining, inQuote, pendingCR, lineDelimiter);
  }
  // Native string searches are cheaper for sparse separators or non-ASCII text.
  const sample = text.slice(0, 1024);
  const scanner = /[\r\n]/.test(sample) && !/[^\x00-\x7f]/.test(sample) ? getWASMSIMDScanner() : null;
  if (scanner === null) return skipRowsStringJS(text, remaining, inQuote, pendingCR, lineDelimiter);
  const encoder = skipEncoder ??= new TextEncoder();

  const target = scanner.memoryU8.subarray(WASM_INPUT_OFFSET, WASM_INPUT_OFFSET + WASM_CHUNK_SIZE);
  let start = 0;
  while (start < text.length) {
    if (pendingCR) {
      if (text.charCodeAt(start) === 10) start++;
      pendingCR = false;
      if (start === text.length) break;
    }
    const size = Math.min(text.length - start, target.length, Math.max(WASM_CROSSOVER_BYTES, remaining * 128));
    const input = text.slice(start, start + size);
    const encoded = encoder.encodeInto(input, target);
    if (encoded.read !== size || encoded.written !== size) {
      // UTF-8 and UTF-16 offsets agree only for ASCII.
      const res = skipRowsStringJS(text.slice(start), remaining, inQuote, pendingCR, lineDelimiter);
      return { ...res, offset: start + res.offset };
    }
    const res = scanSkippedBytes(scanner, target.subarray(0, size), remaining, inQuote, false);
    start += res.offset;
    remaining = res.remaining;
    inQuote = res.inQuote;
    pendingCR = res.pendingCR;
    if (remaining === 0) {
      if (pendingCR && start < text.length) {
        if (text.charCodeAt(start) === 10) start++;
        pendingCR = false;
      }
      break;
    }
  }
  return { offset: start, remaining, inQuote, pendingCR };
}

function processWASMRange(
  st: WASMParseState,
  scanner: WASMSIMDScanner,
  delimCode: number,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  start = 0,
  end = st.totalLen
): void {
  const { bytes } = st;
  // Smaller decoded strings keep callback-only scans out of large allocation arenas.
  // Snap each 32 KB block boundary back up to 512 bytes onto a physical LF so
  // chunk transitions land cleanly on row boundaries instead of splitting rows.
  const blockSize = st.callback ? CALLBACK_BLOCK_SIZE : WASM_CHUNK_SIZE;
  const { memoryU8, headerI32 } = scanner;

  // A user callback or cast may enter another parser before the outer chunk finishes.
  const outerTape = activeTapeLength ? scanner.tapeU32.slice(0, activeTapeLength) : null;
  const outerMap = outerTape ? scanner.nonAsciiMap.slice(0, activeMapLength) : null;
  try {
    for (let nextStart = start; nextStart < end;) {
      const chunkStart = nextStart;
      let chunkEnd = Math.min(chunkStart + blockSize, end);
      if (st.callback && chunkEnd < end) {
        const minEnd = Math.max(chunkStart + 1024, chunkEnd - 512);
        for (let p = chunkEnd; p >= minEnd; p--) {
          if (bytes[p - 1] === 10) {
            chunkEnd = p;
            break;
          }
        }
      }
      nextStart = chunkEnd;
      const chunkLen = chunkEnd - chunkStart;
      copyIntoWASM(memoryU8, bytes, chunkStart, chunkEnd);

      const eventCount = scanner.scan(chunkLen, delimCode);
      activeTapeLength = eventCount;
      activeMapLength = (chunkLen + 63) >>> 6;
      const chunkNonAscii = headerI32[0]! !== 0;
      const chunkHasQuotes = headerI32[1]! !== 0;

      if (st.requestedColumns !== null || st.columnar !== null) {
        parseChunkAnalytics(st, chunkStart, chunkEnd, eventCount, chunkNonAscii, chunkHasQuotes, castBool, compiledCasts);
        continue;
      }

      // The first complete array row supplies a speculative width. The batch reader
      // checks every row terminator and lets the scalar loop handle jagged rows.
      if (
        st.callback && !st.wasmQuotedRawCompiled && st.expectedCols > 0 && st.headers === null &&
        !castBool && compiledCasts === null && !chunkNonAscii
      ) {
        st.wasmQuotedRawCompiled = true;
        st.wasmRawReader = createWASMQuotedRawChunkReader(st.expectedCols, false);
      }

      if (!chunkHasQuotes && st.state === STATE_CELL_START && !chunkNonAscii && compiledCasts === null) {
        if (!castBool) {
          parseChunkUnquotedRawASCII(st, chunkStart, chunkEnd, eventCount);
        } else {
          parseChunkUnquotedCastASCII(st, chunkStart, chunkEnd, eventCount);
        }
        continue;
      }

      if (!chunkNonAscii && compiledCasts === null) {
        if (!castBool) {
          parseChunkQuotedRawASCII(st, chunkStart, chunkEnd, eventCount);
        } else {
          parseChunkQuotedCastASCII(st, chunkStart, chunkEnd, eventCount);
        }
        continue;
      }

      parseChunkGeneral(st, chunkStart, chunkEnd, eventCount, chunkNonAscii, castBool, compiledCasts);
    }
  } finally {
    if (outerTape && outerMap) {
      scanner.tapeU32.set(outerTape);
      scanner.nonAsciiMap.set(outerMap);
    }
    activeTapeLength = outerTape?.length ?? 0;
    activeMapLength = outerMap?.length ?? 0;
  }
}

function finalizeWASMParseState(
  st: WASMParseState,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null
): unknown {
  const { bytes, totalLen, out, callback, columnar } = st;
  let { activeRow, col } = st;

  if (st.state === STATE_IN_QUOTE || st.state === STATE_AFTER_QUOTE) {
    let str: string;
    if (st.state === STATE_IN_QUOTE) {
      str = decodeQuotedBytes(bytes, st.contentStart, totalLen, st.hasEscaped, decodeUTF8);
    } else {
      str = decodeQuotedBytes(bytes, st.contentStart, st.contentEnd, st.hasEscaped, decodeUTF8);
      if (st.tailStart < totalLen) {
        str += decodeUTF8(bytes, st.tailStart, totalLen);
      }
    }
    const cellVal =
      !st.needHeader && compiledCasts !== null && col < compiledCasts.length
        ? compiledCasts[col]!(str)
        : str;
    activeRow[col++] = cellVal;
  } else if (st.cellStart < totalLen || col > 0) {
    let val: unknown;
    if (st.cellStart >= totalLen) {
      val =
        !st.needHeader && compiledCasts !== null && col < compiledCasts.length
          ? compiledCasts[col]!("")
          : "";
    } else if (st.needHeader) {
      val = decodeUTF8(bytes, st.cellStart, totalLen);
    } else if (compiledCasts !== null) {
      const raw = decodeUTF8(bytes, st.cellStart, totalLen);
      val = col < compiledCasts.length ? compiledCasts[col]!(raw) : raw;
    } else if (castBool) {
      val = castUnquotedBytes(bytes, st.cellStart, totalLen, decodeUTF8);
    } else {
      val = decodeUTF8(bytes, st.cellStart, totalLen);
    }
    activeRow[col++] = val;
  } else {
    return columnar !== null ? columnar.finish() : (out ?? undefined);
  }

  if (st.needHeader) {
    if (columnar !== null) {
      const hdrs = activeRow as string[];
      const proj =
        st.requestedColumns !== null ? createColumnProjection(hdrs, st.requestedColumns) : null;
      columnar.initHeaders(hdrs, proj);
      return columnar.finish();
    }
    return out ?? undefined;
  }
  if (columnar !== null) {
    columnar.pushRow(activeRow, col);
    return columnar.finish();
  }
  if (st.rowBuilder !== null) {
    while (col < st.headerLen) activeRow[col++] = undefined;
    const obj = st.rowBuilder(activeRow);
    if (out !== null) out.push(obj);
    else callback!(obj, st.rowIndex++);
  } else {
    if (col < st.expectedCols) activeRow.length = col;
    if (out !== null) out.push(activeRow);
    else callback!(activeRow, st.rowIndex++);
  }

  return out ?? undefined;
}

function parseBytesWithWASM(
  bytes: Uint8Array,
  scanner: WASMSIMDScanner,
  delimCode: number,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  callback?: (row: unknown, index: number) => void,
  requestedColumns: readonly string[] | null = null,
  columnar: ColumnarCollector | null = null
): unknown {
  const st = createWASMParseState(
    scanner,
    bytes,
    bytes.length,
    hasHeader,
    initialHeaders,
    callback,
    requestedColumns,
    columnar
  );
  processWASMRange(st, scanner, delimCode, castBool, compiledCasts);
  return finalizeWASMParseState(st, castBool, compiledCasts);
}

const EMPTY_U8 = new Uint8Array(0);

export interface WASMStreamParser {
  push(chunk: Uint8Array): void;
  finish(): unknown[] | undefined;
}

export function createWASMStreamParser(
  scanner: WASMSIMDScanner,
  delimCode: number,
  hasHeader: boolean,
  initialHeaders: readonly string[] | null,
  castBool: boolean,
  compiledCasts: CompiledParseCastFn[] | null,
  callback?: (row: unknown, index: number) => void,
  requestedColumns: readonly string[] | null = null
): WASMStreamParser {
  const st = createWASMParseState(
    scanner,
    EMPTY_U8,
    0,
    hasHeader,
    initialHeaders,
    callback,
    requestedColumns,
    null
  );
  let pending: Uint8Array = EMPTY_U8;
  let pendingLen = 0;
  let scanned = 0;

  function reserve(size: number): void {
    if (pending.length >= size) return;
    const next = allocBytes(Math.max(256, size, pending.length * 2));
    if (pendingLen > 0) next.set(pending.subarray(0, pendingLen));
    pending = next;
  }

  function consume(bytes: Uint8Array, length: number): void {
    // A final CR or quote needs one byte of lookahead. Earlier events can
    // already inspect that final byte, for example to recognize doubled quotes.
    const tail = bytes[length - 1];
    const end = tail === 13 || tail === 34 ? length - 1 : length;
    st.bytes = bytes;
    st.totalLen = length;
    processWASMRange(st, scanner, delimCode, castBool, compiledCasts, scanned, end);

    // Keep the unfinished field for decoding, but scan each event only once.
    const fieldStart = st.state === STATE_CELL_START ? st.cellStart : st.contentStart;
    const keepFrom = Math.max(0, Math.min(fieldStart, end));
    const keepLen = length - keepFrom;
    if (keepLen > 0) {
      if (bytes === pending) {
        if (keepFrom > 0) pending.copyWithin(0, keepFrom, length);
      } else {
        reserve(keepLen);
        pending.set(bytes.subarray(keepFrom, length));
      }
    }
    pendingLen = keepLen;
    scanned = end - keepFrom;
    st.cellStart -= keepFrom;
    st.contentStart -= keepFrom;
    st.contentEnd -= keepFrom;
    st.tailStart -= keepFrom;
    st.skipPos = st.skipPos >= keepFrom ? st.skipPos - keepFrom : -1;
    st.bytes = EMPTY_U8;
    st.totalLen = 0;
  }

  function append(chunk: Uint8Array): void {
    const length = pendingLen + chunk.length;
    reserve(length);
    pending.set(chunk, pendingLen);
    consume(pending, length);
  }

  return {
    push(chunk: Uint8Array): void {
      if (chunk.length === 0) return;
      if (pendingLen > 0) {
        // Complete the boundary row in owned memory. When this physical LF is
        // quoted, consume() retains the partial field and append() resumes it.
        if (chunk.length > 4096) {
          let lf = -1;
          for (let i = 0; i < 1024; i++) {
            if (chunk[i] === 10) {
              lf = i;
              break;
            }
          }
          if (lf !== -1) {
            append(chunk.subarray(0, lf + 1));
            chunk = chunk.subarray(lf + 1);
          }
        }
        if (pendingLen > 0) {
          append(chunk);
          return;
        }
      }
      consume(chunk, chunk.length);
    },

    finish(): unknown[] | undefined {
      st.bytes = pending;
      st.totalLen = pendingLen;
      processWASMRange(st, scanner, delimCode, castBool, compiledCasts, scanned, pendingLen);
      const result = finalizeWASMParseState(st, castBool, compiledCasts) as unknown[] | undefined;
      pending = EMPTY_U8;
      st.bytes = EMPTY_U8;
      return result;
    },
  };
}

/**
 * Pure TypeScript Uint8Array parser (used for small buffers, custom multi-char delimiters,
 * and automatic fallback when WASM SIMD128 is unavailable).
 */
export function parseBytesJS(
  rawBytes: Uint8Array,
  options: ResolvedParseOptions,
  deserialize: CSVDeserializeMap,
  callback?: (row: unknown, index: number) => void
): unknown {
  const bytes = stripBOMBytes(rawBytes);
  const hasHeader = options.header === true || Array.isArray(options.header);
  const initialHeaders = Array.isArray(options.header) ? options.header : null;
  const requestedColumns = hasHeader && options.columns !== undefined ? options.columns : null;
  const isColumnar = !callback && options.layout === "columns";

  if (bytes.length === 0 || isBlankBytes(bytes)) {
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

  const len = bytes.length;
  const delimBytes = new TextEncoder().encode(options.cellDelimiter);
  const delimLen = delimBytes.length;
  const delim0 = delimBytes[0]!;
  const nlBytes = new TextEncoder().encode(options.lineDelimiter);
  const nlLen = nlBytes.length;
  const nl0 = nlBytes[0]!;
  const standardNewline =
    options.lineDelimiter === "\r\n" ||
    options.lineDelimiter === "\n" ||
    options.lineDelimiter === "\r";

  const compiledCasts = compileParseCasts(options.cast, deserialize);
  const castBool = options.cast !== false && compiledCasts === null;
  const columnar = isColumnar ? new ColumnarCollector(hasHeader, castBool || compiledCasts !== null) : null;

  const out: unknown[] | null = callback || columnar !== null ? null : [];
  let headers: string[] | null = initialHeaders ? initialHeaders.slice() : null;
  let needHeader = hasHeader && headers === null;
  let projection: ColumnProjection | null =
    headers !== null && requestedColumns !== null
      ? createColumnProjection(headers, requestedColumns)
      : null;
  let rowBuilder: ObjectRowBuilder | null =
    headers !== null
      ? projection !== null
        ? createProjectedObjectRowBuilder(projection)
        : createObjectRowBuilder(headers)
      : null;
  if (columnar !== null && headers !== null) {
    columnar.initHeaders(headers, projection);
  }
  let headerLen = headers ? headers.length : 0;

  let pos = 0;
  let rowIndex = 0;

  const matchesAt = (offset: number, pattern: Uint8Array): boolean => {
    if (offset + pattern.length > len) return false;
    for (let i = 1; i < pattern.length; i++) {
      if (bytes[offset + i] !== pattern[i]) return false;
    }
    return true;
  };

  while (pos < len) {
    if (standardNewline) {
      const b = bytes[pos]!;
      if (b === 10) {
        pos++;
        continue;
      }
      if (b === 13) {
        pos += pos + 1 < len && bytes[pos + 1] === 10 ? 2 : 1;
        continue;
      }
    } else if (bytes[pos] === nl0 && matchesAt(pos, nlBytes)) {
      pos += nlLen;
      continue;
    }

    const row: unknown[] = [];
    let col = 0;

    while (true) {
      let cellValue: unknown;
      let hitEOL = false;
      let hitEOF = false;

      if (pos < len && bytes[pos] === 34) {
        const contentStart = pos + 1;
        let scan = contentStart;
        let hasEscaped = false;
        let contentEnd = len;
        let afterQuote = len;

        while (scan < len) {
          const qIdx = bytes.indexOf(34, scan);
          if (qIdx === -1) {
            contentEnd = len;
            afterQuote = len;
            break;
          }
          if (qIdx + 1 < len && bytes[qIdx + 1] === 34) {
            hasEscaped = true;
            scan = qIdx + 2;
            continue;
          }
          contentEnd = qIdx;
          afterQuote = qIdx + 1;
          break;
        }

        let strVal = decodeQuotedBytes(bytes, contentStart, contentEnd, hasEscaped, decodeUTF8);
        const tailStart = afterQuote;
        while (afterQuote < len) {
          const b = bytes[afterQuote]!;
          if (b === delim0 && (delimLen === 1 || matchesAt(afterQuote, delimBytes))) {
            if (afterQuote > tailStart) strVal += decodeUTF8(bytes, tailStart, afterQuote);
            pos = afterQuote + delimLen;
            break;
          }
          if (standardNewline) {
            if (b === 10) {
              if (afterQuote > tailStart) strVal += decodeUTF8(bytes, tailStart, afterQuote);
              pos = afterQuote + 1;
              hitEOL = true;
              break;
            }
            if (b === 13) {
              if (afterQuote > tailStart) strVal += decodeUTF8(bytes, tailStart, afterQuote);
              pos = afterQuote + 1 < len && bytes[afterQuote + 1] === 10 ? afterQuote + 2 : afterQuote + 1;
              hitEOL = true;
              break;
            }
          } else if (b === nl0 && matchesAt(afterQuote, nlBytes)) {
            if (afterQuote > tailStart) strVal += decodeUTF8(bytes, tailStart, afterQuote);
            pos = afterQuote + nlLen;
            hitEOL = true;
            break;
          }
          afterQuote++;
        }

        if (afterQuote >= len) {
          if (afterQuote > tailStart) strVal += decodeUTF8(bytes, tailStart, len);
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
          const b = bytes[pos]!;
          if (b === delim0 && (delimLen === 1 || matchesAt(pos, delimBytes))) {
            cellEnd = pos;
            pos += delimLen;
            break;
          }
          if (standardNewline) {
            if (b === 10) {
              cellEnd = pos;
              pos += 1;
              hitEOL = true;
              break;
            }
            if (b === 13) {
              cellEnd = pos;
              pos += pos + 1 < len && bytes[pos + 1] === 10 ? 2 : 1;
              hitEOL = true;
              break;
            }
          } else if (b === nl0 && matchesAt(pos, nlBytes)) {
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
          cellValue = decodeUTF8(bytes, cellStart, cellEnd);
        } else if (compiledCasts !== null) {
          const raw = decodeUTF8(bytes, cellStart, cellEnd);
          cellValue = col < compiledCasts.length ? compiledCasts[col]!(raw) : raw;
        } else if (castBool) {
          cellValue = castUnquotedBytes(bytes, cellStart, cellEnd, decodeUTF8) as CSVCell;
        } else {
          cellValue = decodeUTF8(bytes, cellStart, cellEnd);
        }
      }

      row.push(cellValue);
      col++;

      if (hitEOL || hitEOF) break;

      if (pos === len) {
        let trailing: unknown = "";
        if (!needHeader && compiledCasts !== null && col < compiledCasts.length) {
          trailing = compiledCasts[col]!("");
        }
        row.push(trailing);
        col++;
        break;
      }
    }

    if (needHeader) {
      headers = row as string[];
      headerLen = headers.length;
      if (requestedColumns !== null) {
        projection = createColumnProjection(headers, requestedColumns);
        rowBuilder = createProjectedObjectRowBuilder(projection);
      } else {
        rowBuilder = createObjectRowBuilder(headers);
      }
      if (columnar !== null) {
        columnar.initHeaders(headers, projection);
      }
      needHeader = false;
      continue;
    }

    if (columnar !== null) {
      columnar.pushRow(row, row.length);
    } else if (rowBuilder !== null) {
      while (row.length < headerLen) row.push(undefined);
      const obj = rowBuilder(row);
      if (out !== null) out.push(obj);
      else callback!(obj, rowIndex++);
    } else {
      if (out !== null) out.push(row);
      else callback!(row, rowIndex++);
    }
  }

  return columnar !== null ? columnar.finish() : (out ?? undefined);
}

export function parseBytes(
  rawBytes: Uint8Array,
  options: ResolvedParseOptions,
  deserialize: CSVDeserializeMap,
  callback?: (row: unknown, index: number) => void
): unknown {
  const bytes = stripBOMBytes(rawBytes);
  const hasHeader = options.header === true || Array.isArray(options.header);
  const initialHeaders = Array.isArray(options.header) ? options.header : null;
  const requestedColumns = hasHeader && options.columns !== undefined ? options.columns : null;
  const isColumnar = !callback && options.layout === "columns";

  if (bytes.length === 0 || isBlankBytes(bytes)) {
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

  if (bytes.length < WASM_CROSSOVER_BYTES) {
    return parseString(UTF8_DECODER.decode(bytes), options, deserialize, callback);
  }

  const standardNewline =
    options.lineDelimiter === "\r\n" ||
    options.lineDelimiter === "\n" ||
    options.lineDelimiter === "\r";

  if (
    standardNewline &&
    options.cellDelimiter.length === 1 &&
    options.cellDelimiter.charCodeAt(0) < 128
  ) {
    const scanner = getWASMSIMDScanner();
    if (scanner !== null) {
      const compiledCasts = compileParseCasts(options.cast, deserialize);
      const castBool = options.cast !== false && compiledCasts === null;
      const columnar = isColumnar ? new ColumnarCollector(hasHeader, castBool || compiledCasts !== null) : null;
      return parseBytesWithWASM(
        bytes,
        scanner,
        options.cellDelimiter.charCodeAt(0),
        hasHeader,
        initialHeaders,
        castBool,
        compiledCasts,
        callback,
        requestedColumns,
        columnar
      );
    }
  }

  return parseBytesJS(rawBytes, options, deserialize, callback);
}
