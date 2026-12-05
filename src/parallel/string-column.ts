import {
  CAST_LEAD,
  parseBooleanFromBytes,
  parseNumberFromBytes,
} from "../parse/cast";
import { getWASMSIMDScanner, WASM_CHUNK_SIZE, WASM_INPUT_OFFSET } from "../parse/wasm-simd";
import type { ParseSliceResponse } from "./threads-worker";
import type { StringColumnChunk } from "./types";
import { ensureWASMColumnarPacker } from "./wasm-packer";
import {
  WASM_COL_DATA_PTR_OFFSET,
  WASM_COL_MAP_OFFSET,
  WASM_COL_MODE_OFFSET,
  WASM_COL_OFFS_PTR_OFFSET,
  WASM_COL_STR_BASE_OFFSET,
  WASM_COL_STR_END_OFFSET,
  WASM_PACK_MAX_COLS,
  WASM_PACK_STRING_PADDING,
  WASM_SCRATCH_OFFSET,
} from "./wasm-packer-bytes";

const UTF8_DECODER = /*#__PURE__*/ new TextDecoder("utf-8");
const LATIN1_DECODER = /*#__PURE__*/ new TextDecoder("latin1");
const HAS_NODE_BUFFER = typeof Buffer !== "undefined";
const USE_SUBSTRING = typeof (globalThis as Record<string, unknown>).Bun !== "undefined";

function isRangeASCII(data: Uint8Array, start: number, end: number): boolean {
  for (let i = start; i < end; i++) {
    if (data[i]! >= 128) return false;
  }
  return true;
}

function decodeSlice(data: Uint8Array, start: number, end: number): string {
  const len = end - start;
  if (len === 0) return "";
  if (len === 1) {
    const b = data[start]!;
    if (b < 0x80) return String.fromCharCode(b);
  }
  if (HAS_NODE_BUFFER) {
    return Buffer.from(data.buffer, data.byteOffset + start, len).toString("utf8");
  }
  return UTF8_DECODER.decode(data.subarray(start, end));
}

/**
 * Zero-copy Arrow-style UTF-8 string column backed by one or more
 * `{ data: Uint8Array, offsets: Uint32Array }` chunks transferred from workers.
 */
export class StringColumn implements Iterable<string> {
  readonly chunks: readonly StringColumnChunk[];
  readonly length: number;
  readonly byteLength: number;

  constructor(chunks: readonly StringColumnChunk[]) {
    this.chunks = chunks;
    let totalRows = 0;
    let totalBytes = 0;
    for (let i = 0; i < chunks.length; i++) {
      const c = chunks[i]!;
      totalRows += c.length;
      totalBytes += c.data.byteLength;
    }
    this.length = totalRows;
    this.byteLength = totalBytes;
  }

  private locate(index: number): { chunk: StringColumnChunk; local: number } | null {
    if (index < 0 || index >= this.length) return null;
    const chunks = this.chunks;
    const n = chunks.length;
    if (n === 1) return { chunk: chunks[0]!, local: index };
    let lo = 0;
    let hi = n - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      const c = chunks[mid]!;
      if (index < c.startRow) {
        hi = mid - 1;
      } else if (index >= c.startRow + c.length) {
        lo = mid + 1;
      } else {
        return { chunk: c, local: index - c.startRow };
      }
    }
    return null;
  }

  /** Returns the decoded JS string at `index`, or `undefined` if out of bounds. */
  get(index: number): string | undefined {
    const loc = this.locate(index);
    if (!loc) return undefined;
    const { chunk, local } = loc;
    return decodeSlice(chunk.data, chunk.offsets[local]!, chunk.offsets[local + 1]!);
  }

  /** Returns a zero-copy UTF-8 `Uint8Array` view of the cell at `index`. */
  getBytes(index: number): Uint8Array | undefined {
    const loc = this.locate(index);
    if (!loc) return undefined;
    const { chunk, local } = loc;
    return chunk.data.subarray(chunk.offsets[local]!, chunk.offsets[local + 1]!);
  }

  /** Materializes all cells into a standard `string[]`. */
  toArray(): string[] {
    const out = new Array<string>(this.length);
    const chunks = this.chunks;
    let writeIdx = 0;
    for (let ci = 0; ci < chunks.length; ci++) {
      const { data, offsets, length } = chunks[ci]!;
      if (length === 0) continue;
      if (data.byteLength === 0) {
        for (let i = 0; i < length; i++) out[writeIdx++] = "";
        continue;
      }
      // UTF-8 never produces more code units than input bytes. Equal lengths
      // mean every byte offset is also a string index, even for a lone invalid byte.
      const decoded = UTF8_DECODER.decode(data);
      const byteAligned = decoded.length === data.byteLength;
      const chunkStr = byteAligned ? decoded : LATIN1_DECODER.decode(data);
      let prev = offsets[0]!;
      if (byteAligned) {
        if (USE_SUBSTRING) {
          for (let i = 0; i < length; i++) {
            const next = offsets[i + 1]!;
            out[writeIdx++] = prev === next ? "" : chunkStr.substring(prev, next);
            prev = next;
          }
        } else {
          for (let i = 0; i < length; i++) {
            const next = offsets[i + 1]!;
            out[writeIdx++] = prev === next ? "" : chunkStr.slice(prev, next);
            prev = next;
          }
        }
      } else {
        for (let i = 0; i < length; i++) {
          const next = offsets[i + 1]!;
          if (prev === next) {
            out[writeIdx++] = "";
          } else if (isRangeASCII(data, prev, next)) {
            out[writeIdx++] = USE_SUBSTRING
              ? chunkStr.substring(prev, next)
              : chunkStr.slice(prev, next);
          } else {
            out[writeIdx++] = decodeSlice(data, prev, next);
          }
          prev = next;
        }
      }
    }
    return out;
  }

  *[Symbol.iterator](): IterableIterator<string> {
    const chunks = this.chunks;
    for (let ci = 0; ci < chunks.length; ci++) {
      const { data, offsets, length } = chunks[ci]!;
      for (let i = 0; i < length; i++) {
        yield decodeSlice(data, offsets[i]!, offsets[i + 1]!);
      }
    }
  }
}

export interface PackedColumnResult {
  kind: "f64" | "str" | "bool";
  /** Indices of rows ending before this column. An explicit empty field is present. */
  missingRows?: number[];
  f64?: Float64Array;
  data?: Uint8Array;
  offsets?: Uint32Array;
  bits?: Uint8Array;
}

export interface PackedSliceResult {
  rowCount: number;
  columns: PackedColumnResult[];
}

const MODE_UNSET = 0;
const MODE_F64 = 1;
const MODE_STR = 2;
const MODE_BOOL = 3;

const QUOTE_BYTE = 34;

function growF64(buf: Float64Array, minCap: number): Float64Array {
  let cap = buf.length || 1024;
  while (cap < minCap) cap *= 2;
  const next = new Float64Array(cap);
  next.set(buf);
  return next;
}

function growU32(buf: Uint32Array, minCap: number): Uint32Array {
  let cap = buf.length || 1025;
  while (cap < minCap) cap *= 2;
  const next = new Uint32Array(cap);
  next.set(buf);
  return next;
}

function growU8(buf: Uint8Array, minCap: number): Uint8Array {
  let cap = buf.length || 4096;
  while (cap < minCap) cap *= 2;
  const next = new Uint8Array(cap);
  next.set(buf);
  return next;
}

function unescapeQuotedBytes(
  src: Uint8Array,
  start: number,
  end: number,
  dst: Uint8Array,
  dstPos: number
): number {
  let p = dstPos;
  for (let i = start; i < end; i++) {
    const b = src[i]!;
    dst[p++] = b;
    if (b === QUOTE_BYTE && i + 1 < end && src[i + 1] === QUOTE_BYTE) {
      i++;
    }
  }
  return p;
}

export interface PackedInputReader {
  length: number;
  blocks?: Uint8Array[];
  readInto(target: Uint8Array, targetOffset: number, length: number, position: number): number;
}

export function createFileSlice(
  fd: number,
  start: number,
  end: number,
  read: (fd: number, target: Uint8Array, offset: number, length: number, position: number) => number
): PackedInputReader {
  return {
    length: end - start,
    readInto(target, targetOffset, length, position) {
      let copied = 0;
      while (copied < length) {
        const n = read(fd, target, targetOffset + copied, length - copied, start + position + copied);
        if (n === 0) break;
        copied += n;
      }
      return copied;
    },
  };
}

export interface PackedGroups {
  slabs: ArrayBuffer[];
  data: ArrayBuffer[];
}

// The header gives row/column counts, text and metadata starts, number of
// metadata lanes in the data block, and its index. A length or tag follows per column.
const GROUP_HEADER_WORDS = 6;
const GROUP_F64 = -1;
const GROUP_BOOL = -2;

function metadataOffset(offset: number, code: number): number {
  const align = code === GROUP_F64 ? 8 : code === GROUP_BOOL ? 1 : 4;
  return Math.ceil(offset / align) * align;
}

function metadataLength(rows: number, code: number): number {
  return code === GROUP_F64 ? rows * 8 : code === GROUP_BOOL ? Math.ceil(rows / 8) : (rows + 1) * 4;
}

export function unpackWorkerGroups(response: ParseSliceResponse): PackedSliceResult[] {
  if (!response.groupSlabs) return [response];
  let remaining = response.rowCount;
  const groups = response.groupSlabs.map(slab => {
    const header = new Int32Array(slab, 0, Math.floor(slab.byteLength / 4));
    const rows = header[0]!;
    const count = header[1]!;
    let text = header[2]!;
    let offset = header[3]!;
    const inputMetadataColumns = header[4]!;
    const data = response.groupData![header[5]!]!;
    const columns = new Array<PackedColumnResult>(count);
    for (let c = 0; c < count; c++) {
      if (c === inputMetadataColumns) offset = (GROUP_HEADER_WORDS + count) * 4;
      const buffer = c < inputMetadataColumns ? data : slab;
      const code = header[GROUP_HEADER_WORDS + c]!;
      offset = metadataOffset(offset, code);
      if (code === GROUP_F64) {
        columns[c] = { kind: "f64", f64: new Float64Array(buffer, offset, rows) };
      } else if (code === GROUP_BOOL) {
        columns[c] = { kind: "bool", bits: new Uint8Array(buffer, offset, metadataLength(rows, code)) };
      } else {
        columns[c] = {
          kind: "str", data: new Uint8Array(data, text, code),
          offsets: new Uint32Array(buffer, offset, rows + 1),
        };
        text += code;
      }
      offset += metadataLength(rows, code);
    }
    remaining -= rows;
    return { rowCount: rows, columns };
  });
  if (remaining) groups.push({ rowCount: remaining, columns: response.columns });
  return groups;
}

/**
 * Parses a UTF-8 byte slice directly into packed columnar buffers (Float64Array
 * for numeric columns, bit-packed Uint8Array bitsets for boolean columns, and
 * packed UTF-8 Uint8Array + Uint32Array offsets for string/mixed columns) using WASM SIMD128.
 *
 * Allocates zero JS strings and zero boolean arrays while scanning.
 */
export function parseBytesPackedColumnar(
  input: Uint8Array | PackedInputReader,
  delimCode: number,
  colCount: number,
  cast: boolean,
  sourceIndices: Int32Array | null = null,
  estimatedRows = 1024,
  ownedGroups?: PackedGroups
): PackedSliceResult {
  let inputLen = input.length;
  if (inputLen === 0 || colCount <= 0) {
    return { rowCount: 0, columns: [] };
  }

  const outCols = sourceIndices ? sourceIndices.length : colCount;
  // Only a transferred worker snapshot may be overwritten. Projected results
  // should not keep the entire source allocation alive for a few columns.
  const owned = ownedGroups && sourceIndices === null && inputLen <= 0x7fffffff
    ? input instanceof Uint8Array ? [input] : input.blocks
    : undefined;
  const groupBytes = owned ? Math.min(WASM_CHUNK_SIZE, inputLen) : inputLen;
  const typedRowCapacity = Math.max(32, Math.min(524288, estimatedRows));
  const stringRowCapacity = owned ? Math.min(256, typedRowCapacity) : typedRowCapacity;

  // Map source column index -> output column index (-1 if projected out).
  let srcToOut: Int32Array | null = null;
  let maxNeededSrc = colCount - 1;
  if (sourceIndices !== null) {
    let maxIdx = -1;
    for (let i = 0; i < sourceIndices.length; i++) {
      if (sourceIndices[i]! > maxIdx) maxIdx = sourceIndices[i]!;
    }
    maxNeededSrc = maxIdx;
    srcToOut = new Int32Array(Math.max(colCount, maxIdx + 1)).fill(-1);
    for (let i = 0; i < sourceIndices.length; i++) {
      const si = sourceIndices[i]!;
      if (si >= 0) srcToOut[si] = i;
    }
  }

  // Use WASM SIMD128 scanner over 256KB chunks (or JS scan fallback if WASM unavailable)
  const scanner = getWASMSIMDScanner();
  const packer = ensureWASMColumnarPacker(scanner);
  let canUsePacker =
    packer !== null &&
    colCount <= WASM_PACK_MAX_COLS &&
    outCols <= WASM_PACK_MAX_COLS;
  if (canUsePacker && sourceIndices !== null) {
    const seenOut = new Uint8Array(colCount);
    for (let i = 0; i < sourceIndices.length; i++) {
      const si = sourceIndices[i]!;
      if (si >= colCount) {
        canUsePacker = false;
        break;
      }
      if (si >= 0) {
        if (seenOut[si] === 1) {
          canUsePacker = false;
          break;
        }
        seenOut[si] = 1;
      }
    }
  }

  // The first packed batch measures each column's share of the input.
  const initBytesCap = Math.max(
    256,
    Math.min(canUsePacker ? (owned ? 1024 : 8192) : 2 * 1024 * 1024, Math.ceil((inputLen / colCount) * 1.2))
  );

  const modes = new Uint8Array(outCols);
  const f64Cols: (Float64Array | null)[] = new Array(outCols).fill(null);
  const strData: (Uint8Array | null)[] = new Array(outCols).fill(null);
  const strOffs: (Uint32Array | null)[] = new Array(outCols).fill(null);
  const strPos = new Uint32Array(outCols);
  const boolBits: (Uint8Array | null)[] = new Array(outCols).fill(null);

  if (!cast) {
    for (let c = 0; c < outCols; c++) {
      modes[c] = MODE_STR;
      strData[c] = new Uint8Array(initBytesCap);
      strOffs[c] = new Uint32Array(stringRowCapacity + 1);
    }
  }

  let rowCount = 0;
  let blockIndex = 0;
  let blockStart = 0;
  let blockOutput = -1;
  let packedEnd = 0;
  let groupStart = 0;
  const groupCodes = owned ? new Int32Array(outCols) : null;
  let missingRows: (number[] | undefined)[] | undefined;

  function takeGroup(consumed: number, batchRows = 0): boolean {
    const rows = rowCount + batchRows;
    if (!owned || !groupCodes || missingRows || rows === 0) return false;
    let textBytes = 0;
    for (let c = 0; c < outCols; c++) {
      const mode = modes[c]!;
      if (mode === MODE_F64) groupCodes[c] = GROUP_F64;
      else if (mode === MODE_BOOL && !batchRows) groupCodes[c] = GROUP_BOOL;
      else if (mode === MODE_STR) {
        let length = strPos[c]!;
        if (batchRows) {
          const p = scanner!.memoryI32[(WASM_COL_OFFS_PTR_OFFSET >>> 2) + c]! >>> 2;
          length = scanner!.memoryU32[p + batchRows]!;
        }
        if (length > 0x7fffffff) return false;
        groupCodes[c] = length;
        textBytes += length;
      } else return false;
    }
    // Numeric demotion can expand a short token into a longer decimal string.
    if (ownedGroups!.data.length === 0 && textBytes < consumed / 2) return false;
    let source = owned[blockIndex]!;
    let prefix = Math.min(source.length, consumed - blockStart);
    while (textBytes > prefix - packedEnd && prefix === source.length && blockIndex + 1 < owned.length) {
      if (blockOutput !== -1) source.fill(0, packedEnd);
      blockStart += source.length;
      source = owned[++blockIndex]!;
      prefix = Math.min(source.length, consumed - blockStart);
      packedEnd = 0;
      blockOutput = -1;
    }
    const reuse = textBytes <= prefix - packedEnd;
    if (!reuse && owned.length === 1) return false;
    // A batch spanning two input windows can exceed either contiguous prefix.
    const destination = reuse ? source : new Uint8Array(textBytes);
    const dataIndex = reuse && blockOutput >= 0 ? blockOutput : ownedGroups!.data.length;
    if (dataIndex === ownedGroups!.data.length) {
      ownedGroups!.data.push(destination.buffer as ArrayBuffer);
      if (reuse) blockOutput = dataIndex;
    }
    const textStart = reuse ? packedEnd : 0;
    const limit = reuse ? prefix : textBytes;
    const textEnd = textStart + textBytes;
    const rawMetadata = Math.ceil(textEnd / 8) * 8;
    let inputMetadataColumns = 0;
    let rawEnd = rawMetadata;
    let slabBytes = (GROUP_HEADER_WORDS + outCols) * 4;
    for (let c = 0; c < outCols; c++) {
      const code = groupCodes[c]!;
      const size = metadataLength(rows, code);
      const next = metadataOffset(rawEnd, code) + size;
      if (c === inputMetadataColumns && next <= limit) {
        rawEnd = next;
        inputMetadataColumns++;
      } else {
        slabBytes = metadataOffset(slabBytes, code) + size;
      }
    }

    const slab = new ArrayBuffer(slabBytes);
    const header = new Int32Array(slab, 0, GROUP_HEADER_WORDS + outCols);
    header.set([rows, outCols, textStart, rawMetadata, inputMetadataColumns, dataIndex]);
    header.set(groupCodes, GROUP_HEADER_WORDS);
    let text = textStart;
    let offset = rawMetadata;
    if (inputMetadataColumns && textEnd < rawMetadata) destination.fill(0, textEnd, rawMetadata);
    for (let c = 0; c < outCols; c++) {
      if (c === inputMetadataColumns) offset = header.byteLength;
      const inRaw = c < inputMetadataColumns;
      const buffer = inRaw ? destination.buffer : slab;
      const code = groupCodes[c]!;
      const aligned = metadataOffset(offset, code);
      if (inRaw && aligned > offset) destination.fill(0, offset, aligned);
      offset = aligned;
      const p = batchRows ? scanner!.memoryI32[(WASM_COL_DATA_PTR_OFFSET >>> 2) + c]! : 0;
      if (code === GROUP_F64) {
        const values = new Float64Array(buffer, offset, rows);
        if (rowCount) values.set(f64Cols[c]!.subarray(0, rowCount));
        if (batchRows) values.set(scanner!.memoryF64.subarray(p >>> 3, (p >>> 3) + batchRows), rowCount);
      } else if (code === GROUP_BOOL) {
        const bits = boolBits[c]!.subarray(0, Math.ceil(rows / 8));
        new Uint8Array(buffer, offset, bits.length).set(bits);
        bits.fill(0);
      } else {
        const offsets = new Uint32Array(buffer, offset, rows + 1);
        offsets.set(strOffs[c]!.subarray(0, rowCount + 1));
        const prefixBytes = strPos[c]!;
        if (prefixBytes) destination.set(strData[c]!.subarray(0, prefixBytes), text);
        if (batchRows) {
          const op = scanner!.memoryI32[(WASM_COL_OFFS_PTR_OFFSET >>> 2) + c]! >>> 2;
          offsets.set(scanner!.memoryU32.subarray(op + 1, op + batchRows + 1), rowCount + 1);
          destination.set(scanner!.memoryU8.subarray(p, p + code - prefixBytes), text + prefixBytes);
        }
        text += code;
        strPos[c] = 0;
      }
      offset += metadataLength(rows, code);
    }
    if (reuse) packedEnd = inputMetadataColumns ? rawEnd : textEnd;
    ownedGroups!.slabs.push(slab);
    rowCount = 0;
    groupStart = consumed;
    return true;
  }
  let colIdx = 0;

  // Fields can span multiple scanner windows.
  let carry = new Uint8Array(0);
  let carryLen = 0;

  function appendCarry(src: Uint8Array, start: number, end: number): void {
    const add = end - start;
    if (add <= 0) return;
    if (carryLen + add > carry.length) {
      const next = new Uint8Array(Math.max(256, (carryLen + add) * 2));
      if (carryLen > 0) next.set(carry.subarray(0, carryLen), 0);
      carry = next;
    }
    carry.set(src.subarray(start, end), carryLen);
    carryLen += add;
  }

  function demoteF64ToStr(c: number): void {
    const f64 = f64Cols[c]!;
    let data: Uint8Array = new Uint8Array(Math.max(initBytesCap, rowCount * 12));
    const offs = new Uint32Array(Math.max(stringRowCapacity + 1, rowCount + 2));
    let pos = 0;
    for (let i = 0; i < rowCount; i++) {
      const s = String(f64[i]!);
      const sLen = s.length;
      if (pos + sLen > data.length) data = growU8(data, pos + sLen);
      for (let k = 0; k < sLen; k++) data[pos++] = s.charCodeAt(k);
      offs[i + 1] = pos;
    }
    f64Cols[c] = null;
    strData[c] = data;
    strOffs[c] = offs;
    strPos[c] = pos;
    modes[c] = MODE_STR;
  }

  function demoteBoolToStr(c: number): void {
    const bits = boolBits[c]!;
    const data = new Uint8Array(Math.max(initBytesCap, rowCount * 5));
    const offs = new Uint32Array(Math.max(stringRowCapacity + 1, rowCount + 2));
    let pos = 0;
    for (let i = 0; i < rowCount; i++) {
      if (((bits[i >>> 3]! >>> (i & 7)) & 1) !== 0) {
        data[pos] = 116;
        data[pos + 1] = 114;
        data[pos + 2] = 117;
        data[pos + 3] = 101;
        pos += 4;
      } else {
        data[pos] = 102;
        data[pos + 1] = 97;
        data[pos + 2] = 108;
        data[pos + 3] = 115;
        data[pos + 4] = 101;
        pos += 5;
      }
      offs[i + 1] = pos;
    }
    boolBits[c] = null;
    strData[c] = data;
    strOffs[c] = offs;
    strPos[c] = pos;
    modes[c] = MODE_STR;
  }

  function appendToStrCol(
    c: number,
    src: Uint8Array,
    start: number,
    end: number,
    hasEscapedQuotes: boolean
  ): void {
    const len = end - start;
    let data = strData[c]!;
    let pos = strPos[c]!;
    if (pos + len > data.length) {
      data = growU8(data, pos + len);
      strData[c] = data;
    }
    if (hasEscapedQuotes) {
      pos = unescapeQuotedBytes(src, start, end, data, pos);
    } else if (len <= 32) {
      for (let i = 0; i < len; i++) data[pos++] = src[start + i]!;
    } else {
      data.set(src.subarray(start, end), pos);
      pos += len;
    }
    strPos[c] = pos;
    let offs = strOffs[c]!;
    if (rowCount + 1 >= offs.length) {
      offs = growU32(offs, rowCount + 2);
      strOffs[c] = offs;
    }
    offs[rowCount + 1] = pos;
  }

  function pushEmptyCell(c: number): void {
    const m = modes[c]!;
    if (m === MODE_STR) {
      let offs = strOffs[c]!;
      if (rowCount + 1 >= offs.length) {
        offs = growU32(offs, rowCount + 2);
        strOffs[c] = offs;
      }
      offs[rowCount + 1] = strPos[c]!;
    } else if (m === MODE_UNSET) {
      modes[c] = MODE_STR;
      strData[c] = new Uint8Array(initBytesCap);
      const offs = new Uint32Array(Math.max(stringRowCapacity + 1, rowCount + 2));
      strOffs[c] = offs;
      offs[rowCount + 1] = 0;
    } else {
      if (m === MODE_F64) demoteF64ToStr(c);
      else demoteBoolToStr(c);
      let offs = strOffs[c]!;
      if (rowCount + 1 >= offs.length) {
        offs = growU32(offs, rowCount + 2);
        strOffs[c] = offs;
      }
      offs[rowCount + 1] = strPos[c]!;
    }
  }

  function pushMissingCell(c: number): void {
    missingRows ??= new Array(outCols);
    (missingRows[c] ??= []).push(rowCount);
    switch (modes[c]) {
      case MODE_STR:
        pushEmptyCell(c);
        break;
      case MODE_F64: {
        const f64 = f64Cols[c]!;
        if (rowCount >= f64.length) f64Cols[c] = growF64(f64, rowCount + 1);
        break;
      }
      case MODE_BOOL: {
        const bits = boolBits[c]!;
        const index = rowCount >>> 3;
        if (index >= bits.length) boolBits[c] = growU8(bits, index + 1);
        break;
      }
    }
  }

  function pushField(
    src: Uint8Array,
    start: number,
    end: number,
    quoted: boolean,
    hasEscapedQuotes: boolean
  ): void {
    const srcCol = colIdx++;
    if (srcCol > maxNeededSrc) return;
    const c = srcToOut !== null ? srcToOut[srcCol]! : srcCol;
    if (c < 0) return;

    const len = end - start;
    const m = modes[c]!;

    // Hot path 1: string column stays packed UTF-8 (column-typed like Arrow/Polars)
    if (m === MODE_STR) {
      appendToStrCol(c, src, start, end, hasEscapedQuotes);
      return;
    }

    // Hot path 2: Float64Array numeric column — demotes to packed StringColumn if non-numeric appears
    if (m === MODE_F64) {
      if (!quoted && len > 0 && CAST_LEAD[src[start]!] === 1) {
        const num = parseNumberFromBytes(src, start, end);
        if (num !== undefined) {
          let f64 = f64Cols[c]!;
          if (rowCount >= f64.length) {
            f64 = growF64(f64, rowCount + 1);
            f64Cols[c] = f64;
          }
          f64[rowCount] = num;
          return;
        }
      }
      demoteF64ToStr(c);
      appendToStrCol(c, src, start, end, hasEscapedQuotes);
      return;
    }

    // First row (MODE_UNSET) when cast: true
    if (m === MODE_UNSET) {
      if (!quoted && len > 0) {
        const lead = CAST_LEAD[src[start]!]!;
        if (lead === 1) {
          const num = parseNumberFromBytes(src, start, end);
          if (num !== undefined) {
            modes[c] = MODE_F64;
            const f64 = new Float64Array(Math.max(typedRowCapacity, rowCount + 1));
            f64[rowCount] = num;
            f64Cols[c] = f64;
            return;
          }
        } else if (lead === 2) {
          const b = parseBooleanFromBytes(src, start, end);
          if (b !== undefined) {
            modes[c] = MODE_BOOL;
            const bits = new Uint8Array(Math.max(128, (Math.max(typedRowCapacity, rowCount + 1) + 7) >>> 3));
            if (b) bits[rowCount >>> 3]! |= 1 << (rowCount & 7);
            boolBits[c] = bits;
            return;
          }
        }
      }
      modes[c] = MODE_STR;
      strData[c] = new Uint8Array(Math.max(initBytesCap, len));
      strOffs[c] = new Uint32Array(Math.max(stringRowCapacity + 1, rowCount + 2));
      appendToStrCol(c, src, start, end, hasEscapedQuotes);
      return;
    }

    // MODE_BOOL (bit-packed boolean column) — demotes to packed StringColumn if non-boolean appears
    if (!quoted && len > 0 && CAST_LEAD[src[start]!] === 2) {
      const b = parseBooleanFromBytes(src, start, end);
      if (b !== undefined) {
        const byteIdx = rowCount >>> 3;
        let bits = boolBits[c]!;
        if (byteIdx >= bits.length) {
          bits = growU8(bits, byteIdx + 1);
          boolBits[c] = bits;
        }
        if (b) bits[byteIdx]! |= 1 << (rowCount & 7);
        return;
      }
    }
    demoteBoolToStr(c);
    appendToStrCol(c, src, start, end, hasEscapedQuotes);
  }

  function finishRow(): void {
    if (srcToOut !== null) {
      for (let oc = 0; oc < outCols; oc++) {
        const si = sourceIndices![oc]!;
        if (si < 0) pushEmptyCell(oc);
        else if (si >= colIdx) pushMissingCell(oc);
      }
    } else {
      while (colIdx < outCols) {
        pushMissingCell(colIdx++);
      }
    }
    rowCount++;
    colIdx = 0;
  }

  let inQuotes = false;
  let fieldQuoted = false;
  let fieldHasEscaped = false;
  let quoteClosed = false;
  let atFieldStart = true;
  let pendingCR = false;
  let rowHasAnyData = false;

  if (scanner !== null) {
    const memU8 = scanner.memoryU8;
    const memI32 = scanner.memoryI32;
    const memU32 = scanner.memoryU32;
    const memF64 = scanner.memoryF64;
    const headerI32 = scanner.headerI32;
    const tape = scanner.tapeU32;
    const packChunk = packer?.packChunk;
    const packAllF64 = packer?.packAllF64;

    const batchRows = outCols <= 32 ? 2048 : outCols <= 96 ? 1024 : 512;
    let activeBatchRows = batchRows;
    let packConfigured = false;
    let packModeSig = -1;
    let packAllF64Mode = false;

    // Returns 0 = not ready, 1 = configured general, 2 = configured all-F64 identity mode
    const configurePackArena = (): number => {
      let strCols = 0;
      let f64Count = 0;
      let sig = 0;
      for (let c = 0; c < outCols; c++) {
        const m = modes[c]!;
        if (m === MODE_UNSET) return 0;
        if (m === MODE_STR) strCols++;
        else if (m === MODE_F64) f64Count++;
        sig = (sig * 31 + m) | 0;
      }
      if (packConfigured && sig === packModeSig) return packAllF64Mode ? 2 : 1;
      const curBatchRows = strCols === 0 && outCols <= 32 ? 4096 : batchRows;
      activeBatchRows = curBatchRows;

      const mapBase = WASM_COL_MAP_OFFSET >>> 2;
      if (srcToOut === null) {
        for (let i = 0; i < colCount; i++) memI32[mapBase + i] = i;
      } else {
        for (let i = 0; i < colCount; i++) memI32[mapBase + i] = srcToOut[i]!;
      }

      const modeBase = WASM_COL_MODE_OFFSET >>> 2;
      const dataPtrBase = WASM_COL_DATA_PTR_OFFSET >>> 2;
      const offsPtrBase = WASM_COL_OFFS_PTR_OFFSET >>> 2;
      const strEndBase = WASM_COL_STR_END_OFFSET >>> 2;

      let arenaPtr = WASM_SCRATCH_OFFSET;
      for (let c = 0; c < outCols; c++) {
        const m = modes[c]!;
        memI32[modeBase + c] = m;
        if (m === MODE_F64) {
          memI32[dataPtrBase + c] = arenaPtr;
          arenaPtr += curBatchRows * 8;
        } else if (m === MODE_BOOL) {
          memI32[dataPtrBase + c] = arenaPtr;
          arenaPtr = (arenaPtr + ((curBatchRows + 16) >>> 3) + 15) & ~7;
        } else {
          memI32[offsPtrBase + c] = arenaPtr;
          arenaPtr = (arenaPtr + (curBatchRows + 2) * 4 + 7) & ~7;
        }
      }

      const memBytes = memU8.byteLength;
      if (arenaPtr >= memBytes) return 0;
      if (strCols > 0) {
        const perStrCap = Math.floor((memBytes - arenaPtr) / strCols) & ~7;
        if (perStrCap < 256) return 0;
        for (let c = 0; c < outCols; c++) {
          if (modes[c] === MODE_STR) {
            memI32[dataPtrBase + c] = arenaPtr;
            memI32[strEndBase + c] = arenaPtr + perStrCap - WASM_PACK_STRING_PADDING;
            arenaPtr += perStrCap;
          }
        }
      }

      packModeSig = sig;
      packConfigured = true;
      packAllF64Mode = srcToOut === null && colCount > 1 && f64Count === outCols;
      return packAllF64Mode ? 2 : 1;
    };

    const strBaseOff = WASM_COL_STR_BASE_OFFSET >>> 2;
    const dataPtrOff = WASM_COL_DATA_PTR_OFFSET >>> 2;
    const offsPtrOff = WASM_COL_OFFS_PTR_OFFSET >>> 2;

    let offset = 0;
    let disableDirectF64 = false;
    let sizedStrings = false;

    // Only a quote on the last byte of a window needs a positional lookahead.
    function nextByteIsQuote(position: number): boolean {
      if (position >= inputLen) return false;
      if (input instanceof Uint8Array) return input[position] === QUOTE_BYTE;
      const peek = new Uint8Array(1);
      return input.readInto(peek, 0, 1, position) === 1 && peek[0] === QUOTE_BYTE;
    }

    while (offset < inputLen) {
      let chunkLen = Math.min(WASM_CHUNK_SIZE, inputLen - offset);
      if (!(input instanceof Uint8Array)) {
        const read = input.readInto(memU8, WASM_INPUT_OFFSET, chunkLen, offset);
        if (read < chunkLen) {
          inputLen = offset + read;
          chunkLen = read;
          if (read === 0) break;
        }
      } else if (HAS_NODE_BUFFER && Buffer.isBuffer(input)) {
        (input as Buffer).copy(memU8, WASM_INPUT_OFFSET, offset, offset + chunkLen);
      } else {
        memU8.set(input.subarray(offset, offset + chunkLen), WASM_INPUT_OFFSET);
      }

      if (
        !disableDirectF64 &&
        canUsePacker &&
        delimCode !== 0 &&
        !inQuotes &&
        atFieldStart &&
        carryLen === 0 &&
        colIdx === 0 &&
        rowCount > 0 &&
        !pendingCR &&
        packAllF64 !== undefined &&
        configurePackArena() === 2
      ) {
        let pStart = 0;
        while (pStart < chunkLen) {
          const rowsDone = packAllF64(pStart, chunkLen, delimCode, colCount, activeBatchRows);
          if (rowsDone === 0) break;
          for (let c = 0; c < outCols; c++) {
            let f64 = f64Cols[c]!;
            if (rowCount + rowsDone > f64.length) {
              f64 = growF64(f64, rowCount + rowsDone);
              f64Cols[c] = f64;
            }
            const ptr = memI32[dataPtrOff + c]! >>> 3;
            f64.set(memF64.subarray(ptr, ptr + rowsDone), rowCount);
          }
          rowCount += rowsDone;
          pStart = headerI32[3]!;
        }
        if (pStart >= chunkLen) {
          offset += chunkLen;
          continue;
        }
        if (pStart > 0 && offset + chunkLen < inputLen) {
          offset += pStart;
          continue;
        }
        if (pStart > 0) {
          memU8.copyWithin(WASM_INPUT_OFFSET, WASM_INPUT_OFFSET + pStart, WASM_INPUT_OFFSET + chunkLen);
          offset += pStart;
          chunkLen -= pStart;
        } else {
          disableDirectF64 = true;
        }
      }

      const count = scanner.scan(chunkLen, delimCode);

      let fStart = 0;
      let startIdx = 0;
      let qSpanStart = -1;
      let qSpanEnd = -1;

      if (pendingCR) {
        pendingCR = false;
        if (chunkLen > 0 && memU8[WASM_INPUT_OFFSET] === 10) {
          fStart = 1;
          if (count > 0 && (tape[0]! >>> 2) === 0 && (tape[0]! & 3) === 1) {
            startIdx = 1;
          }
        }
      }

      for (let e = startIdx; e < count; e++) {
        if (
          canUsePacker &&
          !inQuotes &&
          atFieldStart &&
          carryLen === 0 &&
          colIdx === 0 &&
          rowCount > 0 &&
          e + colCount <= count &&
          configurePackArena() !== 0
        ) {
          let wasmDoneAll = false;
          while (e + colCount <= count) {
            for (let c = 0; c < outCols; c++) {
              if (modes[c] === MODE_STR) memI32[strBaseOff + c] = strPos[c]!;
            }
            const bitOff = rowCount & 7;
            const rowsDone = packChunk!(
              e,
              fStart,
              count,
              chunkLen,
              colCount,
              outCols,
              activeBatchRows,
              bitOff
            );
            if (rowsDone === 0) break;

            if (owned && rowsDone >= 64 && takeGroup(offset + headerI32[3]!, rowsDone)) {
              e = headerI32[2]!;
              fStart = headerI32[3]!;
              if (e >= count) {
                wasmDoneAll = true;
                break;
              }
              continue;
            }
            if (!sizedStrings && rowsDone >= 64) {
              sizedStrings = true;
              const consumed = offset + headerI32[3]!;
              const remainingRatio = (Math.max(0, groupBytes - consumed) / consumed) * 1.06;
              for (let c = 0; c < outCols; c++) {
                if (modes[c] !== MODE_STR || sourceIndices?.[c] === -1) continue;
                const offsPtr = memI32[offsPtrOff + c]! >>> 2;
                const used = memU32[offsPtr + rowsDone]!;
                // Bound speculation if early rows have a very different shape.
                const capacity = Math.min(16 * 1024 * 1024, used + Math.ceil(used * remainingRatio));
                const data = strData[c]!;
                if (capacity <= data.length) continue;
                const next = new Uint8Array(capacity);
                next.set(data.subarray(0, strPos[c]!));
                strData[c] = next;
              }
            }

            for (let c = 0; c < outCols; c++) {
              const m = modes[c]!;
              if (m === MODE_F64) {
                let f64 = f64Cols[c]!;
                if (rowCount + rowsDone > f64.length) {
                  f64 = growF64(f64, rowCount + rowsDone);
                  f64Cols[c] = f64;
                }
                const ptr = memI32[dataPtrOff + c]! >>> 3;
                f64.set(memF64.subarray(ptr, ptr + rowsDone), rowCount);
              } else if (m === MODE_BOOL) {
                const totalBits = bitOff + rowsDone;
                const neededBytes = (rowCount + rowsDone + 7) >>> 3;
                let bits = boolBits[c]!;
                if (neededBytes > bits.length) {
                  bits = growU8(bits, neededBytes);
                  boolBits[c] = bits;
                }
                const ptr = memI32[dataPtrOff + c]!;
                const srcBytes = (totalBits + 7) >>> 3;
                const remBits = totalBits & 7;
                if (remBits !== 0) {
                  memU8[ptr + srcBytes - 1]! &= (1 << remBits) - 1;
                }
                if (bitOff === 0) {
                  bits.set(memU8.subarray(ptr, ptr + srcBytes), rowCount >>> 3);
                } else {
                  const dstByte = rowCount >>> 3;
                  bits[dstByte]! |= memU8[ptr]!;
                  if (srcBytes > 1) {
                    bits.set(memU8.subarray(ptr + 1, ptr + srcBytes), dstByte + 1);
                  }
                }
              } else if (sourceIndices !== null && sourceIndices[c] === -1) {
                let offs = strOffs[c]!;
                if (rowCount + rowsDone + 1 > offs.length) {
                  offs = growU32(offs, rowCount + rowsDone + 1);
                  strOffs[c] = offs;
                }
                offs.fill(strPos[c]!, rowCount + 1, rowCount + 1 + rowsDone);
              } else {
                const offsPtr = memI32[offsPtrOff + c]! >>> 2;
                const dataPtr = memI32[dataPtrOff + c]!;
                const basePos = strPos[c]!;
                const newPos = memU32[offsPtr + rowsDone]!;
                const addedBytes = newPos - basePos;
                let data = strData[c]!;
                if (newPos > data.length) {
                  data = growU8(data, newPos);
                  strData[c] = data;
                }
                if (addedBytes > 0) {
                  data.set(memU8.subarray(dataPtr, dataPtr + addedBytes), basePos);
                }
                let offs = strOffs[c]!;
                if (rowCount + rowsDone + 1 > offs.length) {
                  offs = growU32(offs, rowCount + rowsDone + 1);
                  strOffs[c] = offs;
                }
                offs.set(memU32.subarray(offsPtr + 1, offsPtr + 1 + rowsDone), rowCount + 1);
                strPos[c] = newPos;
              }
            }

            rowCount += rowsDone;
            e = headerI32[2]!;
            fStart = headerI32[3]!;
            if (owned && offset + fStart - groupStart >= WASM_CHUNK_SIZE) {
              takeGroup(offset + fStart);
            }
            if (e >= count) {
              wasmDoneAll = true;
              break;
            }
          }
          if (wasmDoneAll) break;
        }

        const ev = tape[e]!;
        const pos = ev >>> 2;
        const kind = ev & 3; // 0 = delim, 1 = LF, 2 = CR, 3 = quote

        if (inQuotes) {
          if (kind === 3) {
            if (pos + 1 < chunkLen) {
              if (memU8[WASM_INPUT_OFFSET + pos + 1] === QUOTE_BYTE) {
                fieldHasEscaped = true;
                if (e + 1 < count && (tape[e + 1]! >>> 2) === pos + 1 && (tape[e + 1]! & 3) === 3) {
                  e++;
                }
                continue;
              }
              inQuotes = false;
              quoteClosed = true;
              if (carryLen === 0) {
                qSpanStart = fStart;
                qSpanEnd = pos;
              } else {
                appendCarry(memU8, WASM_INPUT_OFFSET + fStart, WASM_INPUT_OFFSET + pos);
              }
              fStart = pos + 1;
            } else {
              if (nextByteIsQuote(offset + pos + 1)) {
                appendCarry(memU8, WASM_INPUT_OFFSET + fStart, WASM_INPUT_OFFSET + pos + 1);
                fieldHasEscaped = true;
                fStart = chunkLen;
                offset++;
              } else {
                inQuotes = false;
                quoteClosed = true;
                appendCarry(memU8, WASM_INPUT_OFFSET + fStart, WASM_INPUT_OFFSET + pos);
                fStart = pos + 1;
              }
            }
          }
          continue;
        }

        if (kind === 3) {
          if (atFieldStart && pos === fStart && carryLen === 0) {
            inQuotes = true;
            fieldQuoted = true;
            atFieldStart = false;
            rowHasAnyData = true;
            fStart = pos + 1;
          }
          continue;
        }

        if (kind === 0) {
          // Delimiter — inline fast path for same-chunk unquoted & quoted cells with no projection
          rowHasAnyData = true;
          if (carryLen === 0 && srcToOut === null && colIdx < outCols) {
            const c = colIdx++;
            const m = modes[c]!;
            const isQ = quoteClosed;
            const s = WASM_INPUT_OFFSET + (isQ ? qSpanStart : fStart);
            const ePos = WASM_INPUT_OFFSET + (isQ ? qSpanEnd : pos);
            const len = ePos - s;
            if (m === MODE_STR && !fieldHasEscaped) {
              let data = strData[c]!;
              let p = strPos[c]!;
              if (p + len > data.length) {
                data = growU8(data, p + len);
                strData[c] = data;
              }
              if (len <= 24) {
                for (let k = 0; k < len; k++) data[p++] = memU8[s + k]!;
              } else {
                data.set(memU8.subarray(s, ePos), p);
                p += len;
              }
              strPos[c] = p;
              let offs = strOffs[c]!;
              if (rowCount + 1 >= offs.length) {
                offs = growU32(offs, rowCount + 2);
                strOffs[c] = offs;
              }
              offs[rowCount + 1] = p;
              fStart = pos + 1;
              fieldQuoted = false;
              quoteClosed = false;
              qSpanStart = -1;
              atFieldStart = true;
              continue;
            }
            if (m === MODE_F64 && !isQ && len > 0 && CAST_LEAD[memU8[s]!] === 1) {
              const num = parseNumberFromBytes(memU8, s, ePos);
              if (num !== undefined) {
                let f64 = f64Cols[c]!;
                if (rowCount >= f64.length) {
                  f64 = growF64(f64, rowCount + 1);
                  f64Cols[c] = f64;
                }
                f64[rowCount] = num;
                fStart = pos + 1;
                atFieldStart = true;
                continue;
              }
            }
            colIdx--;
          }
          if (carryLen > 0) {
            if (!quoteClosed && pos > fStart) {
              appendCarry(memU8, WASM_INPUT_OFFSET + fStart, WASM_INPUT_OFFSET + pos);
            }
            pushField(carry, 0, carryLen, fieldQuoted, fieldHasEscaped);
            carryLen = 0;
          } else if (quoteClosed) {
            pushField(
              memU8,
              WASM_INPUT_OFFSET + qSpanStart,
              WASM_INPUT_OFFSET + qSpanEnd,
              fieldQuoted,
              fieldHasEscaped
            );
          } else {
            pushField(memU8, WASM_INPUT_OFFSET + fStart, WASM_INPUT_OFFSET + pos, false, false);
          }
          fStart = pos + 1;
          fieldQuoted = false;
          fieldHasEscaped = false;
          quoteClosed = false;
          qSpanStart = -1;
          atFieldStart = true;
          continue;
        }

        // Newline (kind === 1 LF or kind === 2 CR)
        const hasFieldBytes = carryLen > 0 || pos > fStart || quoteClosed;
        if (rowHasAnyData || hasFieldBytes) {
          if (carryLen > 0) {
            if (!quoteClosed && pos > fStart) {
              appendCarry(memU8, WASM_INPUT_OFFSET + fStart, WASM_INPUT_OFFSET + pos);
            }
            pushField(carry, 0, carryLen, fieldQuoted, fieldHasEscaped);
            carryLen = 0;
          } else if (quoteClosed) {
            pushField(
              memU8,
              WASM_INPUT_OFFSET + qSpanStart,
              WASM_INPUT_OFFSET + qSpanEnd,
              fieldQuoted,
              fieldHasEscaped
            );
          } else {
            pushField(memU8, WASM_INPUT_OFFSET + fStart, WASM_INPUT_OFFSET + pos, false, false);
          }
          finishRow();
        }
        fieldQuoted = false;
        fieldHasEscaped = false;
        quoteClosed = false;
        qSpanStart = -1;
        atFieldStart = true;
        rowHasAnyData = false;

        if (kind === 2) {
          if (pos + 1 < chunkLen) {
            if (memU8[WASM_INPUT_OFFSET + pos + 1] === 10) {
              fStart = pos + 2;
              if (e + 1 < count && (tape[e + 1]! >>> 2) === pos + 1 && (tape[e + 1]! & 3) === 1) {
                e++;
              }
            } else {
              fStart = pos + 1;
            }
          } else {
            pendingCR = true;
            fStart = chunkLen;
          }
        } else {
          fStart = pos + 1;
        }
      }

      // Carry over any trailing partial field bytes (or closed same-chunk quoted span) to next chunk
      if (quoteClosed && qSpanStart >= 0 && carryLen === 0) {
        appendCarry(memU8, WASM_INPUT_OFFSET + qSpanStart, WASM_INPUT_OFFSET + qSpanEnd);
      } else if (fStart < chunkLen && !quoteClosed) {
        appendCarry(memU8, WASM_INPUT_OFFSET + fStart, WASM_INPUT_OFFSET + chunkLen);
        if (carryLen > 0) {
          atFieldStart = false;
          rowHasAnyData = true;
        }
      }

      offset += chunkLen;
    }

    // Flush final row if file didn't end with a newline
    if (rowHasAnyData || carryLen > 0 || quoteClosed) {
      pushField(carry, 0, carryLen, fieldQuoted, fieldHasEscaped);
      carryLen = 0;
      finishRow();
    }
  } else {
    // Pure JS fallback if WASM SIMD128 is unavailable
    if (!(input instanceof Uint8Array)) {
      const bytes = new Uint8Array(inputLen);
      inputLen = input.readInto(bytes, 0, inputLen, 0);
      input = bytes;
    }
    let fStart = 0;
    for (let i = 0; i < inputLen; i++) {
      const b = input[i]!;
      if (inQuotes) {
        if (b === QUOTE_BYTE) {
          if (i + 1 < inputLen && input[i + 1] === QUOTE_BYTE) {
            fieldHasEscaped = true;
            i++;
          } else {
            inQuotes = false;
            quoteClosed = true;
            appendCarry(input, fStart, i);
            fStart = i + 1;
          }
        }
        continue;
      }
      if (b === QUOTE_BYTE && atFieldStart && i === fStart && carryLen === 0) {
        inQuotes = true;
        fieldQuoted = true;
        atFieldStart = false;
        rowHasAnyData = true;
        fStart = i + 1;
      } else if (b === delimCode) {
        rowHasAnyData = true;
        if (carryLen > 0) {
          pushField(carry, 0, carryLen, fieldQuoted, fieldHasEscaped);
          carryLen = 0;
        } else if (quoteClosed) {
          pushField(carry, 0, 0, fieldQuoted, fieldHasEscaped);
        } else {
          pushField(input, fStart, i, false, false);
        }
        fStart = i + 1;
        fieldQuoted = false;
        fieldHasEscaped = false;
        quoteClosed = false;
        atFieldStart = true;
      } else if (b === 10 || b === 13) {
        const hasFieldBytes = carryLen > 0 || i > fStart || quoteClosed;
        if (rowHasAnyData || hasFieldBytes) {
          if (carryLen > 0) {
            pushField(carry, 0, carryLen, fieldQuoted, fieldHasEscaped);
            carryLen = 0;
          } else if (quoteClosed) {
            pushField(carry, 0, 0, fieldQuoted, fieldHasEscaped);
          } else {
            pushField(input, fStart, i, false, false);
          }
          finishRow();
        }
        if (b === 13 && i + 1 < inputLen && input[i + 1] === 10) i++;
        fStart = i + 1;
        fieldQuoted = false;
        fieldHasEscaped = false;
        quoteClosed = false;
        atFieldStart = true;
        rowHasAnyData = false;
      } else {
        atFieldStart = false;
        rowHasAnyData = true;
      }
    }
    if (rowHasAnyData || fStart < inputLen || carryLen > 0 || quoteClosed) {
      if (carryLen > 0) {
        pushField(carry, 0, carryLen, fieldQuoted, fieldHasEscaped);
      } else if (quoteClosed) {
        pushField(carry, 0, 0, fieldQuoted, fieldHasEscaped);
      } else {
        pushField(input, fStart, inputLen, false, false);
      }
      finishRow();
    }
  }

  if (owned) {
    const tail = takeGroup(inputLen);
    // The transferred view's backing buffer is public. Erase the remaining
    // input bytes, which can contain delimiters, quotes, and discarded fields.
    if (blockOutput >= 0) owned[blockIndex]!.fill(0, packedEnd);
    if (tail || (ownedGroups!.slabs.length && rowCount === 0)) return { rowCount: 0, columns: [] };
  }
  const columns: PackedColumnResult[] = new Array(outCols);
  for (let c = 0; c < outCols; c++) {
    const m = modes[c]!;
    if (m === MODE_F64) {
      const f64 = f64Cols[c]!;
      columns[c] = {
        kind: "f64",
        f64: f64.length === rowCount ? f64 : f64.subarray(0, rowCount),
      };
    } else if (m === MODE_STR) {
      const data = strData[c]!;
      const offs = strOffs[c]!;
      const pos = strPos[c]!;
      columns[c] = {
        kind: "str",
        data: data.length === pos ? data : data.subarray(0, pos),
        offsets: offs.length === rowCount + 1 ? offs : offs.subarray(0, rowCount + 1),
      };
    } else if (m === MODE_BOOL) {
      const bits = boolBits[c]!;
      const neededBytes = (rowCount + 7) >>> 3;
      columns[c] = {
        kind: "bool",
        bits: bits.length === neededBytes ? bits : bits.subarray(0, neededBytes),
      };
    } else {
      columns[c] = {
        kind: "str",
        data: new Uint8Array(0),
        offsets: new Uint32Array(rowCount + 1),
      };
    }
    if (missingRows?.[c]) columns[c]!.missingRows = missingRows[c];
  }

  return { rowCount, columns };
}
