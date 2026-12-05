/**
 * Generates the WebAssembly SIMD128 structural scanner, columnar packer, and
 * encoder without an external compiler. The packer imports the scanner's memory.
 *
 * Linear memory layout (24 pages initial = 1.5 MiB, max 48 pages = 3.0 MiB):
 * - Byte 0 (i32): hasNonAscii (0 or non-zero bitmask if any byte >= 0x80)
 * - Byte 4 (i32): hasQuotes   (0 or non-zero bitmask if any '"' appeared)
 * - Byte 8 (i32): packOutK    (next tape index after packChunk)
 * - Byte 12 (i32): packOutP0  (next input byte offset after packChunk)
 * - Byte 16 (i32): packOutRows (number of rows packed by packChunk)
 * - Byte 64..262207: input chunk buffer (256 KiB)
 * - Byte 262208..1310847: structural tape Uint32Array (up to 262,144 events + 64B tail padding)
 * - Byte 1310848..1314943: one non-ASCII flag per 64-byte input block
 * - Byte 1314944..1315199: structural kind lookup indexed by byte
 * - Byte 1315200..1315383: POW10 f64[23] lookup (1..1e22)
 * - Byte 1315392..1322559: per-column packChunk metadata (up to 256 columns)
 * - Byte 1322560..3145727: dynamic columnar scratch arena (enabled after grow to 48 pages)
 *
 * Exported functions:
 *   scan(len: i32, delim: i32) -> eventCount: i32
 *   castTags(eventCount: i32) writes signed cast tags immediately after the tape
 *   packChunk(k, p0, eventCount, chunkLen, inputColCount, outColCount, maxRows, boolBitOffset) -> rowsDone: i32
 */
import fs from "node:fs";
import path from "node:path";

function uleb(n: number): number[] {
  const out: number[] = [];
  do {
    let b = n & 0x7f;
    n >>>= 7;
    if (n !== 0) b |= 0x80;
    out.push(b);
  } while (n !== 0);
  return out;
}

function sleb(n: number): number[] {
  const out: number[] = [];
  let more = true;
  while (more) {
    let b = n & 0x7f;
    n >>= 7;
    if ((n === 0 && (b & 0x40) === 0) || (n === -1 && (b & 0x40) !== 0)) {
      more = false;
    } else {
      b |= 0x80;
    }
    out.push(b);
  }
  return out;
}

function sleb64(n: bigint): number[] {
  const out: number[] = [];
  let more = true;
  while (more) {
    let b = Number(n & 0x7fn);
    n >>= 7n;
    if ((n === 0n && (b & 0x40) === 0) || (n === -1n && (b & 0x40) !== 0)) {
      more = false;
    } else {
      b |= 0x80;
    }
    out.push(b);
  }
  return out;
}

function section(id: number, body: number[]): number[] {
  return [id, ...uleb(body.length), ...body];
}

function strBytes(s: string): number[] {
  const bytes = Array.from(new TextEncoder().encode(s));
  return [...uleb(bytes.length), ...bytes];
}

// WASM opcodes
const OP_BLOCK = 0x02;
const OP_LOOP = 0x03;
const OP_IF = 0x04;
const OP_ELSE = 0x05;
const OP_END = 0x0b;
const OP_BR = 0x0c;
const OP_BR_IF = 0x0d;
const OP_CALL = 0x10;
const OP_LOCAL_GET = 0x20;
const OP_LOCAL_SET = 0x21;
const OP_LOCAL_TEE = 0x22;
const OP_I32_LOAD = 0x28;
const OP_I64_LOAD = 0x29;
const OP_F64_LOAD = 0x2b;
const OP_I32_LOAD8_U = 0x2d;
const OP_I32_STORE = 0x36;
const OP_I64_STORE = 0x37;
const OP_F64_STORE = 0x39;
const OP_I32_STORE8 = 0x3a;
const OP_I32_CONST = 0x41;
const OP_I64_CONST = 0x42;
const OP_F64_CONST = 0x44;
const OP_I32_EQZ = 0x45;
const OP_I32_EQ = 0x46;
const OP_I32_NE = 0x47;
const OP_I32_LT_S = 0x48;
const OP_I32_LT_U = 0x49;
const OP_I32_GT_S = 0x4a;
const OP_I32_GT_U = 0x4b;
const OP_I32_LE_S = 0x4c;
const OP_I32_LE_U = 0x4d;
const OP_I32_GE_S = 0x4e;
const OP_I32_GE_U = 0x4f;
const OP_I64_EQ = 0x51;
const OP_I64_NE = 0x52;
const OP_I64_GT_U = 0x56;
const OP_I64_LE_U = 0x58;
const OP_F64_NE = 0x62;
const OP_I32_CTZ = 0x68;
const OP_I32_ADD = 0x6a;
const OP_I32_SUB = 0x6b;
const OP_I32_MUL = 0x6c;
const OP_I32_DIV_U = 0x6e;
const OP_I32_REM_U = 0x70;
const OP_I32_AND = 0x71;
const OP_I32_OR = 0x72;
const OP_I32_XOR = 0x73;
const OP_I32_SHR_S = 0x75;
const OP_I32_SHL = 0x74;
const OP_I32_SHR_U = 0x76;
const OP_I64_CTZ = 0x7a;
const OP_I64_POPCNT = 0x7b;
const OP_I64_ADD = 0x7c;
const OP_I64_SUB = 0x7d;
const OP_I64_MUL = 0x7e;
const OP_I64_AND = 0x83;
const OP_I64_OR = 0x84;
const OP_I64_XOR = 0x85;
const OP_I64_SHL = 0x86;
const OP_I64_SHR_U = 0x88;
const OP_F64_NEG = 0x9a;
const OP_F64_MUL = 0xa2;
const OP_F64_DIV = 0xa3;
const OP_I32_WRAP_I64 = 0xa7;
const OP_I64_EXTEND_I32_U = 0xad;
const OP_F64_CONVERT_I32_U = 0xb8;
const OP_F64_CONVERT_I64_S = 0xb9;

const SIMD = 0xfd;
const V128_LOAD = 0x00;
const V128_STORE = 0x0b;
const I8X16_SPLAT = 0x0f;
const I8X16_EQ = 0x23;
const V128_OR = 0x50;
const I8X16_BITMASK = 0x64;

const TYPE_I32 = 0x7f;
const TYPE_I64 = 0x7e;
const TYPE_F64 = 0x7c;
const TYPE_V128 = 0x7b;
const VOID = 0x40;

export const INPUT_OFFSET = 64;
export const TAPE_OFFSET = 262208;
export const CHUNK_SIZE = 262144;
export const NON_ASCII_MAP_OFFSET = TAPE_OFFSET + CHUNK_SIZE * 4 + 64;
const KIND_OFFSET = NON_ASCII_MAP_OFFSET + (CHUNK_SIZE >>> 6);
export const POW10_OFFSET = KIND_OFFSET + 256; // 1315200 (8B aligned)
export const PACK_MAX_COLS = 256;
const PACK_STRING_PADDING = 32;
export const COL_MAP_OFFSET = POW10_OFFSET + 192; // 1315392 (8B aligned, 23*8=184B POW10)
export const COL_MODE_OFFSET = COL_MAP_OFFSET + PACK_MAX_COLS * 4;
export const COL_DATA_PTR_OFFSET = COL_MODE_OFFSET + PACK_MAX_COLS * 4;
export const COL_OFFS_PTR_OFFSET = COL_DATA_PTR_OFFSET + PACK_MAX_COLS * 4;
export const COL_STR_END_OFFSET = COL_OFFS_PTR_OFFSET + PACK_MAX_COLS * 4;
export const COL_STR_POS_OFFSET = COL_STR_END_OFFSET + PACK_MAX_COLS * 4;
export const COL_STR_BASE_OFFSET = COL_STR_POS_OFFSET + PACK_MAX_COLS * 4;
export const SCRATCH_OFFSET = COL_STR_BASE_OFFSET + PACK_MAX_COLS * 4;
export const INITIAL_PAGES = 24;
export const MAX_PAGES = 48;

function buildScanFuncBody(): number[] {
  const code: number[] = [];
  const push = (...xs: number[]) => code.push(...xs);
  const i32Const = (n: number) => push(OP_I32_CONST, ...sleb(n));
  const i64Const = (n: number) => push(OP_I64_CONST, ...sleb(n));
  const localGet = (idx: number) => push(OP_LOCAL_GET, ...uleb(idx));
  const localSet = (idx: number) => push(OP_LOCAL_SET, ...uleb(idx));
  const localTee = (idx: number) => push(OP_LOCAL_TEE, ...uleb(idx));

  for (const [byte, kind] of [[10, 1], [13, 2]] as const) {
    i32Const(byte);
    i32Const(kind);
    push(OP_I32_STORE8, 0x00, ...uleb(KIND_OFFSET));
  }
  localGet(1);
  i32Const(0);
  push(OP_I32_STORE8, 0x00, ...uleb(KIND_OFFSET));
  i32Const(34);
  i32Const(3);
  push(OP_I32_STORE8, 0x00, ...uleb(KIND_OFFSET));
  const emitKind = () => {
    localGet(11);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(KIND_OFFSET));
  };

  i32Const(34);
  push(SIMD, I8X16_SPLAT);
  localSet(13); // vQuote

  localGet(1);
  push(SIMD, I8X16_SPLAT);
  localSet(14); // vDelim

  i32Const(10);
  push(SIMD, I8X16_SPLAT);
  localSet(15); // vLf

  i32Const(13);
  push(SIMD, I8X16_SPLAT);
  localSet(16); // vCr

  i32Const(0);
  push(SIMD, I8X16_SPLAT);
  localTee(17); // vAccOr = 0
  localSet(18); // vQuoteAcc = 0

  i32Const(TAPE_OFFSET);
  localSet(3); // outPtr

  localGet(0);
  i32Const(-64);
  push(OP_I32_AND);
  localSet(4);

  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(2);
  localGet(4);
  push(OP_I32_GE_U, OP_BR_IF, 1);

  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET));
  localSet(19);
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 16));
  localSet(20);
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 32));
  localSet(21);
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 48));
  localSet(22);

  localGet(19);
  localGet(20);
  push(SIMD, V128_OR);
  localGet(21);
  localGet(22);
  push(SIMD, V128_OR);
  push(SIMD, V128_OR);
  localGet(17);
  push(SIMD, V128_OR);
  localSet(17);

  localGet(19);
  localGet(13);
  push(SIMD, I8X16_EQ);
  localSet(23);
  localGet(20);
  localGet(13);
  push(SIMD, I8X16_EQ);
  localSet(24);
  localGet(21);
  localGet(13);
  push(SIMD, I8X16_EQ);
  localSet(25);
  localGet(22);
  localGet(13);
  push(SIMD, I8X16_EQ);
  localSet(26);

  localGet(18);
  localGet(23);
  localGet(24);
  push(SIMD, V128_OR);
  localGet(25);
  localGet(26);
  push(SIMD, V128_OR);
  push(SIMD, V128_OR);
  push(SIMD, V128_OR);
  localSet(18);

  const emitLaneMask = (cIdx: number, qIdx: number) => {
    localGet(qIdx);
    localGet(cIdx);
    localGet(14);
    push(SIMD, I8X16_EQ);
    push(SIMD, V128_OR);
    localGet(cIdx);
    localGet(15);
    push(SIMD, I8X16_EQ);
    localGet(cIdx);
    localGet(16);
    push(SIMD, I8X16_EQ);
    push(SIMD, V128_OR);
    push(SIMD, V128_OR);
    push(SIMD, I8X16_BITMASK);
    push(OP_I64_EXTEND_I32_U);
  };

  emitLaneMask(19, 23);
  emitLaneMask(20, 24);
  i64Const(16);
  push(OP_I64_SHL, OP_I64_OR);

  emitLaneMask(21, 25);
  i64Const(32);
  push(OP_I64_SHL);
  emitLaneMask(22, 26);
  i64Const(48);
  push(OP_I64_SHL, OP_I64_OR, OP_I64_OR);

  const emitTapeAt = (ptrLocal: number, byteOffset: number) => {
    localGet(12);
    push(OP_I64_CTZ, OP_I32_WRAP_I64);
    localGet(2);
    push(OP_I32_ADD);
    localTee(7);

    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    localSet(11);

    localGet(ptrLocal);
    localGet(7);
    i32Const(2);
    push(OP_I32_SHL);
    emitKind();
    push(OP_I32_OR);
    push(OP_I32_STORE, 0x02, ...uleb(byteOffset));

    localGet(12);
    localGet(12);
    i64Const(1);
    push(OP_I64_SUB, OP_I64_AND);
    localSet(12);
  };

  localTee(12);
  i64Const(0);
  push(OP_I64_NE);
  push(OP_IF, VOID);

  localGet(12);
  push(OP_I64_POPCNT, OP_I32_WRAP_I64);
  localSet(5);

  for (let u = 0; u < 8; u++) {
    emitTapeAt(3, u * 4);
  }

  localGet(12);
  i64Const(0);
  push(OP_I64_NE);
  push(OP_IF, VOID);
  localGet(3);
  i32Const(32);
  push(OP_I32_ADD);
  localSet(6);
  push(OP_LOOP, VOID);
  emitTapeAt(6, 0);
  localGet(6);
  i32Const(4);
  push(OP_I32_ADD);
  localSet(6);
  localGet(12);
  i64Const(0);
  push(OP_I64_NE, OP_BR_IF, 0);
  push(OP_END);
  push(OP_END);

  localGet(3);
  localGet(5);
  i32Const(2);
  push(OP_I32_SHL, OP_I32_ADD);
  localSet(3);

  push(OP_END);

  localGet(2);
  i32Const(64);
  push(OP_I32_ADD);
  localSet(2);
  push(OP_BR, 0);
  push(OP_END);
  push(OP_END);

  localGet(0);
  i32Const(-16);
  push(OP_I32_AND);
  localSet(4);

  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(2);
  localGet(4);
  push(OP_I32_GE_U, OP_BR_IF, 1);

  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET));
  localTee(19);

  localGet(17);
  push(SIMD, V128_OR);
  localSet(17);

  localGet(19);
  push(SIMD, I8X16_BITMASK);
  localGet(10);
  push(OP_I32_OR);
  localSet(10);

  localGet(19);
  localGet(13);
  push(SIMD, I8X16_EQ);
  localTee(23);

  localGet(18);
  push(SIMD, V128_OR);
  localSet(18);

  localGet(23);
  localGet(19);
  localGet(14);
  push(SIMD, I8X16_EQ);
  push(SIMD, V128_OR);
  localGet(19);
  localGet(15);
  push(SIMD, I8X16_EQ);
  localGet(19);
  localGet(16);
  push(SIMD, I8X16_EQ);
  push(SIMD, V128_OR);
  push(SIMD, V128_OR);
  push(SIMD, I8X16_BITMASK);
  localTee(5);

  push(OP_IF, VOID);
  push(OP_LOOP, VOID);

  localGet(5);
  push(OP_I32_CTZ);
  localGet(2);
  push(OP_I32_ADD);
  localTee(7);

  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
  localSet(11);

  localGet(3);
  localGet(7);
  i32Const(2);
  push(OP_I32_SHL);
  emitKind();
  push(OP_I32_OR);
  push(OP_I32_STORE, 0x02, 0x00);

  localGet(3);
  i32Const(4);
  push(OP_I32_ADD);
  localSet(3);

  localGet(5);
  localGet(5);
  i32Const(1);
  push(OP_I32_SUB, OP_I32_AND);
  localTee(5);
  push(OP_BR_IF, 0);

  push(OP_END);
  push(OP_END);

  localGet(2);
  i32Const(16);
  push(OP_I32_ADD);
  localSet(2);
  push(OP_BR, 0);
  push(OP_END);
  push(OP_END);

  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(2);
  localGet(0);
  push(OP_I32_GE_U, OP_BR_IF, 1);

  localGet(2);
  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
  localTee(11);

  i32Const(128);
  push(OP_I32_AND);
  localGet(10);
  push(OP_I32_OR);
  localSet(10);

  localGet(11);
  i32Const(34);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(9);
  localGet(3);
  localGet(2);
  i32Const(2);
  push(OP_I32_SHL);
  i32Const(3);
  push(OP_I32_OR);
  push(OP_I32_STORE, 0x02, 0x00);
  localGet(3);
  i32Const(4);
  push(OP_I32_ADD);
  localSet(3);
  push(OP_ELSE);
  localGet(11);
  localGet(1);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  localGet(3);
  localGet(2);
  i32Const(2);
  push(OP_I32_SHL);
  push(OP_I32_STORE, 0x02, 0x00);
  localGet(3);
  i32Const(4);
  push(OP_I32_ADD);
  localSet(3);
  push(OP_ELSE);
  localGet(11);
  i32Const(10);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  localGet(3);
  localGet(2);
  i32Const(2);
  push(OP_I32_SHL);
  i32Const(1);
  push(OP_I32_OR);
  push(OP_I32_STORE, 0x02, 0x00);
  localGet(3);
  i32Const(4);
  push(OP_I32_ADD);
  localSet(3);
  push(OP_ELSE);
  localGet(11);
  i32Const(13);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  localGet(3);
  localGet(2);
  i32Const(2);
  push(OP_I32_SHL);
  i32Const(2);
  push(OP_I32_OR);
  push(OP_I32_STORE, 0x02, 0x00);
  localGet(3);
  i32Const(4);
  push(OP_I32_ADD);
  localSet(3);
  push(OP_END, OP_END, OP_END, OP_END);

  localGet(2);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(2);
  push(OP_BR, 0);
  push(OP_END);
  push(OP_END);

  localGet(0);
  i32Const(63);
  push(OP_I32_AND);
  push(OP_IF, VOID);
  localGet(0);
  i32Const(6);
  push(OP_I32_SHR_U);
  localGet(10);
  i32Const(0);
  push(OP_I32_NE);
  push(OP_I32_STORE8, 0x00, ...uleb(NON_ASCII_MAP_OFFSET));
  push(OP_END);

  localGet(17);
  push(SIMD, I8X16_BITMASK);
  localGet(10);
  push(OP_I32_OR);
  localSet(5);

  i32Const(0);
  localGet(5);
  push(OP_I32_STORE, 0x02, 0x00);

  localGet(5);
  push(OP_IF, VOID);
  i32Const(0);
  localSet(2);
  localGet(0);
  i32Const(-64);
  push(OP_I32_AND);
  localSet(4);
  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(2);
  localGet(4);
  push(OP_I32_GE_U, OP_BR_IF, 1);
  localGet(2);
  i32Const(6);
  push(OP_I32_SHR_U);
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET));
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 16));
  push(SIMD, V128_OR);
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 32));
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 48));
  push(SIMD, V128_OR);
  push(SIMD, V128_OR);
  push(SIMD, I8X16_BITMASK);
  i32Const(0);
  push(OP_I32_NE);
  push(OP_I32_STORE8, 0x00, ...uleb(NON_ASCII_MAP_OFFSET));
  localGet(2);
  i32Const(64);
  push(OP_I32_ADD);
  localSet(2);
  push(OP_BR, 0);
  push(OP_END);
  push(OP_END);
  push(OP_END);

  i32Const(4);
  localGet(18);
  push(SIMD, I8X16_BITMASK);
  localGet(9);
  push(OP_I32_OR);
  push(OP_I32_STORE, 0x02, 0x00);

  localGet(3);
  i32Const(TAPE_OFFSET);
  push(OP_I32_SUB);
  i32Const(2);
  push(OP_I32_SHR_U);

  push(OP_END);

  return [
    ...uleb(3),
    ...uleb(10),
    TYPE_I32,
    ...uleb(1),
    TYPE_I64,
    ...uleb(15),
    TYPE_V128,
    ...code,
  ];
}

// The ASCII callback reader uses one signed tag per structural event. A
// nonnegative tag is the value of a short unsigned integer, -1 means slice
// the text, and -2 delegates to the regular boolean/number parser. An opening
// quote always gets -1 so a quoted "42" stays a string.
function buildCastTagsBody(): number[] {
  const count = 0, output = 1, index = 2, start = 3, end = 4;
  const event = 5, ch = 6, pos = 7, integer = 8, tag = 9;
  const get = (local: number) => [OP_LOCAL_GET, local];
  const set = (local: number) => [OP_LOCAL_SET, local];
  const value = (n: number) => [OP_I32_CONST, ...sleb(n)];
  const byteAt = (local: number) => [...get(local), OP_I32_LOAD8_U, 0, ...uleb(INPUT_OFFSET)];
  const next = (local: number) => [...get(local), ...value(1), OP_I32_ADD, ...set(local)];
  const length = [...get(end), ...get(start), OP_I32_SUB];
  const readDigits = (accumulate: boolean) => [
    OP_BLOCK, VOID, OP_LOOP, VOID,
      ...get(pos), ...get(end), OP_I32_GE_U, OP_BR_IF, 1,
      ...byteAt(pos), ...value(48), OP_I32_SUB, OP_LOCAL_TEE, ch,
      ...value(9), OP_I32_GT_U, OP_BR_IF, 1,
      ...(accumulate ? [...get(integer), ...value(10), OP_I32_MUL, ...get(ch), OP_I32_ADD, ...set(integer)] : []),
      ...next(pos), OP_BR, 0,
    OP_END, OP_END,
  ];

  return [
    1, 9, TYPE_I32,
    ...get(count), ...value(2), OP_I32_SHL, ...value(TAPE_OFFSET), OP_I32_ADD, ...set(output),
    OP_BLOCK, VOID, OP_LOOP, VOID,
      ...get(index), ...get(count), OP_I32_GE_U, OP_BR_IF, 1,
      ...get(index), ...value(2), OP_I32_SHL, OP_I32_LOAD, 2, ...uleb(TAPE_OFFSET),
      OP_LOCAL_TEE, event, ...value(2), OP_I32_SHR_U, ...set(end),
      ...value(-1), ...set(tag),
      OP_BLOCK, VOID,
        ...get(event), ...value(3), OP_I32_AND, ...value(3), OP_I32_EQ, OP_BR_IF, 0,
        ...get(start), ...get(end), OP_I32_GE_U, OP_BR_IF, 0,
        ...byteAt(start), OP_LOCAL_TEE, ch, ...value(57), OP_I32_GT_U,
        OP_IF, VOID,
          // Most text fields leave here after one byte. Only a four-byte
          // 't...' or five-byte 'f...' needs the full boolean comparison.
          ...get(ch), ...value(116), OP_I32_EQ, ...length, ...value(4), OP_I32_EQ, OP_I32_AND,
          ...get(ch), ...value(102), OP_I32_EQ, ...length, ...value(5), OP_I32_EQ, OP_I32_AND,
          OP_I32_OR, OP_IF, VOID, ...value(-2), ...set(tag), OP_END,
          OP_BR, 1,
        OP_END,
        ...get(start), ...set(pos), ...value(0), ...set(integer),
        ...get(ch), ...value(43), OP_I32_EQ, ...get(ch), ...value(45), OP_I32_EQ, OP_I32_OR,
        OP_IF, VOID, ...next(pos), OP_END,
        ...readDigits(true),
        ...get(pos), ...get(end), OP_I32_EQ,
        OP_IF, VOID,
          // A sign or more than nine digits needs the shared precision rules.
          ...value(-2), ...set(tag),
          ...length, ...value(9), OP_I32_LE_U, ...byteAt(start), ...value(48), OP_I32_GE_U,
          OP_I32_AND, OP_IF, VOID, ...get(integer), ...set(tag), OP_END,
          OP_BR, 1,
        OP_END,
        ...byteAt(pos), OP_LOCAL_TEE, ch, ...value(46), OP_I32_EQ,
        OP_IF, VOID,
          ...next(pos), ...readDigits(false),
          ...get(pos), ...get(end), OP_I32_EQ,
          OP_IF, VOID, ...value(-2), ...set(tag), OP_BR, 2, OP_END,
          ...byteAt(pos), ...set(ch),
        OP_END,
        ...get(ch), ...value(32), OP_I32_OR, ...value(101), OP_I32_EQ,
        ...get(pos), ...value(1), OP_I32_ADD, ...get(end), OP_I32_LT_U, OP_I32_AND,
        OP_IF, VOID,
          ...get(pos), ...value(1), OP_I32_ADD, OP_I32_LOAD8_U, 0, ...uleb(INPUT_OFFSET), OP_LOCAL_TEE, ch,
          ...value(48), OP_I32_SUB, ...value(9), OP_I32_LE_U,
          ...get(ch), ...value(45), OP_I32_EQ, ...get(ch), ...value(43), OP_I32_EQ, OP_I32_OR, OP_I32_OR,
          ...get(end), ...value(1), OP_I32_SUB, OP_I32_LOAD8_U, 0, ...uleb(INPUT_OFFSET), ...value(48), OP_I32_SUB, ...value(9), OP_I32_LE_U,
          OP_I32_AND,
          OP_IF, VOID, ...value(-2), ...set(tag), OP_END,
        OP_END,
      OP_END,
      ...get(output), ...get(index), ...value(2), OP_I32_SHL, OP_I32_ADD,
      ...get(tag), OP_I32_STORE, 2, 0,
      ...get(end), ...value(1), OP_I32_ADD, ...set(start),
      ...next(index), OP_BR, 0,
    OP_END, OP_END,
    OP_END,
  ];
}

function buildPackChunkFuncBody(): number[] {
  // Params:
  //   0: k
  //   1: p0
  //   2: eventCount
  //   3: chunkLen
  //   4: inputColCount
  //   5: outColCount
  //   6: maxRows
  //   7: boolBitOffset
  // Locals (i32):
  //   8: rowsDone
  //   9: rowK
  //  10: rowP0
  //  11: colIdx
  //  12: lastCol
  //  13: lastKind
  //  14: ev
  //  15: ek
  //  16: pos
  //  17: ev1
  //  18: ev2
  //  19: qEnd
  //  20: ek2
  //  21: fStart
  //  22: fEnd
  //  23: quoted
  //  24: outC
  //  25: mode
  //  26: len
  //  27: dst
  //  28: newDst
  //  29: srcPtr
  //  30: rem
  //  31: idx
  //  32: neg
  //  33: b
  //  34: numStart
  //  35: hasDot
  //  36: fracDigits
  //  37: d
  //  38: bitIdx
  //  39: bPtr
  //  40: tmp
  //  41: aborted
  //  42: initPtr
  //  43: initEnd
  //  44: closeIdx
  //  45: hasEscaped
  //  46: srcEnd
  //  47: hasExp
  //  48: expNeg
  //  49: expVal
  //  50: overflow
  //  51: netExp
  //  52: expDigits
  //  53: mask
  //  54: qPos
  // Locals (i64):
  //  55: acc
  //  56: swarW8
  // Locals (f64):
  //  57: fval
  // Locals (v128):
  //  58: vQuote
  //  59: vTmp
  const code: number[] = [];
  const push = (...xs: number[]) => code.push(...xs);
  const i32Const = (n: number) => push(OP_I32_CONST, ...sleb(n | 0));
  const i64Const = (n: bigint | number) =>
    push(OP_I64_CONST, ...(typeof n === "bigint" ? sleb64(BigInt.asIntN(64, n)) : sleb(n)));
  const f64Zero = () => push(OP_F64_CONST, 0, 0, 0, 0, 0, 0, 0, 0);
  const localGet = (idx: number) => push(OP_LOCAL_GET, ...uleb(idx));
  const localSet = (idx: number) => push(OP_LOCAL_SET, ...uleb(idx));
  const localTee = (idx: number) => push(OP_LOCAL_TEE, ...uleb(idx));

  const emitPrepareString = () => {
    localGet(22);
    localGet(21);
    push(OP_I32_SUB);
    localSet(26); // len

    localGet(40);
    push(OP_I32_LOAD, 0x02, ...uleb(COL_STR_POS_OFFSET));
    localTee(27); // dst
    localGet(26);
    push(OP_I32_ADD);
    localTee(28); // newDst
    localGet(40);
    push(OP_I32_LOAD, 0x02, ...uleb(COL_STR_END_OFFSET));
    push(OP_I32_GT_U);
    push(OP_IF, VOID);
    i32Const(1);
    localSet(41);
    push(OP_BR, 4); // both callers are two conditionals inside the column loop
    push(OP_END);
  };

  const emitUnescapedStringCopy = () => {
    // Copy the first two vectors without a length branch. Arena padding makes
    // speculative stores safe even for empty strings. Only logical bytes leave WASM.
    const emitCopyVector = (offset: number) => {
      localGet(27);
      localGet(29);
      push(SIMD, V128_LOAD, 0x00, ...uleb(offset));
      push(SIMD, V128_STORE, 0x00, ...uleb(offset));
    };
    for (let offset = 0; offset < PACK_STRING_PADDING; offset += 16) {
      emitCopyVector(offset);
    }
    localGet(26);
    i32Const(PACK_STRING_PADDING);
    push(OP_I32_GT_U, OP_IF, VOID);
    localGet(26);
    i32Const(PACK_STRING_PADDING);
    push(OP_I32_SUB);
    localSet(30);
    push(OP_LOOP, VOID);
    emitCopyVector(PACK_STRING_PADDING);
    localGet(27);
    i32Const(16);
    push(OP_I32_ADD);
    localSet(27);
    localGet(29);
    i32Const(16);
    push(OP_I32_ADD);
    localSet(29);
    localGet(30);
    i32Const(16);
    push(OP_I32_SUB);
    localTee(30);
    i32Const(0);
    push(OP_I32_GT_S, OP_BR_IF, 0);
    push(OP_END, OP_END);
  };

  const emitFinishString = () => {
    // colStrPos[outC] = newDst
    localGet(40);
    localGet(28);
    push(OP_I32_STORE, 0x02, ...uleb(COL_STR_POS_OFFSET));

    // colOffsPtr[outC][(rowsDone + 1) << 2] = newDst + (colStrBase[outC] - colDataPtr[outC])
    localGet(40);
    push(OP_I32_LOAD, 0x02, ...uleb(COL_OFFS_PTR_OFFSET));
    localGet(8);
    i32Const(1);
    push(OP_I32_ADD);
    i32Const(2);
    push(OP_I32_SHL);
    push(OP_I32_ADD);
    localGet(28);
    localGet(40);
    push(OP_I32_LOAD, 0x02, ...uleb(COL_STR_BASE_OFFSET));
    push(OP_I32_ADD);
    push(OP_I32_STORE, 0x02, 0x00);
  };

  const emitPlainString = () => {
    emitPrepareString();
    localGet(21);
    i32Const(INPUT_OFFSET);
    push(OP_I32_ADD);
    localSet(29);
    emitUnescapedStringCopy();
    emitFinishString();
  };

  // Helper to emit shared IEEE-754 float parser [fStart(21), fEnd(22)) -> fval(57) and store to colDataPtr[tmp40]
  const emitParseF64AndStore = (abortDepth: number) => {
    let fDepth = abortDepth;
    const fOpenBlock = () => {
      push(OP_BLOCK, VOID);
      fDepth++;
      return fDepth;
    };
    const fOpenLoop = () => {
      push(OP_LOOP, VOID);
      fDepth++;
      return fDepth;
    };
    const fOpenIf = () => {
      push(OP_IF, VOID);
      fDepth++;
    };
    const fElse = () => push(OP_ELSE);
    const fEnd = () => {
      push(OP_END);
      fDepth--;
    };
    const fAbort = () => {
      i32Const(1);
      localSet(41);
      push(OP_BR, fDepth);
    };

    const emitIs8Digits = (wLocal: number) => {
      localGet(wLocal);
      i64Const(0xf0f0f0f0f0f0f0f0n);
      push(OP_I64_AND);
      i64Const(0x3030303030303030n);
      push(OP_I64_XOR);
      localGet(wLocal);
      i64Const(0x0606060606060606n);
      push(OP_I64_ADD);
      i64Const(0x4040404040404040n);
      push(OP_I64_AND);
      push(OP_I64_OR);
      i64Const(0n);
      push(OP_I64_EQ);
    };

    const emitParse8Digits = (wLocal: number) => {
      localGet(wLocal);
      i64Const(0x0f0f0f0f0f0f0f0fn);
      push(OP_I64_AND);
      i64Const(2561n);
      push(OP_I64_MUL);
      i64Const(8n);
      push(OP_I64_SHR_U);
      i64Const(0x00ff00ff00ff00ffn);
      push(OP_I64_AND);
      i64Const(6553601n);
      push(OP_I64_MUL);
      i64Const(16n);
      push(OP_I64_SHR_U);
      i64Const(0x0000ffff0000ffffn);
      push(OP_I64_AND);
      i64Const(42949672960001n);
      push(OP_I64_MUL);
      i64Const(32n);
      push(OP_I64_SHR_U);
    };

    const dDone = fOpenBlock(); // f64Done

    localGet(22);
    localGet(21);
    push(OP_I32_SUB);
    localSet(26); // len

    // Sign check
    localGet(21);
    localSet(31); // idx
    i32Const(0);
    localSet(32); // neg = 0
    localGet(31);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    localTee(33); // b
    i32Const(45); // '-'
    push(OP_I32_EQ);
    fOpenIf();
    i32Const(1);
    localSet(32);
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localTee(31);
    localGet(22);
    push(OP_I32_GE_U);
    fOpenIf();
    fAbort();
    fEnd();
    fElse();
    localGet(33);
    i32Const(43); // '+'
    push(OP_I32_EQ);
    fOpenIf();
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localTee(31);
    localGet(22);
    push(OP_I32_GE_U);
    fOpenIf();
    fAbort();
    fEnd();
    fEnd();
    fEnd();

    // acc = 0n; hasExp = 0; overflow = 0;
    i64Const(0);
    localSet(55); // acc
    i32Const(0);
    localTee(47); // hasExp
    localSet(50); // overflow

    // Fast path when len <= 18
    localGet(26);
    i32Const(18);
    push(OP_I32_LE_U);
    fOpenIf();
    localGet(31);
    localSet(34); // numStart
    i32Const(-1);
    localSet(35); // dotPos = -1
    localGet(22);
    localSet(36); // mantissaEnd = fEnd

    const dExpFallback = fOpenBlock();
    const dFracPart = fOpenBlock();

    const dIntBreak = fOpenBlock();
    const dIntLoop = fOpenLoop();
    localGet(31);
    localGet(22);
    push(OP_I32_GE_U, OP_BR_IF, fDepth - dIntBreak);

    localGet(31);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    localTee(33); // b
    i32Const(48);
    push(OP_I32_SUB);
    localTee(37); // d
    i32Const(9);
    push(OP_I32_LE_U);
    fOpenIf();
    localGet(55);
    i64Const(10);
    push(OP_I64_MUL);
    localGet(37);
    push(OP_I64_EXTEND_I32_U);
    push(OP_I64_ADD);
    localSet(55);
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dIntLoop);
    fElse();
    localGet(33);
    i32Const(46); // '.'
    push(OP_I32_EQ);
    fOpenIf();
    localGet(31);
    localSet(35); // dotPos = idx
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dFracPart);
    fElse();
    localGet(33);
    i32Const(101); // 'e'
    push(OP_I32_EQ);
    localGet(33);
    i32Const(69); // 'E'
    push(OP_I32_EQ);
    push(OP_I32_OR);
    localGet(31);
    localGet(34);
    push(OP_I32_GT_U);
    push(OP_I32_AND);
    fOpenIf();
    i32Const(1);
    localSet(47);
    localGet(31);
    localSet(36);
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dExpFallback);
    fElse();
    fAbort();
    fEnd();
    fEnd();
    fEnd();
    fEnd();
    fEnd();

    // Reached fEnd with NO '.' and NO 'e' -> Pure integer fast exit
    localGet(55);
    i64Const(9007199254740991n);
    push(OP_I64_GT_U);
    fOpenIf();
    fAbort();
    fEnd();
    localGet(55);
    push(OP_F64_CONVERT_I64_S);
    localSet(57);
    localGet(32);
    localGet(55);
    i64Const(0);
    push(OP_I64_NE);
    push(OP_I32_AND);
    fOpenIf();
    localGet(57);
    push(OP_F64_NEG);
    localSet(57);
    fEnd();
    push(OP_BR, fDepth - dDone);

    fEnd(); // end dFracPart

    // SWAR 8-digit loop for fractional digits
    const dFrac8Break = fOpenBlock();
    const dFrac8Loop = fOpenLoop();
    localGet(31);
    i32Const(8);
    push(OP_I32_ADD);
    localGet(22);
    push(OP_I32_GT_U, OP_BR_IF, fDepth - dFrac8Break);
    localGet(31);
    push(OP_I64_LOAD, 0x00, ...uleb(INPUT_OFFSET));
    localSet(56);
    emitIs8Digits(56);
    push(OP_I32_EQZ, OP_BR_IF, fDepth - dFrac8Break);
    localGet(55);
    i64Const(100000000n);
    push(OP_I64_MUL);
    emitParse8Digits(56);
    push(OP_I64_ADD);
    localSet(55);
    localGet(31);
    i32Const(8);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dFrac8Loop);
    fEnd();
    fEnd();

    // Tail scalar loop after '.'
    const dFracTailBreak = fOpenBlock();
    const dFracTailLoop = fOpenLoop();
    localGet(31);
    localGet(22);
    push(OP_I32_GE_U, OP_BR_IF, fDepth - dFracTailBreak);
    localGet(31);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    localTee(33);
    i32Const(48);
    push(OP_I32_SUB);
    localTee(37);
    i32Const(9);
    push(OP_I32_LE_U);
    fOpenIf();
    localGet(55);
    i64Const(10);
    push(OP_I64_MUL);
    localGet(37);
    push(OP_I64_EXTEND_I32_U);
    push(OP_I64_ADD);
    localSet(55);
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dFracTailLoop);
    fElse();
    localGet(33);
    i32Const(101);
    push(OP_I32_EQ);
    localGet(33);
    i32Const(69);
    push(OP_I32_EQ);
    push(OP_I32_OR);
    localGet(31);
    localGet(34);
    i32Const(1);
    push(OP_I32_ADD);
    push(OP_I32_GT_U);
    push(OP_I32_AND);
    fOpenIf();
    i32Const(1);
    localSet(47);
    localGet(31);
    localSet(36);
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dExpFallback);
    fElse();
    fAbort();
    fEnd();
    fEnd();
    fEnd();
    fEnd();

    // Fast decimal exit
    localGet(22);
    localGet(34);
    push(OP_I32_SUB);
    i32Const(1);
    push(OP_I32_SUB);
    i32Const(0);
    push(OP_I32_LE_S);
    fOpenIf();
    fAbort();
    fEnd();

    localGet(55);
    i64Const(9007199254740991n);
    push(OP_I64_GT_U);
    fOpenIf();
    localGet(21);
    localGet(22);
    push(OP_CALL, 0);
    localTee(57);
    localGet(57);
    push(OP_F64_NE);
    fOpenIf();
    fAbort();
    fEnd();
    push(OP_BR, fDepth - dDone);
    fEnd();

    localGet(55);
    i64Const(0);
    push(OP_I64_EQ);
    fOpenIf();
    f64Zero();
    localSet(57);
    push(OP_BR, fDepth - dDone);
    fEnd();

    localGet(55);
    push(OP_F64_CONVERT_I64_S);
    localSet(57);
    localGet(22);
    localGet(35);
    push(OP_I32_SUB);
    i32Const(1);
    push(OP_I32_SUB);
    localTee(36);
    i32Const(0);
    push(OP_I32_GT_S);
    fOpenIf();
    localGet(57);
    localGet(36);
    i32Const(3);
    push(OP_I32_SHL);
    push(OP_F64_LOAD, 0x03, ...uleb(POW10_OFFSET));
    push(OP_F64_DIV);
    localSet(57);
    fEnd();
    localGet(32);
    fOpenIf();
    localGet(57);
    push(OP_F64_NEG);
    localSet(57);
    fEnd();
    push(OP_BR, fDepth - dDone);

    fEnd(); // end dExpFallback

    localGet(35);
    i32Const(0);
    push(OP_I32_GE_S);
    localTee(37);
    fOpenIf();
    localGet(36);
    localGet(34);
    push(OP_I32_SUB);
    i32Const(1);
    push(OP_I32_SUB);
    localSet(34);
    localGet(36);
    localGet(35);
    push(OP_I32_SUB);
    i32Const(1);
    push(OP_I32_SUB);
    localSet(36);
    fElse();
    localGet(36);
    localGet(34);
    push(OP_I32_SUB);
    localSet(34);
    i32Const(0);
    localSet(36);
    fEnd();
    localGet(37);
    localSet(35);
    localGet(55);
    i64Const(9007199254740991n);
    push(OP_I64_GT_U);
    fOpenIf();
    i32Const(1);
    localSet(50);
    fEnd();

    fElse();
    // Safe fallback mantissaLoop for >18 bytes
    i32Const(0);
    localTee(34);
    localTee(35);
    localSet(36);

    const dFbBreak = fOpenBlock();
    const dFbLoop = fOpenLoop();
    localGet(31);
    localGet(22);
    push(OP_I32_GE_U, OP_BR_IF, fDepth - dFbBreak);
    localGet(31);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    localTee(33);
    i32Const(48);
    push(OP_I32_SUB);
    localTee(37);
    i32Const(9);
    push(OP_I32_LE_U);
    fOpenIf();
    localGet(34);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(34);
    localGet(50);
    push(OP_I32_EQZ);
    fOpenIf();
    localGet(55);
    i64Const(10);
    push(OP_I64_MUL);
    localGet(37);
    push(OP_I64_EXTEND_I32_U);
    push(OP_I64_ADD);
    localTee(55);
    i64Const(9007199254740991n);
    push(OP_I64_GT_U);
    fOpenIf();
    i32Const(1);
    localSet(50);
    fEnd();
    fEnd();
    localGet(36);
    localGet(35);
    push(OP_I32_ADD);
    localSet(36);
    fElse();
    localGet(33);
    i32Const(46);
    push(OP_I32_EQ);
    localGet(35);
    push(OP_I32_EQZ);
    push(OP_I32_AND);
    fOpenIf();
    i32Const(1);
    localSet(35);
    fElse();
    localGet(33);
    i32Const(101);
    push(OP_I32_EQ);
    localGet(33);
    i32Const(69);
    push(OP_I32_EQ);
    push(OP_I32_OR);
    localGet(34);
    i32Const(0);
    push(OP_I32_GT_S);
    push(OP_I32_AND);
    fOpenIf();
    i32Const(1);
    localSet(47);
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dFbBreak);
    fElse();
    fAbort();
    fEnd();
    fEnd();
    fEnd();
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dFbLoop);
    fEnd();
    fEnd();
    fEnd();

    localGet(34);
    i32Const(0);
    push(OP_I32_LE_S);
    fOpenIf();
    fAbort();
    fEnd();

    i32Const(0);
    localTee(49);
    localSet(48);

    localGet(47);
    fOpenIf();
    localGet(31);
    localGet(22);
    push(OP_I32_GE_U);
    fOpenIf();
    fAbort();
    fEnd();
    localGet(31);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    localTee(33);
    i32Const(45);
    push(OP_I32_EQ);
    fOpenIf();
    i32Const(1);
    localSet(48);
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    fElse();
    localGet(33);
    i32Const(43);
    push(OP_I32_EQ);
    fOpenIf();
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    fEnd();
    fEnd();

    i32Const(0);
    localSet(52);
    const dExpBreak = fOpenBlock();
    const dExpLoop = fOpenLoop();
    localGet(31);
    localGet(22);
    push(OP_I32_GE_U, OP_BR_IF, fDepth - dExpBreak);
    localGet(31);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    i32Const(48);
    push(OP_I32_SUB);
    localTee(37);
    i32Const(9);
    push(OP_I32_GT_U);
    fOpenIf();
    fAbort();
    fEnd();
    localGet(52);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(52);
    localGet(49);
    i32Const(1000);
    push(OP_I32_LT_S);
    fOpenIf();
    localGet(49);
    i32Const(10);
    push(OP_I32_MUL);
    localGet(37);
    push(OP_I32_ADD);
    localSet(49);
    fEnd();
    localGet(31);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(31);
    push(OP_BR, fDepth - dExpLoop);
    fEnd();
    fEnd();

    localGet(52);
    push(OP_I32_EQZ);
    fOpenIf();
    fAbort();
    fEnd();

    localGet(48);
    fOpenIf();
    i32Const(0);
    localGet(49);
    push(OP_I32_SUB);
    localSet(49);
    fEnd();
    fEnd();

    localGet(49);
    localGet(36);
    push(OP_I32_SUB);
    localSet(51);

    localGet(50);
    push(OP_I32_EQZ);
    localGet(55);
    i64Const(0);
    push(OP_I64_EQ);
    push(OP_I32_AND);
    fOpenIf();
    f64Zero();
    localSet(57);
    fElse();

    localGet(50);
    push(OP_I32_EQZ);
    localGet(51);
    i32Const(22);
    push(OP_I32_ADD);
    i32Const(44);
    push(OP_I32_LE_U);
    push(OP_I32_AND);
    fOpenIf();
    localGet(55);
    push(OP_F64_CONVERT_I64_S);
    localSet(57);
    localGet(51);
    i32Const(0);
    push(OP_I32_GT_S);
    fOpenIf();
    localGet(57);
    localGet(51);
    i32Const(3);
    push(OP_I32_SHL);
    push(OP_F64_LOAD, 0x03, ...uleb(POW10_OFFSET));
    push(OP_F64_MUL);
    localSet(57);
    fElse();
    localGet(51);
    i32Const(0);
    push(OP_I32_LT_S);
    fOpenIf();
    localGet(57);
    i32Const(0);
    localGet(51);
    push(OP_I32_SUB);
    i32Const(3);
    push(OP_I32_SHL);
    push(OP_F64_LOAD, 0x03, ...uleb(POW10_OFFSET));
    push(OP_F64_DIV);
    localSet(57);
    fEnd();
    fEnd();

    localGet(32);
    fOpenIf();
    localGet(57);
    f64Zero();
    push(OP_F64_NE);
    fOpenIf();
    localGet(57);
    push(OP_F64_NEG);
    localSet(57);
    fEnd();
    fEnd();
    fElse();
    localGet(35);
    localGet(47);
    push(OP_I32_OR);
    push(OP_I32_EQZ);
    fOpenIf();
    fAbort();
    fEnd();
    localGet(21);
    localGet(22);
    push(OP_CALL, 0);
    localTee(57);
    localGet(57);
    push(OP_F64_NE);
    fOpenIf();
    fAbort();
    fEnd();
    fEnd();
    fEnd();

    fEnd(); // end dDone

    localGet(40);
    push(OP_I32_LOAD, 0x02, ...uleb(COL_DATA_PTR_OFFSET));
    localGet(8);
    i32Const(3);
    push(OP_I32_SHL);
    push(OP_I32_ADD);
    localGet(57);
    push(OP_F64_STORE, 0x03, 0x00);
  };

  const emitHandleCRLF = () => {
    localGet(13);
    i32Const(2);
    push(OP_I32_EQ);
    push(OP_IF, VOID);
    localGet(1);
    localGet(3);
    push(OP_I32_GE_U);
    push(OP_IF, VOID);
    localGet(9);
    localSet(0);
    localGet(10);
    localSet(1);
    push(OP_BR, 3);
    push(OP_END);
    localGet(1);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    i32Const(10);
    push(OP_I32_EQ);
    push(OP_IF, VOID);
    localGet(1);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(1);
    localGet(0);
    localGet(2);
    push(OP_I32_LT_U);
    push(OP_IF, VOID);
    localGet(0);
    i32Const(2);
    push(OP_I32_SHL);
    push(OP_I32_LOAD, 0x02, ...uleb(TAPE_OFFSET));
    localGet(1);
    i32Const(1);
    push(OP_I32_SUB);
    i32Const(2);
    push(OP_I32_SHL);
    i32Const(1);
    push(OP_I32_OR);
    push(OP_I32_EQ);
    push(OP_IF, VOID);
    localGet(0);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(0);
    push(OP_END);
    push(OP_END);
    push(OP_END);
    push(OP_END);
  };

  i32Const(34);
  push(SIMD, I8X16_SPLAT);
  localSet(58); // vQuote = '"' x 16

  // Initialize per-output-column state for this batch:
  // for (colIdx = 0; colIdx < outColCount; colIdx++)
  i32Const(0);
  localSet(11);
  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(11);
  localGet(5);
  push(OP_I32_GE_U, OP_BR_IF, 1);

  localGet(11);
  i32Const(2);
  push(OP_I32_SHL);
  localTee(40); // colIdx << 2
  push(OP_I32_LOAD, 0x02, ...uleb(COL_MODE_OFFSET));
  localTee(25); // mode
  i32Const(2);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  // An identity-mapped string needs no per-cell source map or mode lookup.
  // Only the first 32 source indices have distinct bits.
  localGet(4);
  i32Const(32);
  push(OP_I32_LE_U);
  localGet(11);
  localGet(4);
  push(OP_I32_LT_U, OP_I32_AND);
  localGet(40);
  push(OP_I32_LOAD, 0x02, ...uleb(COL_MAP_OFFSET));
  localGet(11);
  push(OP_I32_EQ, OP_I32_AND);
  push(OP_IF, VOID);
  localGet(60);
  i32Const(1);
  localGet(11);
  push(OP_I32_SHL, OP_I32_OR);
  localSet(60);
  push(OP_END);

  // mode === 2 (STR): colStrPos[colIdx] = colDataPtr[colIdx]; colStrBase[colIdx] -= colDataPtr[colIdx]
  localGet(40);
  localGet(40);
  push(OP_I32_LOAD, 0x02, ...uleb(COL_DATA_PTR_OFFSET));
  localTee(42);
  push(OP_I32_STORE, 0x02, ...uleb(COL_STR_POS_OFFSET));
  localGet(40);
  localGet(40);
  push(OP_I32_LOAD, 0x02, ...uleb(COL_STR_BASE_OFFSET));
  localGet(42);
  push(OP_I32_SUB);
  push(OP_I32_STORE, 0x02, ...uleb(COL_STR_BASE_OFFSET));
  push(OP_ELSE);
  localGet(25);
  i32Const(3);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  // mode === 3 (BOOL): zero ((boolBitOffset + maxRows + 7) >>> 3) bytes (rounded up to 8B words)
  localGet(40);
  push(OP_I32_LOAD, 0x02, ...uleb(COL_DATA_PTR_OFFSET));
  localTee(42); // initPtr
  localGet(7);
  localGet(6);
  push(OP_I32_ADD);
  i32Const(14);
  push(OP_I32_ADD);
  i32Const(-8);
  push(OP_I32_AND);
  push(OP_I32_ADD);
  localSet(43); // initEnd
  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(42);
  localGet(43);
  push(OP_I32_GE_U, OP_BR_IF, 1);
  localGet(42);
  i64Const(0);
  push(OP_I64_STORE, 0x00, 0x00);
  localGet(42);
  i32Const(8);
  push(OP_I32_ADD);
  localSet(42);
  push(OP_BR, 0);
  push(OP_END);
  push(OP_END);
  push(OP_END);
  push(OP_END);

  localGet(11);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(11);
  push(OP_BR, 0);
  push(OP_END);
  push(OP_END);

  // lastCol = inputColCount - 1; rowsDone = 0;
  localGet(4);
  i32Const(1);
  push(OP_I32_SUB);
  localSet(12);
  i32Const(0);
  localSet(8);

  push(OP_BLOCK, VOID); // packOut block

  // rowLoop (general path)
  push(OP_BLOCK, VOID); // rowBreak = 1
  push(OP_LOOP, VOID); // rowCont = 0

  // if (rowsDone >= maxRows) break rowLoop;
  localGet(8);
  localGet(6);
  push(OP_I32_GE_U, OP_BR_IF, 1);

  // if (k + inputColCount > eventCount) break rowLoop;
  localGet(0);
  localGet(4);
  push(OP_I32_ADD);
  localGet(2);
  push(OP_I32_GT_U, OP_BR_IF, 1);

  // rowK = k; rowP0 = p0; aborted = 0; colIdx = 0;
  localGet(0);
  localSet(9);
  localGet(1);
  localSet(10);
  i32Const(0);
  localTee(41);
  localSet(11);

  // colLoop: block (break=1) { loop (cont=0) {
  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(11);
  localGet(4);
  push(OP_I32_GE_U, OP_BR_IF, 1);

  // Copy adjacent identity-mapped strings together when both tape events are
  // delimiters. A quote, a row ending, or an incomplete pair takes the scalar path.
  localGet(11);
  i32Const(2);
  push(OP_I32_ADD);
  localGet(12);
  push(OP_I32_LE_U);
  localGet(60);
  localGet(11);
  push(OP_I32_SHR_U);
  i32Const(3);
  push(OP_I32_AND);
  i32Const(3);
  push(OP_I32_EQ, OP_I32_AND);
  localGet(0);
  i32Const(2);
  push(OP_I32_ADD);
  localGet(2);
  push(OP_I32_LE_U, OP_I32_AND);
  push(OP_IF, VOID);
  localGet(0);
  i32Const(2);
  push(OP_I32_SHL);
  localTee(44); // address of the first tape event, relative to TAPE_OFFSET
  push(OP_I64_LOAD, 0x02, ...uleb(TAPE_OFFSET));
  i64Const(0x3_0000_0003n);
  push(OP_I64_AND);
  i64Const(0);
  push(OP_I64_EQ, OP_IF, VOID);
  for (let cell = 0; cell < 2; cell++) {
    localGet(1);
    localSet(21);
    localGet(44);
    push(OP_I32_LOAD, 0x02, ...uleb(TAPE_OFFSET + cell * 4));
    i32Const(2);
    push(OP_I32_SHR_U);
    localTee(22);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(1);
    localGet(11);
    i32Const(cell);
    push(OP_I32_ADD);
    i32Const(2);
    push(OP_I32_SHL);
    localSet(40);
    emitPlainString();
  }
  localGet(0);
  i32Const(2);
  push(OP_I32_ADD);
  localSet(0);
  localGet(11);
  i32Const(2);
  push(OP_I32_ADD);
  localSet(11);
  push(OP_BR, 2, OP_END, OP_END);

  // if (k >= eventCount) { aborted = 1; break colLoop; }
  localGet(0);
  localGet(2);
  push(OP_I32_GE_U);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 2); // break colLoop (0=if, 1=loop, 2=block)
  push(OP_END);

  // ev = tape[k]; ek = ev & 3; pos = ev >>> 2;
  localGet(0);
  i32Const(2);
  push(OP_I32_SHL);
  push(OP_I32_LOAD, 0x02, ...uleb(TAPE_OFFSET));
  localTee(14);
  i32Const(3);
  push(OP_I32_AND);
  localSet(15);
  localGet(14);
  i32Const(2);
  push(OP_I32_SHR_U);
  localSet(16);

  // Fast common case: unquoted delimiter before lastCol (ek === 0 && colIdx < lastCol)
  localGet(15);
  push(OP_I32_EQZ);
  localGet(11);
  localGet(12);
  push(OP_I32_LT_U);
  push(OP_I32_AND);
  push(OP_IF, VOID);
  localGet(1);
  localSet(21);
  localGet(16);
  localSet(22);
  localGet(16);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(1);
  localGet(0);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(0);
  localGet(60);
  i32Const(1);
  localGet(11);
  push(OP_I32_SHL, OP_I32_AND);
  push(OP_IF, VOID);
  localGet(11);
  i32Const(2);
  push(OP_I32_SHL);
  localSet(40);
  emitPlainString();
  localGet(11);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(11);
  push(OP_BR, 2); // continue the column loop
  push(OP_END);

  i32Const(0);
  localTee(13);
  localTee(23);
  localSet(45);
  push(OP_ELSE);
  // if (ek === 3) { ... } else { ... }
  localGet(15);
  i32Const(3);
  push(OP_I32_EQ);
  push(OP_IF, VOID);

  // Quoted cell check: pos === p0 && k + 2 < eventCount
  localGet(16);
  localGet(1);
  push(OP_I32_NE);
  localGet(0);
  i32Const(2);
  push(OP_I32_ADD);
  localGet(2);
  push(OP_I32_GE_U);
  push(OP_I32_OR);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 4); // break colLoop (0=inner if, 1=quoteIf, 2=fastElse, 3=loop, 4=block)
  push(OP_END);

  // hasEscaped = 0; closeIdx = k + 1;
  i32Const(0);
  localSet(45);
  localGet(0);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(44);

  // Single findClose block: fast 1-shot exit on unescaped quoted cell, else drop into one shared findLoop.
  push(OP_BLOCK, VOID); // $haveClose (from here, colBlock is 5)
  localGet(44);
  i32Const(2);
  push(OP_I32_SHL);
  push(OP_I32_LOAD, 0x02, ...uleb(TAPE_OFFSET));
  localTee(17); // ev1
  i32Const(3);
  push(OP_I32_AND);
  i32Const(3);
  push(OP_I32_EQ);
  push(OP_IF, VOID); // colBlock = 6
  localGet(17);
  i32Const(2);
  push(OP_I32_SHR_U);
  localSet(19); // qEnd
  localGet(44);
  i32Const(2);
  push(OP_I32_SHL);
  push(OP_I32_LOAD, 0x02, ...uleb(TAPE_OFFSET + 4));
  localTee(18); // ev2
  i32Const(3);
  push(OP_I32_AND);
  localTee(20); // ek2
  i32Const(3);
  push(OP_I32_NE);
  push(OP_IF, VOID); // colBlock = 7
  push(OP_BR, 2); // 0=if(ek2!=3), 1=if(ek1==3), 2=$haveClose
  push(OP_END);
  // ek2 === 3: escaped "" if adjacent, else abort
  localGet(18);
  i32Const(2);
  push(OP_I32_SHR_U);
  localGet(19);
  i32Const(1);
  push(OP_I32_ADD);
  push(OP_I32_NE);
  push(OP_IF, VOID); // 0=if, 1=if(ek1==3), 2=$haveClose, 3=quoteIf, 4=fastElse, 5=colLoop, 6=colBlock
  i32Const(1);
  localSet(41);
  push(OP_BR, 6); // colBlock
  push(OP_END);
  i32Const(1);
  localSet(45);
  localGet(44);
  i32Const(2);
  push(OP_I32_ADD);
  localSet(44);
  push(OP_ELSE);
  localGet(44);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(44);
  push(OP_END);

  push(OP_BLOCK, VOID); // 1=findBlock
  push(OP_LOOP, VOID);  // 0=findLoop, 1=findBlock, 2=$haveClose, 3=quoteIf, 4=fastElse, 5=colLoop, 6=colBlock
  localGet(44);
  i32Const(1);
  push(OP_I32_ADD);
  localGet(2);
  push(OP_I32_GE_U);
  push(OP_IF, VOID); // 0=if, 1=findLoop, ..., 7=colBlock
  i32Const(1);
  localSet(41);
  push(OP_BR, 7);
  push(OP_END);
  localGet(44);
  i32Const(2);
  push(OP_I32_SHL);
  push(OP_I32_LOAD, 0x02, ...uleb(TAPE_OFFSET));
  localTee(17);
  i32Const(3);
  push(OP_I32_AND);
  i32Const(3);
  push(OP_I32_NE);
  push(OP_IF, VOID);
  localGet(44);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(44);
  push(OP_BR, 1); // continue findLoop
  push(OP_END);
  localGet(17);
  i32Const(2);
  push(OP_I32_SHR_U);
  localSet(19);
  localGet(44);
  i32Const(2);
  push(OP_I32_SHL);
  push(OP_I32_LOAD, 0x02, ...uleb(TAPE_OFFSET + 4));
  localTee(18);
  i32Const(3);
  push(OP_I32_AND);
  localTee(20);
  i32Const(3);
  push(OP_I32_EQ);
  localGet(18);
  i32Const(2);
  push(OP_I32_SHR_U);
  localGet(19);
  i32Const(1);
  push(OP_I32_ADD);
  push(OP_I32_EQ);
  push(OP_I32_AND);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(45);
  localGet(44);
  i32Const(2);
  push(OP_I32_ADD);
  localSet(44);
  push(OP_BR, 1); // continue findLoop
  push(OP_END);
  push(OP_BR, 1); // break findBlock -> falls out of $haveClose
  push(OP_END); // end findLoop
  push(OP_END); // end findBlock
  push(OP_END); // end $haveClose

  // Check (ev2 >>> 2) !== qEnd + 1
  localGet(18);
  i32Const(2);
  push(OP_I32_SHR_U);
  localGet(19);
  i32Const(1);
  push(OP_I32_ADD);
  push(OP_I32_NE);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 4);
  push(OP_END);

  // Check separator kind ek2
  localGet(11);
  localGet(12);
  push(OP_I32_LT_U);
  push(OP_IF, VOID);
  localGet(20);
  i32Const(0);
  push(OP_I32_NE);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 5);
  push(OP_END);
  push(OP_ELSE);
  localGet(20);
  i32Const(1);
  push(OP_I32_NE);
  localGet(20);
  i32Const(2);
  push(OP_I32_NE);
  push(OP_I32_AND);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 5);
  push(OP_END);
  push(OP_END);

  // fStart = p0 + 1; fEnd = qEnd; quoted = 1; p0 = qEnd + 2; k = closeIdx + 2; lastKind = ek2;
  localGet(1);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(21);
  localGet(19);
  localSet(22);
  i32Const(1);
  localSet(23);
  localGet(19);
  i32Const(2);
  push(OP_I32_ADD);
  localSet(1);
  localGet(44);
  i32Const(2);
  push(OP_I32_ADD);
  localSet(0);
  localGet(20);
  localSet(13);

  push(OP_ELSE); // Unquoted lastCol (or invalid delimiter before lastCol)
  i32Const(0);
  localSet(45);
  localGet(11);
  localGet(12);
  push(OP_I32_LT_U);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 4); // exit colBlock so the scalar reader retries the short row
  push(OP_END);
  localGet(15);
  i32Const(1);
  push(OP_I32_NE);
  localGet(15);
  i32Const(2);
  push(OP_I32_NE);
  push(OP_I32_AND);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 4); // same exit for an extra delimiter after the expected last field
  push(OP_END);

  localGet(1);
  localSet(21);
  localGet(16);
  localSet(22);
  i32Const(0);
  localSet(23);
  localGet(16);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(1);
  localGet(0);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(0);
  localGet(15);
  localSet(13);

  localGet(12);
  push(OP_I32_EQZ);
  localGet(22);
  localGet(21);
  push(OP_I32_EQ);
  push(OP_I32_AND);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 4);
  push(OP_END);

  push(OP_END); // end quote / unquoted
  push(OP_END); // end fast unquoted else

  // outC = colMap[colIdx]
  localGet(11);
  i32Const(2);
  push(OP_I32_SHL);
  push(OP_I32_LOAD, 0x02, ...uleb(COL_MAP_OFFSET));
  localTee(24);
  i32Const(0);
  push(OP_I32_GE_S);
  push(OP_IF, VOID);

  localGet(24);
  i32Const(2);
  push(OP_I32_SHL);
  localTee(40); // outC << 2
  push(OP_I32_LOAD, 0x02, ...uleb(COL_MODE_OFFSET));
  localTee(25);

  i32Const(2);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  // ===== MODE_STR =====
  emitPrepareString();

  localGet(26);
  i32Const(0);
  push(OP_I32_GT_S);
  push(OP_IF, VOID);
  localGet(21);
  i32Const(INPUT_OFFSET);
  push(OP_I32_ADD);
  localSet(29); // srcPtr

  localGet(45); // hasEscaped
  push(OP_IF, VOID);
  // Escaped quotes: SIMD v128 scan & copy for "" -> " unescaping (safe with 16B tail slack)
  localGet(22);
  i32Const(INPUT_OFFSET);
  push(OP_I32_ADD);
  localSet(46); // srcEnd
  push(OP_BLOCK, VOID); // escBreak (1)
  push(OP_LOOP, VOID);  // escLoop (0)
  localGet(46);
  localGet(29);
  push(OP_I32_SUB);
  localTee(30); // rem = srcEnd - srcPtr
  push(OP_I32_EQZ, OP_BR_IF, 1);

  localGet(29);
  push(SIMD, V128_LOAD, 0x00, 0x00);
  localSet(59); // vTmp

  localGet(27);
  localGet(59);
  push(SIMD, V128_STORE, 0x00, 0x00);

  localGet(59);
  localGet(58);
  push(SIMD, I8X16_EQ, SIMD, I8X16_BITMASK);
  localSet(53); // mask

  localGet(30);
  i32Const(16);
  push(OP_I32_LT_U);
  push(OP_IF, VOID);
  localGet(53);
  i32Const(1);
  localGet(30);
  push(OP_I32_SHL);
  i32Const(1);
  push(OP_I32_SUB, OP_I32_AND);
  localSet(53);
  push(OP_END);

  localGet(53);
  push(OP_I32_EQZ);
  push(OP_IF, VOID);
  // No quotes in this chunk
  localGet(30);
  i32Const(16);
  push(OP_I32_GE_U);
  push(OP_IF, VOID);
  localGet(27);
  i32Const(16);
  push(OP_I32_ADD);
  localSet(27);
  localGet(29);
  i32Const(16);
  push(OP_I32_ADD);
  localSet(29);
  push(OP_BR, 2); // continue escLoop
  push(OP_ELSE);
  localGet(27);
  localGet(30);
  push(OP_I32_ADD);
  localSet(27);
  push(OP_BR, 3); // break escBreak
  push(OP_END);
  push(OP_ELSE);
  // Found quote at qPos = ctz(mask)
  localGet(53);
  push(OP_I32_CTZ);
  localTee(54); // qPos
  i32Const(1);
  push(OP_I32_ADD);
  localTee(40); // step = qPos + 1 (tmp 40 unused until after copy)
  localGet(27);
  push(OP_I32_ADD);
  localSet(27);
  localGet(29);
  localGet(40);
  push(OP_I32_ADD);
  localTee(29);
  localGet(46);
  push(OP_I32_LT_U);
  push(OP_IF, VOID);
  localGet(29);
  push(OP_I32_LOAD8_U, 0x00, 0x00);
  i32Const(34);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  localGet(29);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(29);
  push(OP_END);
  push(OP_END);
  push(OP_BR, 1); // continue escLoop
  push(OP_END);
  push(OP_END);
  push(OP_END);
  // Restore tmp local 40 = outC << 2 and set newDst = dst
  localGet(24);
  i32Const(2);
  push(OP_I32_SHL);
  localSet(40);
  localGet(27);
  localSet(28); // newDst = dst
  push(OP_ELSE);
  emitUnescapedStringCopy();
  push(OP_END); // end hasEscaped else
  push(OP_END); // end if len > 0

  emitFinishString();

  push(OP_ELSE);
  localGet(25);
  i32Const(1);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  // ===== MODE_F64 =====
  // Reject quoted or empty cells
  localGet(23);
  localGet(22);
  localGet(21);
  push(OP_I32_LE_U);
  push(OP_I32_OR);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 5); // break colLoop (0=if, 1=f64if, 2=strElse, 3=outCIf, 4=loop, 5=block)
  push(OP_END);

  emitParseF64AndStore(4);


  push(OP_ELSE);
  // ===== MODE_BOOL =====
  localGet(23);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 5); // break colLoop (0=if, 1=boolElse, 2=f64Else, 3=outCIf, 4=loop, 5=block)
  push(OP_END);

  localGet(22);
  localGet(21);
  push(OP_I32_SUB);
  localTee(26); // len
  i32Const(4);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  localGet(21);
  push(OP_I32_LOAD, 0x00, ...uleb(INPUT_OFFSET));
  i32Const(0x65757274); // "true"
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  localGet(7);
  localGet(8);
  push(OP_I32_ADD);
  localTee(38); // bitIdx
  i32Const(3);
  push(OP_I32_SHR_U);
  localGet(40);
  push(OP_I32_LOAD, 0x02, ...uleb(COL_DATA_PTR_OFFSET));
  push(OP_I32_ADD);
  localTee(39); // bPtr
  localGet(39);
  push(OP_I32_LOAD8_U, 0x00, 0x00);
  i32Const(1);
  localGet(38);
  i32Const(7);
  push(OP_I32_AND);
  push(OP_I32_SHL);
  push(OP_I32_OR);
  push(OP_I32_STORE8, 0x00, 0x00);
  push(OP_ELSE);
  i32Const(1);
  localSet(41);
  push(OP_BR, 6);
  push(OP_END);
  push(OP_ELSE);
  localGet(26);
  i32Const(5);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  localGet(21);
  push(OP_I32_LOAD, 0x00, ...uleb(INPUT_OFFSET));
  i32Const(0x736c6166); // "fals"
  push(OP_I32_EQ);
  localGet(21);
  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET + 4));
  i32Const(101); // 'e'
  push(OP_I32_EQ);
  push(OP_I32_AND);
  push(OP_I32_EQZ);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(41);
  push(OP_BR, 6);
  push(OP_END);
  push(OP_ELSE);
  i32Const(1);
  localSet(41);
  push(OP_BR, 6);
  push(OP_END);
  push(OP_END);

  push(OP_END); // end f64 / bool
  push(OP_END); // end str / rest
  push(OP_END); // end outC >= 0

  localGet(11);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(11);
  push(OP_BR, 0);
  push(OP_END); // end colLoop
  push(OP_END); // end colBlock

  // If aborted: k = rowK; p0 = rowP0; break rowLoop;
  localGet(41);
  push(OP_IF, VOID);
  localGet(9);
  localSet(0);
  localGet(10);
  localSet(1);
  push(OP_BR, 2); // break rowLoop (0=if, 1=rowLoop, 2=rowBlock)
  push(OP_END);

  emitHandleCRLF();

  // rowsDone++
  localGet(8);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(8);
  push(OP_BR, 0);
  push(OP_END); // end rowLoop
  push(OP_END); // end rowBlock

  push(OP_END); // end packOut block

  // Store outK @ 8, outP0 @ 12, rowsDone @ 16
  i32Const(8);
  localGet(0);
  push(OP_I32_STORE, 0x02, 0x00);
  i32Const(12);
  localGet(1);
  push(OP_I32_STORE, 0x02, 0x00);
  i32Const(16);
  localGet(8);
  push(OP_I32_STORE, 0x02, 0x00);

  localGet(8);
  push(OP_END);

  return [
    ...uleb(5), // 5 local groups
    ...uleb(47), // locals 8..54 = 47 i32s
    TYPE_I32,
    ...uleb(2), // locals 55..56 = 2 i64s
    TYPE_I64,
    ...uleb(1), // local 57 = 1 f64
    TYPE_F64,
    ...uleb(2), // locals 58..59 = 2 v128s
    TYPE_V128,
    ...uleb(1), // local 60 = bitmap of identity-mapped string columns
    TYPE_I32,
    ...code,
  ];
}

function buildPackAllF64FuncBody(): number[] {
  // Params:
  //   0: pStart
  //   1: chunkLen
  //   2: delimCode
  //   3: colCount (>= 2, all identity MODE_F64)
  //   4: maxRows
  // Locals (i32):
  //   5: rowsDone
  //   6: p
  //   7: rowP
  //   8: colIdx
  //   9: lastCol
  //  10: b
  //  11: d
  //  12: neg
  //  13: fStart
  //  14: numStart
  //  15: dotPos
  //  16: fracDigits
  //  17: expNeg
  //  18: expVal
  //  19: expDigits
  //  20: netExp
  //  21: aborted
  //  22: mantSpan
  // Locals (i64):
  //  23: acc
  //  24: swarW8
  // Locals (f64):
  //  25: fval
  const code: number[] = [];
  const push = (...xs: number[]) => code.push(...xs);
  const i32Const = (n: number) => push(OP_I32_CONST, ...sleb(n | 0));
  const i64Const = (n: bigint | number) =>
    push(OP_I64_CONST, ...(typeof n === "bigint" ? sleb64(BigInt.asIntN(64, n)) : sleb(n)));
  const f64Zero = () => push(OP_F64_CONST, 0, 0, 0, 0, 0, 0, 0, 0);
  const localGet = (idx: number) => push(OP_LOCAL_GET, ...uleb(idx));
  const localSet = (idx: number) => push(OP_LOCAL_SET, ...uleb(idx));
  const localTee = (idx: number) => push(OP_LOCAL_TEE, ...uleb(idx));

  let depth = 0;
  const openBlock = () => {
    push(OP_BLOCK, VOID);
    return ++depth;
  };
  const openLoop = () => {
    push(OP_LOOP, VOID);
    return ++depth;
  };
  const openIf = () => {
    push(OP_IF, VOID);
    depth++;
  };
  const elseB = () => push(OP_ELSE);
  const endB = () => {
    push(OP_END);
    depth--;
  };
  const brTo = (target: number) => push(OP_BR, depth - target);
  const brIfTo = (target: number) => push(OP_BR_IF, depth - target);

  i32Const(0);
  localSet(5); // rowsDone = 0
  localGet(0);
  localSet(6); // p = pStart
  localGet(3);
  i32Const(1);
  push(OP_I32_SUB);
  localSet(9); // lastCol = colCount - 1

  // Place a NUL (0x00) sentinel byte at INPUT_OFFSET + chunkLen (safe: tape isn't used in packAllF64).
  // Eliminates per-byte `p >= chunkLen` checks in sign and digit loops.
  localGet(1);
  i32Const(0);
  push(OP_I32_STORE8, 0x00, ...uleb(INPUT_OFFSET));

  const dRowBreak = openBlock();
  const dRowLoop = openLoop();

  // if (rowsDone >= maxRows || p >= chunkLen) break;
  localGet(5);
  localGet(4);
  push(OP_I32_GE_U);
  localGet(6);
  localGet(1);
  push(OP_I32_GE_U);
  push(OP_I32_OR);
  brIfTo(dRowBreak);

  localGet(6);
  localSet(7); // rowP = p
  i32Const(0);
  localTee(21); // aborted = 0
  localSet(8); // colIdx = 0

  const dColBreak = openBlock();
  const dColLoop = openLoop();
  localGet(8);
  localGet(3);
  push(OP_I32_GE_U);
  brIfTo(dColBreak);

  const dCellDone = openBlock();
  const abortRow = () => {
    i32Const(1);
    localSet(21);
    brTo(dColBreak);
  };

  localGet(6);
  localSet(13); // fStart = p
  i32Const(0);
  localSet(12); // neg = 0
  i64Const(0);
  localSet(23); // acc = 0n

  // Check optional sign (NUL sentinel ensures p never walks past chunkLen)
  localGet(6);
  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
  localTee(10); // b
  i32Const(45); // '-'
  push(OP_I32_EQ);
  openIf();
  i32Const(1);
  localSet(12);
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(6);
  elseB();
  localGet(10);
  i32Const(43); // '+'
  push(OP_I32_EQ);
  openIf();
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(6);
  endB();
  endB();

  localGet(6);
  localSet(14); // numStart = p

  // Helper to test if b (local 10) is valid separator for colIdx === lastCol vs < lastCol.
  // Leaves i32 (0/1) on stack.
  const emitIsSep = () => {
    localGet(8);
    localGet(9);
    push(OP_I32_LT_U);
    push(OP_IF, 0x7f); // returns i32
    localGet(10);
    localGet(2);
    push(OP_I32_EQ);
    push(OP_ELSE);
    localGet(10);
    i32Const(10);
    push(OP_I32_EQ);
    localGet(10);
    i32Const(13);
    push(OP_I32_EQ);
    push(OP_I32_OR);
    push(OP_END);
  };

  // Helper to consume separator byte at p (local 6) when b (local 10) is already verified sep.
  // Handles CR+LF safely across chunk boundary.
  const emitConsumeSep = () => {
    localGet(6);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(6);
    localGet(10);
    i32Const(13);
    push(OP_I32_EQ);
    openIf();
    // CR must have next byte available within chunkLen to distinguish \r vs \r\n safely
    localGet(6);
    localGet(1);
    push(OP_I32_GE_U);
    openIf();
    abortRow();
    endB();
    localGet(6);
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    i32Const(10);
    push(OP_I32_EQ);
    openIf();
    localGet(6);
    i32Const(1);
    push(OP_I32_ADD);
    localSet(6);
    endB();
    endB();
  };

  const emitIs8Digits = (wLocal: number) => {
    localGet(wLocal);
    i64Const(0xf0f0f0f0f0f0f0f0n);
    push(OP_I64_AND);
    i64Const(0x3030303030303030n);
    push(OP_I64_XOR);
    localGet(wLocal);
    i64Const(0x0606060606060606n);
    push(OP_I64_ADD);
    i64Const(0x4040404040404040n);
    push(OP_I64_AND);
    push(OP_I64_OR);
    i64Const(0n);
    push(OP_I64_EQ);
  };

  const emitParse8Digits = (wLocal: number) => {
    localGet(wLocal);
    i64Const(0x0f0f0f0f0f0f0f0fn);
    push(OP_I64_AND);
    i64Const(2561n);
    push(OP_I64_MUL);
    i64Const(8n);
    push(OP_I64_SHR_U);
    i64Const(0x00ff00ff00ff00ffn);
    push(OP_I64_AND);
    i64Const(6553601n);
    push(OP_I64_MUL);
    i64Const(16n);
    push(OP_I64_SHR_U);
    i64Const(0x0000ffff0000ffffn);
    push(OP_I64_AND);
    i64Const(42949672960001n);
    push(OP_I64_MUL);
    i64Const(32n);
    push(OP_I64_SHR_U);
  };

  // Integer digit loop: accumulate unconditionally; validate length <= 18 after loop.
  // (<= 18 decimal digits always fits in signed i64 without wraparound; NUL sentinel stops at chunkLen.)
  const dIntBreak = openBlock();
  const dIntLoop = openLoop();
  localGet(6);
  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
  localTee(10);
  i32Const(48);
  push(OP_I32_SUB);
  localTee(11);
  i32Const(9);
  push(OP_I32_LE_U);
  openIf();
  localGet(23);
  i64Const(10);
  push(OP_I64_MUL);
  localGet(11);
  push(OP_I64_EXTEND_I32_U);
  push(OP_I64_ADD);
  localSet(23);
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(6);
  brTo(dIntLoop);
  endB();
  brTo(dIntBreak);
  endB(); // end dIntLoop
  endB(); // end dIntBreak

  // Pure integer exit if b === expectedSep
  emitIsSep();
  openIf();
  localGet(6);
  localGet(14);
  push(OP_I32_LE_U); // empty integer
  localGet(6);
  localGet(14);
  push(OP_I32_SUB);
  i32Const(18);
  push(OP_I32_GT_U); // >18 digits -> unsafe/re-parse cleanly on general path
  push(OP_I32_OR);
  localGet(23);
  i64Const(9007199254740991n);
  push(OP_I64_GT_U); // unsafe int (> MAX_SAFE_INTEGER)
  push(OP_I32_OR);
  openIf();
  abortRow();
  endB();
  localGet(23);
  push(OP_F64_CONVERT_I64_S);
  localSet(25);
  localGet(12);
  localGet(23);
  i64Const(0);
  push(OP_I64_NE);
  push(OP_I32_AND);
  openIf();
  localGet(25);
  push(OP_F64_NEG);
  localSet(25);
  endB();
  emitConsumeSep();
  brTo(dCellDone);
  endB();

  i32Const(-1);
  localSet(15); // dotPos = -1
  i32Const(0);
  localSet(16); // fracDigits = 0

  // Fraction part if b === '.'
  localGet(10);
  i32Const(46);
  push(OP_I32_EQ);
  openIf();
  localGet(6);
  localSet(15); // dotPos = p
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(6);

  // One-shot SWAR 8-digit fast block after '.' when <= 10 int digits so 8 more fits in 18 digits
  localGet(6);
  localGet(14);
  push(OP_I32_SUB);
  i32Const(11);
  push(OP_I32_LE_U);
  localGet(6);
  i32Const(8);
  push(OP_I32_ADD);
  localGet(1);
  push(OP_I32_LT_U);
  push(OP_I32_AND);
  openIf();
  localGet(6);
  push(OP_I64_LOAD, 0x00, ...uleb(INPUT_OFFSET));
  localSet(24); // swarW8
  emitIs8Digits(24);
  openIf();
  localGet(23);
  i64Const(100000000n);
  push(OP_I64_MUL);
  emitParse8Digits(24);
  push(OP_I64_ADD);
  localSet(23);
  localGet(6);
  i32Const(8);
  push(OP_I32_ADD);
  localSet(6);
  endB();
  endB();

  const dFracBreak = openBlock();
  const dFracLoop = openLoop();
  localGet(6);
  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
  localTee(10);
  i32Const(48);
  push(OP_I32_SUB);
  localTee(11);
  i32Const(9);
  push(OP_I32_LE_U);
  openIf();
  localGet(23);
  i64Const(10);
  push(OP_I64_MUL);
  localGet(11);
  push(OP_I64_EXTEND_I32_U);
  push(OP_I64_ADD);
  localSet(23);
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(6);
  brTo(dFracLoop);
  endB();
  brTo(dFracBreak);
  endB(); // end dFracLoop
  endB(); // end dFracBreak

  // Ensure at least 1 digit across int + frac: (p - numStart - 1) > 0
  localGet(6);
  localGet(14);
  push(OP_I32_SUB);
  i32Const(1);
  push(OP_I32_SUB);
  i32Const(0);
  push(OP_I32_LE_S);
  openIf();
  abortRow();
  endB();

  localGet(6);
  localGet(15);
  push(OP_I32_SUB);
  i32Const(1);
  push(OP_I32_SUB);
  localSet(16); // fracDigits

  emitIsSep();
  openIf();
  localGet(6);
  localGet(14);
  push(OP_I32_SUB);
  i32Const(19);
  push(OP_I32_LE_U); // <= 18 digits + 1 dot -> no i64 overflow!
  openIf();
  localGet(23);
  i64Const(0);
  push(OP_I64_EQ);
  openIf();
  f64Zero();
  localSet(25);
  elseB();
  localGet(23);
  i64Const(9007199254740991n);
  push(OP_I64_LE_U);
  localGet(16);
  i32Const(22);
  push(OP_I32_LE_U);
  push(OP_I32_AND);
  openIf();
  localGet(23);
  push(OP_F64_CONVERT_I64_S);
  localSet(25);
  localGet(16);
  i32Const(0);
  push(OP_I32_GT_S);
  openIf();
  localGet(25);
  localGet(16);
  i32Const(3);
  push(OP_I32_SHL);
  push(OP_F64_LOAD, 0x03, ...uleb(POW10_OFFSET));
  push(OP_F64_DIV);
  localSet(25);
  endB();
  localGet(12);
  openIf();
  localGet(25);
  push(OP_F64_NEG);
  localSet(25);
  endB();
  elseB();
  localGet(13);
  localGet(6);
  push(OP_CALL, 0);
  localTee(25);
  localGet(25);
  push(OP_F64_NE);
  openIf();
  abortRow();
  endB();
  endB();
  endB();
  elseB();
  localGet(13);
  localGet(6);
  push(OP_CALL, 0);
  localTee(25);
  localGet(25);
  push(OP_F64_NE);
  openIf();
  abortRow();
  endB();
  endB();
  emitConsumeSep();
  brTo(dCellDone);
  endB();
  endB(); // end b === '.'

  // Exponent part if b === 'e' || b === 'E' (must have >= 1 mantissa digit before 'e')
  localGet(10);
  i32Const(101);
  push(OP_I32_EQ);
  localGet(10);
  i32Const(69);
  push(OP_I32_EQ);
  push(OP_I32_OR);
  localGet(6);
  localGet(14);
  push(OP_I32_SUB);
  localTee(22); // mantSpan = p - numStart
  localGet(15);
  i32Const(0);
  push(OP_I32_GE_S);
  push(OP_I32_SUB);
  i32Const(0);
  push(OP_I32_GT_S);
  push(OP_I32_AND);
  openIf();
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localTee(6);
  localGet(1);
  push(OP_I32_GE_U);
  openIf();
  abortRow();
  endB();

  i32Const(0);
  localTee(17); // expNeg = 0
  localTee(18); // expVal = 0
  localSet(19); // expDigits = 0

  localGet(6);
  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
  localTee(10);
  i32Const(45);
  push(OP_I32_EQ);
  openIf();
  i32Const(1);
  localSet(17);
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(6);
  elseB();
  localGet(10);
  i32Const(43);
  push(OP_I32_EQ);
  openIf();
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(6);
  endB();
  endB();

  const dExpBreak = openBlock();
  const dExpLoop = openLoop();
  localGet(6);
  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
  localTee(10);
  i32Const(48);
  push(OP_I32_SUB);
  localTee(11);
  i32Const(9);
  push(OP_I32_LE_U);
  openIf();
  localGet(19);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(19);
  localGet(18);
  i32Const(1000);
  push(OP_I32_LT_S);
  openIf();
  localGet(18);
  i32Const(10);
  push(OP_I32_MUL);
  localGet(11);
  push(OP_I32_ADD);
  localSet(18);
  endB();
  localGet(6);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(6);
  brTo(dExpLoop);
  endB();
  brTo(dExpBreak);
  endB(); // end dExpLoop
  endB(); // end dExpBreak

  localGet(19);
  push(OP_I32_EQZ);
  emitIsSep();
  push(OP_I32_EQZ);
  push(OP_I32_OR);
  openIf();
  abortRow();
  endB();

  localGet(17);
  openIf();
  i32Const(0);
  localGet(18);
  push(OP_I32_SUB);
  localSet(18);
  endB();
  localGet(18);
  localGet(16);
  push(OP_I32_SUB);
  localSet(20); // netExp

  localGet(22);
  i32Const(19);
  push(OP_I32_LE_U);
  openIf();
  localGet(23);
  i64Const(0);
  push(OP_I64_EQ);
  openIf();
  f64Zero();
  localSet(25);
  elseB();
  localGet(23);
  i64Const(9007199254740991n);
  push(OP_I64_LE_U);
  localGet(20);
  i32Const(22);
  push(OP_I32_ADD);
  i32Const(44);
  push(OP_I32_LE_U);
  push(OP_I32_AND);
  openIf();
  localGet(23);
  push(OP_F64_CONVERT_I64_S);
  localSet(25);
  localGet(20);
  i32Const(0);
  push(OP_I32_GT_S);
  openIf();
  localGet(25);
  localGet(20);
  i32Const(3);
  push(OP_I32_SHL);
  push(OP_F64_LOAD, 0x03, ...uleb(POW10_OFFSET));
  push(OP_F64_MUL);
  localSet(25);
  elseB();
  localGet(20);
  i32Const(0);
  push(OP_I32_LT_S);
  openIf();
  localGet(25);
  i32Const(0);
  localGet(20);
  push(OP_I32_SUB);
  i32Const(3);
  push(OP_I32_SHL);
  push(OP_F64_LOAD, 0x03, ...uleb(POW10_OFFSET));
  push(OP_F64_DIV);
  localSet(25);
  endB();
  endB();
  localGet(12);
  openIf();
  localGet(25);
  push(OP_F64_NEG);
  localSet(25);
  endB();
  elseB();
  localGet(13);
  localGet(6);
  push(OP_CALL, 0);
  localTee(25);
  localGet(25);
  push(OP_F64_NE);
  openIf();
  abortRow();
  endB();
  endB();
  endB();
  elseB();
  localGet(13);
  localGet(6);
  push(OP_CALL, 0);
  localTee(25);
  localGet(25);
  push(OP_F64_NE);
  openIf();
  abortRow();
  endB();
  endB();
  emitConsumeSep();
  brTo(dCellDone);
  endB(); // end exp

  // Unrecognized token -> abortRow
  abortRow();

  endB(); // end dCellDone

  // Store fval to colDataPtr[colIdx << 2][rowsDone << 3]
  localGet(8);
  i32Const(2);
  push(OP_I32_SHL);
  push(OP_I32_LOAD, 0x02, ...uleb(COL_DATA_PTR_OFFSET));
  localGet(5);
  i32Const(3);
  push(OP_I32_SHL);
  push(OP_I32_ADD);
  localGet(25);
  push(OP_F64_STORE, 0x03, 0x00);

  localGet(8);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(8);
  brTo(dColLoop);
  endB(); // end dColLoop
  endB(); // end dColBreak

  localGet(21);
  openIf();
  localGet(7);
  localSet(6); // rollback p = rowP
  brTo(dRowBreak);
  endB();

  localGet(5);
  i32Const(1);
  push(OP_I32_ADD);
  localSet(5);
  brTo(dRowLoop);
  endB(); // end dRowLoop
  endB(); // end dRowBreak

  // Store headerI32[3] = p (committed offset)
  i32Const(12);
  localGet(6);
  push(OP_I32_STORE, 0x02, 0x00);
  localGet(5);
  push(OP_END);

  return [
    ...uleb(3), // 3 local groups
    ...uleb(18), // locals 5..22 = 18 i32s
    TYPE_I32,
    ...uleb(2), // locals 23=acc, 24=swarW8
    TYPE_I64,
    ...uleb(1), // local 25=fval
    TYPE_F64,
    ...code,
  ];
}

const WASM_HEADER = [0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];

function buildScannerModule(): Uint8Array {
  const scanBody = buildScanFuncBody();
  const castTagsBody = buildCastTagsBody();

  return new Uint8Array([
    ...WASM_HEADER,
    ...section(1, [2, 0x60, 2, TYPE_I32, TYPE_I32, 1, TYPE_I32, 0x60, 1, TYPE_I32, 0]),
    ...section(3, [2, 0, 1]),
    ...section(5, [1, 0x01, ...uleb(INITIAL_PAGES), ...uleb(MAX_PAGES)]),
    ...section(7, [
      3,
      ...strBytes("memory"), 0x02, 0,
      ...strBytes("scan"), 0x00, 0,
      ...strBytes("castTags"), 0x00, 1,
    ]),
    ...section(10, [
      2,
      ...uleb(scanBody.length), ...scanBody,
      ...uleb(castTagsBody.length), ...castTagsBody,
    ]),
  ]);
}

function buildPackerModule(): Uint8Array {
  const packBody = buildPackChunkFuncBody();
  const packAllF64Body = buildPackAllF64FuncBody();

  const typeSection = section(1, [
    3,
    0x60, 2, TYPE_I32, TYPE_I32, 1, TYPE_F64,
    0x60, 8, ...Array<number>(8).fill(TYPE_I32), 1, TYPE_I32,
    0x60, 5, ...Array<number>(5).fill(TYPE_I32), 1, TYPE_I32,
  ]);
  const importSection = section(2, [
    2,
    // This callback remains function index 0 in both packer bodies.
    ...strBytes("env"), ...strBytes("parseF64Slow"), 0x00, 0,
    ...strBytes("env"), ...strBytes("memory"), 0x02, 0x01, ...uleb(INITIAL_PAGES), ...uleb(MAX_PAGES),
  ]);
  const exportSection = section(7, [
    2,
    ...strBytes("packChunk"), 0x00, 1,
    ...strBytes("packAllF64"), 0x00, 2,
  ]);
  const codeSection = section(10, [
    2,
    ...uleb(packBody.length), ...packBody,
    ...uleb(packAllF64Body.length), ...packAllF64Body,
  ]);

  return new Uint8Array([
    ...WASM_HEADER,
    ...typeSection,
    ...importSection,
    ...section(3, [2, 1, 2]),
    ...exportSection,
    ...codeSection,
  ]);
}

// Encode a page of quote-free ASCII cells. JS checks that the input and output
// each have 16 bytes of padding so even the final short copy can use a v128.
function buildEncodeModule(): Uint8Array {
  const [src, dst, meta, rows, width, delim, crlf, col, flags, len, copied] =
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10] as const;
  const get = (i: number) => [OP_LOCAL_GET, i];
  const set = (i: number) => [OP_LOCAL_SET, i];
  const k = (i: number) => [OP_I32_CONST, ...sleb(i)];
  const add = (i: number, value: number[]) => [...get(i), ...value, OP_I32_ADD, ...set(i)];
  const put = (byte: number[]) => [...get(dst), ...byte, OP_I32_STORE8, 0, 0, ...add(dst, k(1))];
  const quote = [...get(dst), ...k(34), OP_I32_STORE8, 0, 0, ...add(dst, get(flags))];
  const body = [
    1, 4, TYPE_I32,
    OP_LOOP, VOID,
      ...get(crlf), OP_IF, VOID, ...put(k(13)), OP_END, ...put(k(10)),
      ...k(0), ...set(col),
      OP_LOOP, VOID,
        ...get(meta), OP_I32_LOAD, 2, 0, ...set(flags), ...add(meta, k(4)),
        ...get(flags), ...k(32), OP_I32_GE_S, OP_IF, VOID,
          ...get(flags), ...k(32), OP_I32_SUB, ...set(flags),
          ...get(dst), ...k(10), OP_I32_ADD, ...set(copied),
          OP_LOOP, VOID,
            ...add(copied, k(-1)),
            ...get(copied), ...get(flags), ...k(10), OP_I32_REM_U, ...k(48), OP_I32_ADD, OP_I32_STORE8, 0, 0,
            ...get(flags), ...k(10), OP_I32_DIV_U, OP_LOCAL_TEE, flags, OP_BR_IF, 0,
          OP_END,
          ...get(dst), ...get(copied), SIMD, V128_LOAD, 0, 0, SIMD, V128_STORE, 0, 0,
          ...add(dst, [...get(dst), ...k(10), OP_I32_ADD, ...get(copied), OP_I32_SUB]),
        OP_ELSE,
          ...get(flags), ...get(flags), ...k(31), OP_I32_SHR_S, OP_I32_XOR, ...set(len),
          ...get(flags), ...k(31), OP_I32_SHR_U, ...set(flags), ...quote,
          ...get(dst), ...get(src), SIMD, V128_LOAD, 0, 0, SIMD, V128_STORE, 0, 0,
          ...get(len), ...k(16), OP_I32_GT_U, OP_IF, VOID,
            ...get(dst), ...get(src), SIMD, V128_LOAD, 0, 16, SIMD, V128_STORE, 0, 16,
            ...get(len), ...k(32), OP_I32_GT_U, OP_IF, VOID,
              ...k(32), ...set(copied),
              OP_LOOP, VOID,
                ...get(dst), ...get(copied), OP_I32_ADD,
                ...get(src), ...get(copied), OP_I32_ADD, SIMD, V128_LOAD, 0, 0, SIMD, V128_STORE, 0, 0,
                ...add(copied, k(16)), ...get(copied), ...get(len), OP_I32_LT_U, OP_BR_IF, 0,
              OP_END,
            OP_END,
          OP_END,
          ...add(src, get(len)), ...add(dst, get(len)), ...quote,
        OP_END,
        ...put(get(delim)),
        ...add(col, k(1)), ...get(col), ...get(width), OP_I32_LT_U, OP_BR_IF, 0,
      OP_END,
      ...add(dst, k(-1)), ...add(rows, k(-1)), ...get(rows), OP_BR_IF, 0,
    OP_END,
    ...get(dst), OP_END,
  ];
  return new Uint8Array([
    ...WASM_HEADER,
    ...section(1, [1, 0x60, 7, ...Array<number>(7).fill(TYPE_I32), 1, TYPE_I32]),
    ...section(3, [1, 0]),
    ...section(5, [1, 1, 8, 8]),
    ...section(7, [2, ...strBytes("memory"), 2, 0, ...strBytes("encode"), 0, 0]),
    ...section(10, [1, ...uleb(body.length), ...body]),
  ]);
}

if (import.meta.main) {
  const kernels = [
    {
      path: "parse/wasm-simd-bytes.ts",
      wasmPath: "parse/scanner.wasm",
      name: "createWASMScannerBytes",
      bytes: buildScannerModule(),
      constants: `export const WASM_INPUT_OFFSET = ${INPUT_OFFSET};
export const WASM_TAPE_OFFSET = ${TAPE_OFFSET};
export const WASM_NON_ASCII_MAP_OFFSET = ${NON_ASCII_MAP_OFFSET};
export const WASM_CHUNK_SIZE = ${CHUNK_SIZE};
`,
    },
    {
      path: "parallel/wasm-packer-bytes.ts",
      name: "createWASMPackerBytes",
      bytes: buildPackerModule(),
      constants: `export const WASM_POW10_OFFSET = ${POW10_OFFSET};
export const WASM_PACK_PAGES = ${MAX_PAGES};
export const WASM_PACK_MAX_COLS = ${PACK_MAX_COLS};
export const WASM_PACK_STRING_PADDING = ${PACK_STRING_PADDING};
export const WASM_COL_MAP_OFFSET = ${COL_MAP_OFFSET};
export const WASM_COL_MODE_OFFSET = ${COL_MODE_OFFSET};
export const WASM_COL_DATA_PTR_OFFSET = ${COL_DATA_PTR_OFFSET};
export const WASM_COL_OFFS_PTR_OFFSET = ${COL_OFFS_PTR_OFFSET};
export const WASM_COL_STR_END_OFFSET = ${COL_STR_END_OFFSET};
export const WASM_COL_STR_BASE_OFFSET = ${COL_STR_BASE_OFFSET};
export const WASM_SCRATCH_OFFSET = ${SCRATCH_OFFSET};
`,
    },
    {
      path: "wasm-encode-bytes.ts",
      wasmPath: "encoder.wasm",
      name: "createWASMEncodeBytes",
      bytes: buildEncodeModule(),
      constants: "",
    },
  ];

  for (const kernel of kernels) {
    if (!WebAssembly.validate(kernel.bytes)) {
      throw new Error(`Invalid WebAssembly for ${kernel.path}`);
    }
  }
  for (const { path: file, wasmPath, name, bytes, constants } of kernels) {
    const content = `// Auto-generated by scripts/gen-wasm.ts (${bytes.length} bytes). Do not edit manually.
${constants}
export function ${name}() {
  return new Uint8Array([${bytes.join(",")}]);
}
`;
    fs.writeFileSync(path.join(import.meta.dir, "..", "src", file), content, "utf8");
    console.log(`Generated src/${file} (${bytes.length} bytes)`);
    if (wasmPath) {
      fs.writeFileSync(path.join(import.meta.dir, "..", "src", wasmPath), bytes);
      console.log(`Generated src/${wasmPath} (${bytes.length} bytes)`);
    }
  }
}
