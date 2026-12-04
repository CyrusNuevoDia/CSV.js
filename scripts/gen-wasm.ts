/**
 * Generates the inline WebAssembly SIMD128 structural scanner module bytes and
 * writes `src/parse/wasm-simd-bytes.ts` (zero external WABT/Rust dependencies).
 *
 * Linear memory layout (shared 24 pages = 1.5 MiB):
 * - Byte 0 (i32): hasNonAscii (0 or non-zero bitmask if any byte >= 0x80)
 * - Byte 4 (i32): hasQuotes   (0 or non-zero bitmask if any '"' appeared)
 * - Byte 64..262207: input chunk buffer (256 KiB)
 * - Byte 262208..1310847: structural tape Uint32Array (up to 262,144 events + 64B tail padding)
 *   Each u32 event = (pos << 2) | kind:
 *     0 = delim, 1 = '\n', 2 = '\r', 3 = '"'
 * - Byte 1310848..1314943: one non-ASCII flag per 64-byte input block
 * - Byte 1314944..1315199: structural kind lookup indexed by byte
 *
 * Exported function:
 *   scan(len: i32, delim: i32) -> eventCount: i32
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
const OP_LOCAL_GET = 0x20;
const OP_LOCAL_SET = 0x21;
const OP_LOCAL_TEE = 0x22;
const OP_I32_LOAD8_U = 0x2d;
const OP_I32_STORE = 0x36;
const OP_I32_STORE8 = 0x3a;
const OP_I32_CONST = 0x41;
const OP_I64_CONST = 0x42;
const OP_I32_EQ = 0x46;
const OP_I32_NE = 0x47;
const OP_I32_GE_U = 0x4e;
const OP_I64_NE = 0x52;
const OP_I32_CTZ = 0x68;
const OP_I32_ADD = 0x6a;
const OP_I32_SUB = 0x6b;
const OP_I32_AND = 0x71;
const OP_I32_OR = 0x72;
const OP_I32_SHL = 0x74;
const OP_I32_SHR_U = 0x76;
const OP_I64_CTZ = 0x7a;
const OP_I64_POPCNT = 0x7b;
const OP_I64_SUB = 0x7d;
const OP_I64_AND = 0x83;
const OP_I64_OR = 0x84;
const OP_I64_SHL = 0x86;
const OP_I32_WRAP_I64 = 0xa7;
const OP_I64_EXTEND_I32_U = 0xad;

const SIMD = 0xfd;
const V128_LOAD = 0x00;
const I8X16_SPLAT = 0x0f;
const I8X16_EQ = 0x23;
const V128_OR = 0x50;
const I8X16_BITMASK = 0x64;

const TYPE_I32 = 0x7f;
const TYPE_I64 = 0x7e;
const TYPE_V128 = 0x7b;
const VOID = 0x40;

export const INPUT_OFFSET = 64;
export const TAPE_OFFSET = 262208;
export const CHUNK_SIZE = 262144;
export const NON_ASCII_MAP_OFFSET = TAPE_OFFSET + CHUNK_SIZE * 4 + 64;
const KIND_OFFSET = NON_ASCII_MAP_OFFSET + (CHUNK_SIZE >>> 6);

export function buildWasmModule(): Uint8Array {
  // Params:
  //   0: len (i32)
  //   1: delim (i32)
  // Locals (i32):
  //   2: i
  //   3: outPtr
  //   4: simdEnd64 / simdEnd16
  //   5: m32
  //   6: bit
  //   7: pos
  //   8: kind
  //   9: scalarHasQuote
  //  10: scalarNonAscii
  //  11: b
  // Locals (i64):
  //  12: m64
  // Locals (v128):
  //  13: vQuote
  //  14: vDelim
  //  15: vLf
  //  16: vCr
  //  17: vAccOr
  //  18: vQuoteAcc
  //  19: c0
  //  20: c1
  //  21: c2
  //  22: c3
  //  23: q0
  //  24: q1
  //  25: q2
  //  26: q3

  const code: number[] = [];
  const push = (...xs: number[]) => code.push(...xs);
  const i32Const = (n: number) => push(OP_I32_CONST, ...sleb(n));
  const i64Const = (n: number) => push(OP_I64_CONST, ...sleb(n));
  const localGet = (idx: number) => push(OP_LOCAL_GET, ...uleb(idx));
  const localSet = (idx: number) => push(OP_LOCAL_SET, ...uleb(idx));
  const localTee = (idx: number) => push(OP_LOCAL_TEE, ...uleb(idx));

  // Only structural bytes reach the event loop. Ordinary delimiters already map
  // to zero. Reset CR and LF before applying the caller's delimiter and quote precedence.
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

  // Initialize splat vectors & pointers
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

  // simdEnd64 = len & ~63
  localGet(0);
  i32Const(-64);
  push(OP_I32_AND);
  localSet(4);

  // 4x16 (64-byte) unrolled SIMD loop: while (i < simdEnd64)
  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(2);
  localGet(4);
  push(OP_I32_GE_U, OP_BR_IF, 1);

  // Load 4x16 bytes using memarg offsets 64, 80, 96, 112
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET));
  localSet(19); // c0
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 16));
  localSet(20); // c1
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 32));
  localSet(21); // c2
  localGet(2);
  push(SIMD, V128_LOAD, 0x00, ...uleb(INPUT_OFFSET + 48));
  localSet(22); // c3

  // vAccOr |= (c0 | c1) | (c2 | c3); populate nonAsciiMap lazily at chunk end only when non-ASCII exists.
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

  // q0..q3 = c0..c3 == vQuote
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

  // vQuoteAcc |= (q0 | q1) | (q2 | q3)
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

  // Pack 4x 16-bit structural bitmasks into m64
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
    localTee(7); // pos = i + bit

    // b = load8_u(INPUT_OFFSET + pos)
    push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
    localSet(11);

    // store((pos << 2) | kind)
    localGet(ptrLocal);
    localGet(7);
    i32Const(2);
    push(OP_I32_SHL);
    emitKind();
    push(OP_I32_OR);
    push(OP_I32_STORE, 0x02, ...uleb(byteOffset));

    // m64 &= (m64 - 1)
    localGet(12);
    localGet(12);
    i64Const(1);
    push(OP_I64_SUB, OP_I64_AND);
    localSet(12);
  };

  // Extract 8 events branchlessly per block (covering normal CSV/TSV 64B blocks
  // without branch-predictor misses on variable loop exit), then drain any >8 tail.
  localTee(12); // m64
  i64Const(0);
  push(OP_I64_NE);
  push(OP_IF, VOID);

  localGet(12);
  push(OP_I64_POPCNT, OP_I32_WRAP_I64);
  localSet(5); // cnt = popcnt(m64)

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
  localSet(6); // p = outPtr + 32
  push(OP_LOOP, VOID);
  emitTapeAt(6, 0);
  localGet(6);
  i32Const(4);
  push(OP_I32_ADD);
  localSet(6);
  localGet(12);
  i64Const(0);
  push(OP_I64_NE, OP_BR_IF, 0);
  push(OP_END); // end tail >8 loop
  push(OP_END); // end if >8

  // outPtr += cnt << 2
  localGet(3);
  localGet(5);
  i32Const(2);
  push(OP_I32_SHL, OP_I32_ADD);
  localSet(3);

  push(OP_END); // end if m64 != 0

  // i += 64
  localGet(2);
  i32Const(64);
  push(OP_I32_ADD);
  localSet(2);
  push(OP_BR, 0);
  push(OP_END); // end 64B loop
  push(OP_END); // end 64B block

  // 16-byte SIMD loop for remaining <64 bytes: while (i < (len & ~15))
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

  // Track non-ASCII in tail <64B block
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

  push(OP_END); // end inner loop
  push(OP_END); // end if m32 != 0

  localGet(2);
  i32Const(16);
  push(OP_I32_ADD);
  localSet(2);
  push(OP_BR, 0);
  push(OP_END); // end 16B loop
  push(OP_END); // end 16B block

  // Scalar tail loop: while (i < len)
  push(OP_BLOCK, VOID);
  push(OP_LOOP, VOID);
  localGet(2);
  localGet(0);
  push(OP_I32_GE_U, OP_BR_IF, 1);

  localGet(2);
  push(OP_I32_LOAD8_U, 0x00, ...uleb(INPUT_OFFSET));
  localTee(11); // b

  // scalarNonAscii |= (b & 0x80)
  i32Const(128);
  push(OP_I32_AND);
  localGet(10);
  push(OP_I32_OR);
  localSet(10);

  // Check structural byte
  localGet(11);
  i32Const(34);
  push(OP_I32_EQ);
  push(OP_IF, VOID);
  i32Const(1);
  localSet(9); // scalarHasQuote = 1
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
  push(OP_END); // end tail loop
  push(OP_END); // end tail block

  // Store tail block non-ASCII flag if (len & 63) !== 0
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

  // Store hasNonAscii at offset 0: bitmask(vAccOr) | scalarNonAscii
  localGet(17);
  push(SIMD, I8X16_BITMASK);
  localGet(10);
  push(OP_I32_OR);
  localSet(5); // hasNonAscii

  i32Const(0);
  localGet(5);
  push(OP_I32_STORE, 0x02, 0x00);

  // Populate nonAsciiMap[0 .. (len >>> 6) - 1] only on chunks that actually contain non-ASCII bytes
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

  // Store hasQuotes at offset 4: bitmask(vQuoteAcc) | scalarHasQuote
  i32Const(4);
  localGet(18);
  push(SIMD, I8X16_BITMASK);
  localGet(9);
  push(OP_I32_OR);
  push(OP_I32_STORE, 0x02, 0x00);

  // Return eventCount = (outPtr - TAPE_OFFSET) >>> 2
  localGet(3);
  i32Const(TAPE_OFFSET);
  push(OP_I32_SUB);
  i32Const(2);
  push(OP_I32_SHR_U);

  push(OP_END); // end func

  // Function body with local declarations
  const funcBody = [
    ...uleb(3), // 3 local groups
    ...uleb(10),
    TYPE_I32,
    ...uleb(1),
    TYPE_I64,
    ...uleb(15),
    TYPE_V128,
    ...code,
  ];

  // Assemble WASM binary
  const typeSection = section(1, [
    ...uleb(1), // 1 type
    0x60,
    ...uleb(2),
    TYPE_I32,
    TYPE_I32,
    ...uleb(1),
    TYPE_I32,
  ]);
  const funcSection = section(3, [...uleb(1), ...uleb(0)]);
  // Memory: 24 pages initial (1.5 MiB)
  const memSection = section(5, [...uleb(1), 0x00, ...uleb(24)]);
  const exportSection = section(7, [
    ...uleb(2),
    ...strBytes("memory"),
    0x02,
    ...uleb(0),
    ...strBytes("scan"),
    0x00,
    ...uleb(0),
  ]);
  const codeSection = section(10, [...uleb(1), ...uleb(funcBody.length), ...funcBody]);

  return new Uint8Array([
    0x00, 0x61, 0x73, 0x6d, // magic
    0x01, 0x00, 0x00, 0x00, // version
    ...typeSection,
    ...funcSection,
    ...memSection,
    ...exportSection,
    ...codeSection,
  ]);
}

if (import.meta.main) {
  const bytes = buildWasmModule();
  const valid = WebAssembly.validate(bytes);
  if (!valid) {
    throw new Error("Generated WASM failed WebAssembly.validate!");
  }
  const outPath = path.join(import.meta.dir, "..", "src", "wasm-simd-bytes.ts");
  const hexArray = Array.from(bytes, (b) => b.toString()).join(",");
  const content = `// Auto-generated by scripts/gen-wasm.ts (${bytes.length} bytes). Do not edit manually.
export const WASM_INPUT_OFFSET = ${INPUT_OFFSET};
export const WASM_TAPE_OFFSET = ${TAPE_OFFSET};
export const WASM_NON_ASCII_MAP_OFFSET = ${NON_ASCII_MAP_OFFSET};
export const WASM_CHUNK_SIZE = ${CHUNK_SIZE};
export const WASM_SIMD_BYTES = new Uint8Array([${hexArray}]);
`;
  fs.writeFileSync(outPath, content, "utf8");
  console.log(`Wrote ${outPath} (${bytes.length} bytes, valid=${valid})`);
}
