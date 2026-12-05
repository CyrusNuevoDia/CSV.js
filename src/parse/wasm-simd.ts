import { parseFloatValidatedBytes, POW10_F64 } from "./cast";
import {
  WASM_CHUNK_SIZE,
  WASM_COL_DATA_PTR_OFFSET,
  WASM_COL_MAP_OFFSET,
  WASM_COL_MODE_OFFSET,
  WASM_COL_OFFS_PTR_OFFSET,
  WASM_COL_STR_BASE_OFFSET,
  WASM_COL_STR_END_OFFSET,
  WASM_COL_STR_POS_OFFSET,
  WASM_INPUT_OFFSET,
  WASM_NON_ASCII_MAP_OFFSET,
  WASM_PACK_MAX_COLS,
  WASM_POW10_OFFSET,
  WASM_SCRATCH_OFFSET,
  WASM_SIMD_BYTES,
  WASM_TAPE_OFFSET,
} from "./wasm-simd-bytes";

export type WASMPackChunkFn = (
  k: number,
  p0: number,
  eventCount: number,
  chunkLen: number,
  inputColCount: number,
  outColCount: number,
  maxRows: number,
  boolBitOffset: number
) => number;

export type WASMPackAllF64Fn = (
  pStart: number,
  chunkLen: number,
  delimCode: number,
  colCount: number,
  maxRows: number
) => number;

export interface WASMSIMDScanner {
  memory: WebAssembly.Memory;
  memoryU8: Uint8Array;
  memoryI32: Int32Array;
  memoryU32: Uint32Array;
  memoryF64: Float64Array;
  headerI32: Int32Array;
  tapeU32: Uint32Array;
  nonAsciiMap: Uint8Array;
  packReady: boolean;
  scan(len: number, delimCode: number): number;
  packChunk: WASMPackChunkFn | null;
  packAllF64: WASMPackAllF64Fn | null;
}

let cachedAttempted = false;
let cachedScanner: WASMSIMDScanner | null = null;

export const WASM_CROSSOVER_BYTES = 8192;
export {
  WASM_CHUNK_SIZE,
  WASM_COL_DATA_PTR_OFFSET,
  WASM_COL_MAP_OFFSET,
  WASM_COL_MODE_OFFSET,
  WASM_COL_OFFS_PTR_OFFSET,
  WASM_COL_STR_BASE_OFFSET,
  WASM_COL_STR_END_OFFSET,
  WASM_COL_STR_POS_OFFSET,
  WASM_INPUT_OFFSET,
  WASM_PACK_MAX_COLS,
  WASM_SCRATCH_OFFSET,
  WASM_TAPE_OFFSET,
};

export function isWASMSIMDLoaded(): boolean {
  return cachedAttempted && cachedScanner !== null;
}

function bindViews(scanner: WASMSIMDScanner): void {
  const buf = scanner.memory.buffer;
  scanner.memoryU8 = new Uint8Array(buf);
  scanner.memoryI32 = new Int32Array(buf);
  scanner.memoryU32 = new Uint32Array(buf);
  scanner.memoryF64 = new Float64Array(buf);
  scanner.headerI32 = new Int32Array(buf, 0, 8);
  scanner.tapeU32 = new Uint32Array(buf, WASM_TAPE_OFFSET, WASM_CHUNK_SIZE);
  scanner.nonAsciiMap = new Uint8Array(buf, WASM_NON_ASCII_MAP_OFFSET, WASM_CHUNK_SIZE >>> 6);
}

/**
 * Ensures the WASM scratch arena (pages 24..48) and POW10 table are ready for `packChunk`.
 */
export function ensureWASMColumnarPacker(): WASMSIMDScanner | null {
  const scanner = getWASMSIMDScanner();
  if (scanner === null || scanner.packChunk === null) return null;
  if (scanner.packReady) return scanner;
  try {
    const curPages = scanner.memory.buffer.byteLength >>> 16;
    if (curPages < 48) {
      scanner.memory.grow(48 - curPages);
      bindViews(scanner);
    }
    new Float64Array(scanner.memory.buffer, WASM_POW10_OFFSET, POW10_F64.length).set(POW10_F64);
    scanner.packReady = true;
    return scanner;
  } catch {
    return null;
  }
}

/**
 * Lazily validates, compiles, and instantiates the WASM SIMD128 kernel.
 * Returns null transparently if WebAssembly SIMD128 is unsupported or blocked by CSP.
 */
export function getWASMSIMDScanner(): WASMSIMDScanner | null {
  if (cachedAttempted) return cachedScanner;
  cachedAttempted = true;

  try {
    if (
      typeof WebAssembly === "undefined" ||
      typeof WebAssembly.validate !== "function" ||
      !WebAssembly.validate(WASM_SIMD_BYTES)
    ) {
      return null;
    }

    const mod = new WebAssembly.Module(WASM_SIMD_BYTES);
    const inst = new WebAssembly.Instance(mod, {
      env: {
        parseF64Slow(fStart: number, fEnd: number): number {
          const val = parseFloatValidatedBytes(
            cachedScanner!.memoryU8,
            WASM_INPUT_OFFSET + fStart,
            WASM_INPUT_OFFSET + fEnd
          );
          return val === undefined ? Number.NaN : val;
        },
      },
    });
    const mem = inst.exports.memory as WebAssembly.Memory | undefined;
    const scanFn = inst.exports.scan as ((len: number, delim: number) => number) | undefined;
    const packFn = inst.exports.packChunk as WASMPackChunkFn | undefined;
    const packAllF64Fn = inst.exports.packAllF64 as WASMPackAllF64Fn | undefined;

    if (!mem || typeof scanFn !== "function") {
      return null;
    }

    const buf = mem.buffer;
    cachedScanner = {
      memory: mem,
      memoryU8: new Uint8Array(buf),
      memoryI32: new Int32Array(buf),
      memoryU32: new Uint32Array(buf),
      memoryF64: new Float64Array(buf),
      headerI32: new Int32Array(buf, 0, 8),
      tapeU32: new Uint32Array(buf, WASM_TAPE_OFFSET, WASM_CHUNK_SIZE),
      nonAsciiMap: new Uint8Array(buf, WASM_NON_ASCII_MAP_OFFSET, WASM_CHUNK_SIZE >>> 6),
      packReady: false,
      scan: scanFn,
      packChunk: typeof packFn === "function" ? packFn : null,
      packAllF64: typeof packAllF64Fn === "function" ? packAllF64Fn : null,
    };
  } catch {
    cachedScanner = null;
  }

  return cachedScanner;
}
