import {
  WASM_CHUNK_SIZE,
  WASM_INPUT_OFFSET,
  WASM_NON_ASCII_MAP_OFFSET,
  WASM_SIMD_BYTES,
  WASM_TAPE_OFFSET,
} from "./wasm-simd-bytes";

export interface WASMSIMDScanner {
  memoryU8: Uint8Array;
  headerI32: Int32Array;
  tapeU32: Uint32Array;
  nonAsciiMap: Uint8Array;
  scan(len: number, delimCode: number): number;
}

let cachedAttempted = false;
let cachedScanner: WASMSIMDScanner | null = null;

export const WASM_CROSSOVER_BYTES = 8192;
export { WASM_CHUNK_SIZE, WASM_INPUT_OFFSET, WASM_TAPE_OFFSET };

export function isWASMSIMDLoaded(): boolean {
  return cachedAttempted && cachedScanner !== null;
}

/**
 * Lazily validates, compiles, and instantiates the <1KB WASM SIMD128 kernel.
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
    const inst = new WebAssembly.Instance(mod);
    const mem = inst.exports.memory as WebAssembly.Memory | undefined;
    const scanFn = inst.exports.scan as ((len: number, delim: number) => number) | undefined;

    if (!mem || typeof scanFn !== "function") {
      return null;
    }

    const buf = mem.buffer;
    cachedScanner = {
      memoryU8: new Uint8Array(buf),
      headerI32: new Int32Array(buf, 0, 4),
      tapeU32: new Uint32Array(buf, WASM_TAPE_OFFSET, WASM_CHUNK_SIZE),
      nonAsciiMap: new Uint8Array(buf, WASM_NON_ASCII_MAP_OFFSET, WASM_CHUNK_SIZE >>> 6),
      scan: scanFn,
    };
  } catch {
    cachedScanner = null;
  }

  return cachedScanner;
}
