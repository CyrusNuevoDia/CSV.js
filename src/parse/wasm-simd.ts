import {
  createWASMScannerBytes,
  WASM_CHUNK_SIZE,
  WASM_INPUT_OFFSET,
  WASM_NON_ASCII_MAP_OFFSET,
  WASM_TAPE_OFFSET,
} from "./wasm-simd-bytes";
import { STATIC_SCANNER_MODULE, STATIC_WASM_SCANNER } from "./wasm-scanner-module";

export interface WASMSIMDScanner {
  memory: WebAssembly.Memory;
  memoryU8: Uint8Array;
  memoryI32: Int32Array;
  memoryU32: Uint32Array;
  memoryF64: Float64Array;
  headerI32: Int32Array;
  tapeU32: Uint32Array;
  nonAsciiMap: Uint8Array;
  scan(len: number, delimCode: number): number;
  castTags(eventCount: number): void;
}

let cachedAttempted = false;
let cachedScanner: WASMSIMDScanner | null = null;

export const WASM_CROSSOVER_BYTES = 8192;
export { WASM_CHUNK_SIZE, WASM_INPUT_OFFSET, WASM_TAPE_OFFSET };

export function isWASMSIMDLoaded(): boolean {
  return cachedAttempted && cachedScanner !== null;
}

/** Refresh views when the parallel packer expands the shared WASM memory. */
export function growWASMScannerMemory(scanner: WASMSIMDScanner, delta: number): void {
  scanner.memory.grow(delta);
  const buf = scanner.memory.buffer;
  scanner.memoryU8 = new Uint8Array(buf);
  scanner.memoryI32 = new Int32Array(buf);
  scanner.memoryU32 = new Uint32Array(buf);
  scanner.memoryF64 = new Float64Array(buf);
  scanner.headerI32 = new Int32Array(buf, 0, 8);
  scanner.tapeU32 = new Uint32Array(buf, WASM_TAPE_OFFSET, WASM_CHUNK_SIZE);
  scanner.nonAsciiMap = new Uint8Array(buf, WASM_NON_ASCII_MAP_OFFSET, WASM_CHUNK_SIZE >>> 6);
}

let compiledModule: WebAssembly.Module | null | undefined;

// A short limited parse must choose its fallback without probing CSP by compiling.
export function isWASMSIMDKnownUnavailable(): boolean {
  if (cachedAttempted) return cachedScanner === null;
  if (STATIC_WASM_SCANNER) return typeof globalThis.WebAssembly?.Instance !== "function";
  return compiledModule === null || typeof globalThis.WebAssembly?.Instance !== "function" ||
    (compiledModule === undefined && typeof globalThis.WebAssembly?.Module !== "function");
}

export function getCompiledScannerModule(): WebAssembly.Module | null {
  if (STATIC_WASM_SCANNER) return STATIC_SCANNER_MODULE;
  if (compiledModule !== undefined) return compiledModule;
  try {
    compiledModule = new WebAssembly.Module(createWASMScannerBytes());
  } catch {
    compiledModule = null;
  }
  return compiledModule;
}

/**
 * Lazily validates, compiles, and instantiates the WASM SIMD128 kernel.
 * Returns null transparently if WebAssembly SIMD128 is unsupported or blocked by CSP.
 */
export function getWASMSIMDScanner(module?: WebAssembly.Module): WASMSIMDScanner | null {
  if (cachedAttempted) return cachedScanner;
  cachedAttempted = true;

  try {
    const mod = module ?? getCompiledScannerModule();
    if (mod === null) return null;
    const inst = new WebAssembly.Instance(mod);
    const mem = inst.exports.memory as WebAssembly.Memory | undefined;
    const scanFn = inst.exports.scan as ((len: number, delim: number) => number) | undefined;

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
      scan: scanFn,
      castTags: inst.exports.castTags as WASMSIMDScanner["castTags"],
    };
  } catch {
    cachedScanner = null;
  }

  return cachedScanner;
}
