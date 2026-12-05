import scannerModule from "./scanner.wasm";

export const STATIC_WASM_SCANNER = true;
export const STATIC_SCANNER_MODULE: WebAssembly.Module | null = scannerModule;
