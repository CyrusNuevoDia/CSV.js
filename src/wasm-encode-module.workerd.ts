import encodeModule from "./encoder.wasm";

export const STATIC_WASM_ENCODE = true;
export const STATIC_ENCODE_MODULE: WebAssembly.Module | null = encodeModule;
