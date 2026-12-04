---
"supacsv": major
---

Initial `1.0.0` release of `supacsv` (the zero-dependency TypeScript successor to `CSV.js`):

- 100% API-compatible with `CSV.js` v3.6.4 (`new CSV()`, `parse`, `encode`, `forEach`).
- Inline 844-byte WebAssembly SIMD128 acceleration for `Uint8Array` and `Buffer` inputs (`>= 8 KB` auto-crossover, with pure-TS fallback).
- Sync and async `CSV.stream` over `string`, `Uint8Array`, `Iterable`, `ReadableStream`, and `AsyncIterable` with bounded memory on multi-GB files.
- Column projection (`columns`) and unboxed columnar output (`layout: "columns"` with `Float64Array`).
- Zero-dependency browser Web Worker client (`supacsv/client`) with automatic `3 MB` worker offload and zero-copy `ArrayBuffer` transfer.
