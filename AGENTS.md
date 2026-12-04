# AGENTS.md

Operational guide for agents and maintainers working on `supacsv` (formerly `comma-separated-values` / `CSV.js`).

## Quick commands

```bash
just check                           # tsc --noEmit, build dist/, and run bun test
just build                           # tsdown build -> dist/{index.mjs,index.cjs,client.mjs,client-worker.mjs,*.d.mts,*.d.cts}
bun run scripts/gen-wasm.ts          # regenerate src/wasm-simd-bytes.ts (844 B WASM SIMD128 kernel)
bun run scripts/fetch-datasets.ts    # download external CSV/TSV datasets and generate 1M/10M CSVs
just benchmark bun                   # fetch datasets + run mitata & RAM probes on Bun (optional filter, e.g. `just benchmark bun tsv`)
just benchmark node                  # fetch datasets + run mitata & RAM probes on Node
just benchmark chrome                # fetch datasets + run Headless Chrome CDP Web Worker benchmark for ./client
just benchmark all                   # run Bun, Node, and Chrome sequentially
```

Always use the mise-managed runtimes if multiple versions exist on `PATH` (e.g., Bun `1.4.5` and Node `v26.14.0`). Run `just check` after every code change before claiming anything passes.

## Architecture map

- **Public entrypoints**
  - `src/index.ts` — `CSV` class (v3.6.4-compatible instance API) + static/named `parse`, `stream`, `encode`, `forEach`.
  - `src/client.ts` & `src/client-worker.ts` — zero-dep browser subpath (`supacsv/client`). Auto-routes `< 3 MB` inputs inline on the main thread and offloads `>= 3 MB` `File`/`Blob`/`Uint8Array` payloads to a warm singleton module worker with zero-copy `ArrayBuffer` transfer, `AbortSignal`, and 10s idle teardown.
- **Parsing engines**
  - `src/parser-string.ts` — UTF-16 string parser with `indexOf` scanning, dedicated LF/CRLF quoted fast paths, and unrolled JIT row readers.
  - `src/parser-bytes.ts` — `Uint8Array`/`Buffer` parser. Inputs `< WASM_CROSSOVER_BYTES` (`8192` B) skip WASM completely and decode once via `TextDecoder("utf-8")` into `parseString`. Inputs `>= 8 KB` lazily instantiate the WASM SIMD128 kernel (`src/wasm-simd.ts` + `src/wasm-simd-bytes.ts`) with monomorphic fast paths (`parseChunkUnquotedRawASCII`, `parseChunkUnquotedCastASCII`, `parseChunkQuotedRawASCII`, `parseChunkQuotedCastASCII`, `parseChunkGeneral`, `parseChunkAnalytics`) and `parseBytesJS` as the CSP/no-WASM fallback.
  - `src/parser-stream.ts` — sync & async `CSV.stream` over `string`, `Uint8Array`, `Iterable`, `ReadableStream`, and `AsyncIterable` with quote-jumping string splitting and chunk-boundary WASM state handoff.
  - `src/row-builder.ts` — bounded 64-entry cache of compiled monomorphic row builders and whole-chunk/whole-row JIT readers, guarded against `__proto__` pollution and CSP `new Function` restrictions.
  - `src/analytics.ts` — `columns` projection (skips slicing/decoding/casting unrequested columns) and `layout: "columns"` unboxed `Float64Array` columnar collector.
  - `src/cast.ts`, `src/detect.ts`, `src/encoder.ts`, `src/types.ts` — autocasting, quote-aware delimiter/newline detection, RFC 4180 encoder, and shared types.

## Non-negotiable invariants

1. **Zero runtime dependencies:** `src/` must never import third-party runtime packages. All benchmark/test packages stay in `devDependencies`.
2. **Full v3.6.4 backwards compatibility:** Preserve constructor mode detection, `set()` option aliases (`line`, `delimiter`), silent `undefined` on wrong-mode methods, and default autocasting behavior. All 8 test suites in `tests/` (`api`, `spectrum`, `redteam`, `parity`, `stream`, `analytics`, `client`, `dist`) must pass.
3. **Cross-engine parity:** String, WASM SIMD128, JS byte fallback, sync/async `CSV.stream`, and `./client` worker paths must produce byte-for-byte identical outputs (verified by seeded fuzz tests in `tests/parity.test.ts` and `tests/stream.test.ts`).
4. **Never edit `src/wasm-simd-bytes.ts` by hand:** Modify `scripts/gen-wasm.ts` and run `bun run scripts/gen-wasm.ts` to regenerate it.

See [ADR.md](ADR.md) for architectural decisions and rejected optimizations (including why `reuseRow` and categorical string interning are intentionally omitted).

## Performance & engine gotchas

- **Avoid megamorphic hot loops in JSC (Bun):** Keep ASCII quoted/unquoted raw/cast chunk parsers as small, monomorphic functions in `src/parser-bytes.ts` (see ADR-004).
- **Keep `wasmRawReader` quote-safe:** `createWASMUnquotedRawChunkReader` in `src/row-builder.ts` must break on quote events (`lk === 0 || lk === 3`) so it can safely batch quote-free rows inside quoted files.
- **Keep WASM lazy below 8 KB:** `WASM_CROSSOVER_BYTES = 8192` in `src/wasm-simd.ts` ensures small buffers never compile the module or allocate its ~1.3 MB linear memory (see ADR-003).

## Benchmarking & chart workflow

- **Do not run CPU benchmarks in parallel** — run Bun `mitata`, Node `mitata`, `ram-probe.ts`, and `bench-browser.ts` sequentially so runs don't contend for CPU.
- **Competitor quirks in `scripts/run-bench.ts`:**
  - `csv-parser@3.2.1` mutates input `Buffer`s in-place when unescaping `""` — always pass `Buffer.from(input)` copies.
  - `neat-csv@7.0.0` silently drops rows in Bun if given `Readable.from([bytes], { objectMode: false })` — pass `Readable.from([Buffer.from(bytes)])`.
- **RAM probe methodology (`scripts/ram-probe.ts`):** Record `baseMem` after a tiny 2-row init warmup and *before* full-file warmup loops, otherwise V8/JSC retain expanded arenas in `baseMem` and under-report `rssDeltaMB`. Use `--stream --samples 6 --warmups 1` for `1M` and `--samples 3 --warmups 1` for `10M`.
- **Static SVG charts (`scripts/gen-charts.ts`):**
  - Emits `assets/speed-vs-ram-{bun,node}.svg`.
  - Visual rules: single blue diamond (`#2563EB`) for `supacsv` (auto-routes `< 8 KB` to string, `>= 8 KB` to WASM) labeled directly in each panel with no top-right legend; gray dots for all other parsers; inverted linear Y-axis (`Peak RSS Δ (MB) · leaner →`, `0` at top so top-right = faster & leaner).
  - Always rasterize (`qlmanage -t -s 1600`) and visually inspect regenerated SVGs for label collisions before committing.
- **Docs & labels:** Use `supacsv` in summaries and charts (`supacsv (string)` and `supacsv (WASM)` in full tables). Keep `README.md` concise with a single chart (`assets/speed-vs-ram-bun.svg`); put geometric-mean summaries, full tables, and Node/Chrome benchmarks in `BENCHMARKS.md`.
