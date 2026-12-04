# supacsv benchmarks

**`supacsv` is the fastest CSV/TSV library for JavaScript — up to 24× faster than the rest, crossing 1 GB/s on Bun and holding 60fps in Chrome with zero dependencies.**

## Summary

Geometric-mean speedup ranges of `supacsv` (auto mode) over every library that supports each mode:

| Mode | Bun `1.4.5` | Node `v26.14.0` | Chrome `158` |
| --- | ---: | ---: | ---: |
| `header: true, cast: false` | **2.2×–24.0×** faster | **2.0×–19.8×** faster | **1.3×–7.3×** faster |
| `header: true, cast: true` | **2.9×–14.1×** faster | **4.5×–15.3×** faster | **1.8×–7.1×** faster |
| `header: false, cast: false` | **1.9×–16.6×** faster | **1.6×–12.3×** faster | **1.2×–5.5×** faster |
| `header: false, cast: true` | **3.1×–9.1×** faster | **3.8×–11.0×** faster | **1.7×–5.9×** faster |
| `encode` (objects) | **3.4×–12.7×** faster | **2.5×–10.5×** faster | **1.7×–5.3×** faster |

## Charts

### Parsing — Bun

![CSV parsing: speed vs. peak RSS delta on Bun](../assets/speed-vs-ram-bun.svg)

### Encoding — Bun

![CSV encoding: speed vs. peak RSS delta on Bun](../assets/encode-speed-vs-ram-bun.svg)

### Parsing — Node `v26.14.0`

![CSV parsing: speed vs. peak RSS delta on Node v26.14.0](../assets/speed-vs-ram-node.svg)

### Encoding — Node `v26.14.0`

![CSV encoding: speed vs. peak RSS delta on Node v26.14.0](../assets/encode-speed-vs-ram-node.svg)

### Browser parsing — Chrome `158`

![Browser parsing: speed vs. UI frame stall on Chrome 158](../assets/speed-vs-ram-chrome.svg)

### Browser encoding — Chrome `158`

![Browser encoding: speed vs. UI frame stall on Chrome 158](../assets/encode-speed-vs-ram-chrome.svg)

## Methodology

- **Auto-routing:** `supacsv` automatically uses its UTF-16 string engine under `8 KB`, inline WebAssembly SIMD128 at `8 KB` and above, and a multi-worker `File.slice()` Web Worker pool at `3 MB` and above in `supacsv/client` (no `SharedArrayBuffer` or COOP/COEP headers required).
- **Throughput & memory:** In-memory speeds are `mitata` `p50` medians. Peak RSS Δ is measured in isolated subprocesses (one per dataset and library) after a 2-row init warmup and before full-file execution so V8/JSC arena retention cannot skew later measurements. Streaming (`1M` and `10M` rows) runs sequentially with adaptive sample counts.
- **Browser measurements:** Headless Chrome `158` via CDP with `--enable-precise-memory-info --js-flags=--expose-gc`, recording median wall time, worst-case `requestAnimationFrame` delta (`> 16.7 ms` drops 60fps frames), and peak JS heap Δ across `File` inputs.
- **Note on `nodejs-polars`:** The default comparison uses `pl.readCSV().toObject()` — the fastest way to materialize parsed data into plain JavaScript values. If your entire pipeline stays inside native Rust Polars `DataFrame` expressions without crossing N-API into JS, `pl.readCSV()` alone is super fast on multi-megabyte files across all 16 cores (`1,754 MB/s` on `diamonds.csv`, `2,668 MB/s` on `customers-100k.csv`, `4,874 MB/s` on `customers-1M.csv`). Crossing into JavaScript pays N-API serialization cost and holds both Rust buffers and JS values in memory (`toRecords()` drops to `15–49 MB/s`).
- **Environment:** Apple M3 Max (`arm64`) · Bun `1.4.5`, Node `v26.14.0`, Headless Chrome `158` · `supacsv` `1.0.0`, `papaparse` `5.5.2`, `d3-dsv` `3.0.1`, `@std/csv` `1.0.6`, `csv` `6.6.4`, `fast-csv` `5.0.8`, `csv-parser` `3.2.1`, `neat-csv` `7.0.0`, and `nodejs-polars` `0.26.2`.

## Reproducing the results

Run benchmarks with `just` (datasets download automatically; defaults to `supacsv` only, pass `--lib '*'` for all libraries):

```bash
bun install
just benchmark bun                                    # supacsv only
just benchmark bun --lib supacsv,d3-dsv,nodejs-polars # compare specific libraries
just benchmark chrome --lib '*'                       # all browser libraries
just benchmark all --lib '*'                          # full Bun + Node + Chrome suite
```

## Raw results

These benchmarks compare 9 CSV and TSV libraries (including native Rust bindings `nodejs-polars`) across parsing (`cast: true` and `cast: false`, `header: true` and `header: false`), encoding/stringifying, peak RSS memory, and browser UI frame smoothness on Bun `1.4.5`, Node `v26.14.0`, and Headless Chrome `158`, from `3.8 KB` (150 rows) to `1.65 GB` (10,000,000 rows).

Full raw results are published as CSVs right in this directory:

- [bun.csv](bun.csv) — `header: true/false` × `cast: true/false`, encode, 1M & 10M streaming
- [node.csv](node.csv) — `header: true/false` × `cast: true/false`, encode, 1M & 10M streaming
- [chrome.csv](chrome.csv) — `header: true/false` × `cast: true/false` parsing and `encode` to `Blob` (wall time, max rAF, peak JS heap Δ, Web Worker status)
