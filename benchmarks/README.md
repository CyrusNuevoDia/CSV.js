# supacsv benchmarks

**`supacsv` is the fastest CSV/TSV library for JavaScript — up to 27× faster than the rest, crossing 1.2 GB/s on Bun and holding 60fps in Chrome with zero dependencies.**

## Summary

Geometric-mean speedup ranges of `supacsv` over every library across all modes (objects & arrays, raw strings & autocast):

| Operation | Bun `1.4.5` | Node `v26.14.0` | Chrome `158` |
| --- | ---: | ---: | ---: |
| Parsing | **3.4×–27.2×** faster | **2.4×–17.8×** faster | **2.1×–10.3×** faster |
| Streaming | **3.3×–47.0×** faster | **4.9×–41.2×** faster | **4.3×–20.1×** faster |
| Encoding | **5.0×–19.0×** faster | **3.5×–14.7×** faster | **2.4×–7.3×** faster |

## Charts

### Parsing — Bun

![](../assets/speed-vs-ram-bun.svg)

### Encoding — Bun

![](../assets/encode-speed-vs-ram-bun.svg)

### Parsing — Node `v26.14.0`

![](../assets/speed-vs-ram-node.svg)

### Encoding — Node `v26.14.0`

![](../assets/encode-speed-vs-ram-node.svg)

### Browser parsing — Chrome `158`

![](../assets/speed-vs-ram-chrome.svg)

### Browser encoding — Chrome `158`

![](../assets/encode-speed-vs-ram-chrome.svg)

## Methodology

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

These benchmarks compare 9 CSV and TSV libraries (including native Rust bindings `nodejs-polars`) across parsing (objects and arrays, raw strings and autocast), encoding/stringifying, peak RSS memory, and browser UI frame smoothness on Bun `1.4.5`, Node `v26.14.0`, and Headless Chrome `158`, from `3.8 KB` (150 rows) to `1.65 GB` (10,000,000 rows).

Full raw results are published as CSVs right in this directory:

- [bun.csv](bun.csv) — objects & arrays × strings & autocast, encode, 1M & 10M streaming
- [node.csv](node.csv) — objects & arrays × strings & autocast, encode, 1M & 10M streaming
- [chrome.csv](chrome.csv) — objects & arrays × strings & autocast parsing and `encode` to `Blob` (wall time, max rAF, peak JS heap Δ, Web Worker status)
