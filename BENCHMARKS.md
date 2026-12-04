# supacsv benchmarks

**`supacsv` is the fastest CSV/TSV parser in JavaScript — up to 25× faster than the rest, crossing 1 GB/s on Bun and holding 60fps in Chrome with zero dependencies.**

These benchmarks compare 8 JavaScript CSV and TSV parsers on speed, memory, and browser frame smoothness across Bun `1.4.5`, Node `v26.14.0`, and Headless Chrome `158`, from `3.8 KB` (150 rows) to `1.65 GB` (10,000,000 rows).

## Overall summary

Each ratio is the geometric mean across all tested workloads using `supacsv` in its default auto mode (string engine under `8 KB`, inline WASM SIMD128 at `8 KB` and above, and `supacsv/client` Web Worker offload at `3 MB` and above in browsers).

```text
Bun 1.4.5
  supacsv
   2.24x faster than d3-dsv
   4.57x faster than PapaParse
   10.65x faster than csv-parser
   11.07x faster than neat-csv
   17.36x faster than @std/csv
   19.73x faster than csv
   25.22x faster than fast-csv

Node v26.14.0
  supacsv
   1.86x faster than d3-dsv
   4.17x faster than PapaParse
   7.71x faster than @std/csv
   7.81x faster than neat-csv
   7.83x faster than csv-parser
   15.87x faster than csv
   19.78x faster than fast-csv

Chrome 158
  supacsv/client
   1.07x faster than d3-dsv
   1.72x faster than PapaParse (main)
   3.06x faster than @std/csv
   4.34x faster than PapaParse (worker)
   6.17x faster than csv
```

## Charts

Top-right is always better: faster with lower memory on Bun and Node (`0 MB` at top), and faster without dropping 60fps UI frames on Chrome (`> 16.7 ms` max rAF stalls the browser and is marked in red).

### Bun `1.4.5`

![CSV parsing: speed vs. peak RSS delta on Bun 1.4.5](assets/speed-vs-ram-bun.svg)

### Node `v26.14.0`

![CSV parsing: speed vs. peak RSS delta on Node v26.14.0](assets/speed-vs-ram-node.svg)

### Chrome `158`

![Browser parsing: speed vs. UI frame stall on Chrome 158](assets/speed-vs-ram-chrome.svg)

## Full results: Bun `1.4.5`

### In-memory parsing (`header: true, cast: false`)

Speed is `mitata` `p50`, with isolated subprocess peak RSS Δ in parentheses.

| Parser | iris.csv (3.8 KB) | titanic.csv (59 KB) | diamonds.csv (2.7 MB) | customers-100k (16.9 MB) | diamonds.tsv (2.4 MB) | customers-100k.tsv (16.7 MB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **supacsv** | **314 MB/s (0.0 MB)** | **407 MB/s (0.9 MB)** | **292 MB/s (30 MB)** | **584 MB/s (79 MB)** | **530 MB/s (24 MB)** | **1436 MB/s (70 MB)** |
| PapaParse | 88.9 MB/s (0.3 MB) | 86.8 MB/s (2.1 MB) | 74.7 MB/s (41 MB) | 222 MB/s (86 MB) | 81.1 MB/s (36 MB) | 223 MB/s (83 MB) |
| d3-dsv | 239 MB/s (0.6 MB) | 208 MB/s (1.2 MB) | 169 MB/s (27 MB) | 330 MB/s (76 MB) | 185 MB/s (26 MB) | 331 MB/s (73 MB) |
| @std/csv | 28.8 MB/s (0.6 MB) | 25.7 MB/s (4.9 MB) | 23.3 MB/s (102 MB) | 32.3 MB/s (214 MB) | 22.4 MB/s (103 MB) | 31.9 MB/s (211 MB) |
| csv-parser | 44.6 MB/s (1.7 MB) | 47.8 MB/s (3.8 MB) | 46.8 MB/s (42 MB) | 72.9 MB/s (120 MB) | 42.9 MB/s (43 MB) | 72.5 MB/s (119 MB) |
| neat-csv | 35.5 MB/s (2.6 MB) | 44.5 MB/s (4.4 MB) | 42.1 MB/s (49 MB) | 69.3 MB/s (122 MB) | 38.8 MB/s (48 MB) | 69.3 MB/s (123 MB) |
| csv | 25.5 MB/s (2.4 MB) | 30.2 MB/s (8.8 MB) | 28.6 MB/s (49 MB) | 35.6 MB/s (115 MB) | 25.5 MB/s (48 MB) | 34.8 MB/s (118 MB) |
| fast-csv | 19.6 MB/s (3.4 MB) | 22.6 MB/s (12 MB) | 16.5 MB/s (78 MB) | 34.4 MB/s (194 MB) | 15.8 MB/s (84 MB) | 34.9 MB/s (196 MB) |

### Streaming `1M` (165 MB) and `10M` (1.65 GB) rows on Bun `1.4.5`

`6` samples (`1` warmup) for `1M` rows and `3` samples (`1` warmup) for `10M` rows, verifying exact row counts on every run.

| Parser | 1M (165 MB) speed | 1M elapsed | 1M peak RSS Δ | 10M (1.65 GB) speed | 10M elapsed | 10M peak RSS Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **supacsv** | **1002.4 MB/s** | **0.16 s** | 59.9 MB | **1043.8 MB/s** | **1.58 s** | 62.1 MB |
| PapaParse | 195.0 MB/s | 0.85 s | 35.4 MB | 203.1 MB/s | 8.13 s | 37.9 MB |
| d3-dsv | 342.4 MB/s | 0.48 s | 343.7 MB | OOM / `ERR_STRING_TOO_LONG` | — | — |
| @std/csv | 72.8 MB/s | 2.27 s | 29.7 MB | 72.7 MB/s | 22.72 s | 29.8 MB |
| csv-parser | 68.1 MB/s | 2.42 s | 28.0 MB | 67.9 MB/s | 24.33 s | 28.6 MB |
| neat-csv | 65.8 MB/s | 2.51 s | 1512.2 MB | OOM (buffers all rows) | — | — |
| csv | 29.4 MB/s | 5.62 s | 28.1 MB | 36.9 MB/s | 44.77 s | 30.4 MB |
| fast-csv | 28.4 MB/s | 5.82 s | 36.4 MB | 26.9 MB/s | 61.46 s | 36.7 MB |

## Full results: Node `v26.14.0`

### In-memory parsing (`header: true, cast: false`)

| Parser | iris.csv (3.8 KB) | titanic.csv (59 KB) | diamonds.csv (2.7 MB) | customers-100k (16.9 MB) | diamonds.tsv (2.4 MB) | customers-100k.tsv (16.7 MB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **supacsv** | **229 MB/s (0.0 MB)** | **250 MB/s (0.5 MB)** | **148 MB/s (30 MB)** | **334 MB/s (103 MB)** | **203 MB/s (26 MB)** | **485 MB/s (101 MB)** |
| PapaParse | 48.9 MB/s (0.1 MB) | 57.9 MB/s (1.1 MB) | 40.0 MB/s (43 MB) | 125 MB/s (121 MB) | 40.7 MB/s (47 MB) | 123 MB/s (132 MB) |
| d3-dsv | 154 MB/s (0.0 MB) | 155 MB/s (0.7 MB) | 99.1 MB/s (42 MB) | 202 MB/s (88 MB) | 106 MB/s (31 MB) | 203 MB/s (85 MB) |
| @std/csv | 35.1 MB/s (0.1 MB) | 36.0 MB/s (5.0 MB) | 28.9 MB/s (89 MB) | 43.7 MB/s (145 MB) | 27.4 MB/s (89 MB) | 43.1 MB/s (147 MB) |
| csv-parser | 33.3 MB/s (0.9 MB) | 36.4 MB/s (3.0 MB) | 31.6 MB/s (45 MB) | 55.1 MB/s (113 MB) | 29.5 MB/s (45 MB) | 54.8 MB/s (113 MB) |
| neat-csv | 26.9 MB/s (0.8 MB) | 34.5 MB/s (3.0 MB) | 30.0 MB/s (49 MB) | 53.6 MB/s (113 MB) | 27.5 MB/s (49 MB) | 53.7 MB/s (113 MB) |
| csv | 14.8 MB/s (0.2 MB) | 17.1 MB/s (3.0 MB) | 15.4 MB/s (50 MB) | 27.8 MB/s (129 MB) | 14.4 MB/s (42 MB) | 28.0 MB/s (128 MB) |
| fast-csv | 13.3 MB/s (0.7 MB) | 14.3 MB/s (9.7 MB) | 13.1 MB/s (98 MB) | 18.2 MB/s (171 MB) | 12.8 MB/s (97 MB) | 19.2 MB/s (170 MB) |

### Streaming `1M` (165 MB) and `10M` (1.65 GB) rows on Node `v26.14.0`

| Parser | 1M (165 MB) speed | 1M elapsed | 1M peak RSS Δ | 10M (1.65 GB) speed | 10M elapsed | 10M peak RSS Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **supacsv** | **640.6 MB/s** | **0.26 s** | 102.1 MB | **648.5 MB/s** | **2.55 s** | 103.0 MB |
| PapaParse | 135.7 MB/s | 1.22 s | 83.3 MB | 131.9 MB/s | 12.52 s | 91.9 MB |
| d3-dsv | 228.6 MB/s | 0.72 s | 504.6 MB | OOM / `ERR_STRING_TOO_LONG` | — | — |
| @std/csv | 69.8 MB/s | 2.37 s | 89.3 MB | 70.3 MB/s | 23.49 s | 92.1 MB |
| csv-parser | 48.8 MB/s | 3.38 s | 11.5 MB | 49.2 MB/s | 33.56 s | 24.7 MB |
| neat-csv | 45.7 MB/s | 3.61 s | 1469.2 MB | OOM (buffers all rows) | — | — |
| csv | 25.7 MB/s | 6.43 s | 25.2 MB | 25.6 MB/s | 64.48 s | 84.1 MB |
| fast-csv | 20.2 MB/s | 8.18 s | 82.7 MB | 21.9 MB/s | 75.25 s | 85.2 MB |

## Full results: Chrome `158` (`supacsv/client`)

Measured in Headless Chrome `158` using [scripts/bench-browser.ts](scripts/bench-browser.ts) with `header: true, cast: false` across all browser-native parsers (`neat-csv`, `csv-parser`, and `fast-csv` depend on Node streams).

`supacsv/client` automatically parses files under `3 MB` inline on the main thread and offloads files `3 MB` and above to a warm Web Worker (marked **`(worker)`** alongside `PapaParse (worker)`). Any `Max rAF` above **`16.7 ms`** drops 60fps frames and stalls the browser UI (marked with `⚠️`).

| Dataset | Parser | Web Worker | Wall (ms) | Max rAF (ms) | Peak JS heap Δ (MB) |
| --- | --- | :---: | ---: | ---: | ---: |
| `iris.csv` (3.8 KB, 150 rows) | **supacsv/client** | No | **0.30** | 16.7 | 0.0 |
| | d3-dsv | No | 0.40 | 16.7 | 0.0 |
| | PapaParse (main) | No | 0.50 | 16.7 | 0.6 |
| | @std/csv | No | 0.80 | 16.7 | 0.3 |
| | csv | No | 1.50 | 16.7 | 0.9 |
| | PapaParse (worker) | Yes | 4.70 | 16.6 | 0.0 |
| `titanic.csv` (59 KB, 891 rows) | **supacsv/client** | No | **1.20** | 16.6 | 0.2 |
| | d3-dsv | No | 1.30 | 16.7 | 0.3 |
| | PapaParse (main) | No | 2.10 | 16.7 | 1.0 |
| | @std/csv | No | 4.00 | 16.7 | 1.8 |
| | PapaParse (worker) | Yes | 6.70 | 16.6 | 0.2 |
| | csv | No | 8.50 | 16.6 | 1.0 |
| `diamonds.csv` (2.6 MB, 53,940 rows) | **supacsv/client** | No | **18.90** | **16.7** | 16.6 |
| | d3-dsv | No | 28.80 | 16.7 | 22.3 |
| | PapaParse (main) | No | 63.30 | ⚠️ 33.3 | 31.0 |
| | @std/csv | No | 78.00 | ⚠️ 50.0 | 25.0 |
| | PapaParse (worker) | Yes | 102.80 | 16.7 | 13.0 |
| | csv | No | 148.80 | ⚠️ 116.7 | 43.0 |
| `airports.csv` (12.2 MB, 86,436 rows) | **supacsv/client (worker)** | **Yes** | 150.60 | **16.7** | 42.4 |
| | d3-dsv | No | 116.20 | ⚠️ 100.0 | 39.0 |
| | PapaParse (main) | No | 236.20 | ⚠️ 216.6 | 66.6 |
| | @std/csv | No | 323.20 | ⚠️ 300.0 | 62.7 |
| | PapaParse (worker) | Yes | 360.40 | ⚠️ 49.9 | 37.0 |
| | csv | No | 565.40 | ⚠️ 550.0 | 51.8 |
| `customers-100k.csv` (16.5 MB, 100k rows) | **supacsv/client (worker)** | **Yes** | 101.90 | **16.7** | **26.3** |
| | d3-dsv | No | 98.90 | ⚠️ 66.7 | 48.4 |
| | PapaParse (main) | No | 125.00 | ⚠️ 99.9 | 56.6 |
| | PapaParse (worker) | Yes | 242.60 | ⚠️ 33.3 | 38.4 |
| | @std/csv | No | 323.80 | ⚠️ 300.0 | 72.9 |
| | csv | No | 725.90 | ⚠️ 700.0 | 335.7 |
| `customers-100k.tsv` (16.4 MB, 100k rows) | **supacsv/client (worker)** | **Yes** | 97.10 | **16.7** | **31.2** |
| | d3-dsv | No | 88.90 | ⚠️ 66.7 | 47.9 |
| | PapaParse (main) | No | 131.60 | ⚠️ 100.1 | 72.1 |
| | PapaParse (worker) | Yes | 238.60 | ⚠️ 50.0 | 38.4 |
| | @std/csv | No | 318.80 | ⚠️ 300.0 | 87.5 |
| | csv | No | 715.90 | ⚠️ 699.9 | 83.7 |

## Reproducing the results

- **Hardware:** Apple M3 Max (`arm64`)
- **Runtimes:** Bun `1.4.5`, Node `v26.14.0`, and Headless Chrome `158`
- **Libraries:** `supacsv` `1.0.0`, `papaparse` `5.5.2`, `d3-dsv` `3.0.1`, `@std/csv` `1.0.6`, `csv` `6.6.4`, `fast-csv` `5.0.8`, `csv-parser` `3.2.1`, and `neat-csv` `7.0.0`

Run all Bun, Node, RAM, streaming, and Chrome benchmarks with one command (datasets download automatically):

```bash
bun install && just benchmark all
```

Or run a single runtime (with an optional filter, e.g. `just benchmark bun tsv`):

```bash
just benchmark bun
just benchmark node
just benchmark chrome
```
