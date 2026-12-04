# supacsv

**`supacsv` is the fastest CSV/TSV library for JavaScript — up to 24× faster than the rest, crossing 1 GB/s on Bun and holding 60fps in Chrome with zero dependencies.**

Zero dependencies, RFC 4180 CSV/TSV parsing, sync and async streaming, encoding, and inline WebAssembly SIMD128 acceleration for `Uint8Array` and `Buffer` inputs. Runs on Node, Bun, Deno, browsers, and edge runtimes.

## Benchmarks

![CSV parsing: speed vs. peak RSS delta on Bun 1.4.5](assets/speed-vs-ram-bun.svg)

| Mode | Bun `1.4.5` | Node `v26.14.0` | Chrome `158` |
| --- | ---: | ---: | ---: |
| `header: true, cast: false` | **2.2×–24.0×** faster | **2.0×–19.8×** faster | **1.3×–7.3×** faster |
| `header: true, cast: true` | **2.9×–14.1×** faster | **4.5×–15.3×** faster | **1.8×–7.1×** faster |
| `header: false, cast: false` | **1.9×–16.6×** faster | **1.6×–12.3×** faster | **1.2×–5.5×** faster |
| `header: false, cast: true` | **3.1×–9.1×** faster | **3.8×–11.0×** faster | **1.7×–5.9×** faster |
| `encode` (objects) | **3.4×–12.7×** faster | **2.5×–10.5×** faster | **1.7×–5.3×** faster |

See [benchmarks/README.md](benchmarks/README.md) for parsing and encoding charts across Bun `1.4.5`, Node `v26.14.0`, and Headless Chrome `158`, methodology, `nodejs-polars` comparison, raw CSVs ([bun.csv](benchmarks/bun.csv), [node.csv](benchmarks/node.csv), [chrome.csv](benchmarks/chrome.csv)), and reproduction commands.

## Installation

```bash
npm install supacsv
# or
bun add supacsv
```

## Quickstart

```ts
import CSV, { parse, stream, encode, forEach } from "supacsv";
// CommonJS: const CSV = require("supacsv");

// Parse strings, Uint8Array, or Buffer inputs (Uint8Array >= 8 KB auto-loads inline WASM)
const rows = parse("year,age,people\r\n1850,20,1017281\r\n", { header: true });
// -> [{ year: 1850, age: 20, people: 1017281 }]

// Sync streaming over strings, Uint8Array, or sync Iterable chunks (zero Promises)
for (const row of stream(csvText, { header: true })) {
  if (row.age > 30) break;
}

// Async streaming over ReadableStream, Bun.file().stream(), fetch().body, or fs.createReadStream
for await (const row of stream(fileStream, { header: true })) {
  console.log(row);
}

// Callback mode skips per-row Promise/iterator overhead on multi-GB files
await stream(fileStream, { header: true, cast: false }, (row, index) => {
  // process row in O(1) memory
});

// Project specific columns or parse into unboxed TypedArray columns
const subset = parse(csvBytes, { header: true, columns: ["id", "amount"] });
const cols = parse(csvBytes, { header: true, layout: "columns" });
// -> { id: Float64Array, amount: Float64Array, ... }

// Encode arrays or objects
const csvText = encode(rows, { header: true });
```

### Browser Web Worker client (`supacsv/client`)

For browser file uploads and downloads, `supacsv/client` automatically parses files under `3 MB` inline on the main thread and offloads larger inputs to a warm multi-worker `File.slice()` pool. `encode()` accepts arrays, `Iterable`, or `AsyncIterable` of rows, offloads large batches to workers with zero-copy `ArrayBuffer` transfers, and returns a `Blob` (`text/csv` or `text/tab-separated-values`) without dropping 60fps UI frames:

```ts
import { parse, stream, encode, terminateWorker } from "supacsv/client";

const rows = await parse(file, { header: true }); // worker: "auto" (3 MB threshold)

for await (const row of stream(file, { header: true, signal: controller.signal })) {
  // streams 2,000-row batches without blocking 60fps UI frames
}

const blob = await encode(rows, {
  header: true,
  onProgress: ({ completedRows, totalRows, encodedBytes, ratio }) => {
    // smooth 60fps progress updates as workers finish chunks
  },
});
const url = URL.createObjectURL(blob); // ready for <a download="export.csv">
```

## API

```ts
// Static & named helpers
CSV.parse<T = any>(data: string | Uint8Array, options?: CSVOptions): T[] | Record<string, Float64Array | unknown[]>
CSV.stream<T = any>(source: string | Uint8Array | Iterable<Uint8Array | string>, options?: CSVOptions): IterableIterator<T>
CSV.stream<T = any>(source: ReadableStream<Uint8Array | string> | AsyncIterable<Uint8Array | string>, options?: CSVOptions): AsyncIterableIterator<T>
CSV.stream<T = any>(source, optionsOrCallback, callback?): void | Promise<void>
CSV.encode(data: readonly (readonly unknown[] | Record<string, unknown>)[], options?: CSVOptions): string
CSV.forEach<T = any>(data: string | Uint8Array | unknown[], optionsOrCallback, callback?): CSV

// Browser client subpath ("supacsv/client")
parse(input: File | Blob | Uint8Array | string, options?: ClientCSVOptions): Promise<...>
stream(input: File | Blob | Uint8Array | string, options?: ClientCSVOptions, callback?): AsyncIterableIterator<...> | Promise<void>
encode(data: readonly Row[] | CSVColumnarResult | Iterable<Row> | AsyncIterable<Row>, options?: ClientCSVOptions): Promise<Blob>
terminateWorker(): void

// Instance API (v3.6.4 compatible)
const csv = new CSV(data, options?);
csv.isParser() / csv.isEncoder()
csv.set(option, value)
csv.parse(callback?) / csv.encode(callback?) / csv.forEach(callback)
```

### Options

- **`header`** (`boolean | string[]`, default `false`): Use the first row as object keys when parsing, or emit object keys as the header row when encoding. Pass `string[]` to supply explicit column names.
- **`cast`** (`boolean | Array<CastName | Function>`, default `true`): Cast unquoted finite numbers and `true`/`false` booleans automatically while keeping quoted cells and `""` as strings. Pass a per-column array of cast names or functions to customize.
- **`columns`** (`readonly string[]`): Project only the requested columns, skipping slicing, decoding, and casting for all other columns.
- **`layout`** (`"rows" | "columns"`, default `"rows"`): Return `{ [column]: Float64Array | string[] | unknown[] }` with unboxed `Float64Array` storage for numeric columns and zero per-row objects.
- **`skip`** (`number`, default `0`): Skip the first `N` physical rows before parsing headers or data (quote-aware, useful for preamble/metadata rows).
- **`limit`** (`number`): Stop parsing after emitting at most `N` data rows (cancels underlying streams early).
- **`lineDelimiter`** (alias `line`): Quote-aware autodetection when parsing; `"\r\n"` when encoding.
- **`cellDelimiter`** (alias `delimiter`): Quote-aware autodetection (`","`, `";"`, `"\t"`, `"|"`, `"^"`) when parsing; `","` when encoding.
- **`worker`** (`"auto" | boolean | number`, client subpath only, default `"auto"` / `3 MB`): Offload payloads at or above the byte threshold to a warm module Web Worker; pass `false` to force main-thread parsing or `true` to require a worker.

## Development

```bash
just check                  # typecheck, build dist/, and run tests
just build                  # build ESM, CJS, ./client, and .d.ts
just benchmark bun          # fetch datasets + run mitata & RAM probes on Bun
just benchmark node         # fetch datasets + run mitata & RAM probes on Node
just benchmark chrome       # fetch datasets + run Headless Chrome /client benchmark
just benchmark all          # reproduce everything (Bun, Node, and Chrome)
```
