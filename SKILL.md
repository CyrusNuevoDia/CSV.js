---
name: supacsv
description: Parse, stream, and encode RFC 4180 CSV and TSV data with supacsv across Node, Bun, Deno, browsers, and edge runtimes. Use when choosing a supacsv subpath, configuring parse or stringify options, streaming large files, parsing into columnar TypedArray buffers, or offloading browser and multi-core worker workloads.
---

# supacsv

Use `supacsv` for zero-dependency CSV and TSV parsing, streaming, and encoding in JavaScript and TypeScript. Every entrypoint exports pure functions with `"sideEffects": false` so bundlers drop unused code.

## Choose an entrypoint

Pick the narrowest subpath that matches your runtime and workload:

| Entrypoint | Use case | Execution |
| --- | --- | --- |
| `supacsv` | General parsing, stringifying, byte encoding, and sync or async streaming | Sync (`parse`, `stringify`, `bytes`) and sync or async (`stream`) |
| `supacsv/parse` | Parsing only (`parse`, `parseBytes`, `parseString`, `detectDelimiter`, `detectNewline`) | Sync |
| `supacsv/stringify` | String encoding only (`stringify`) | Sync |
| `supacsv/bytes` | UTF-8 `Uint8Array` encoding only (`bytes`) | Sync |
| `supacsv/stream` | Streaming `parse`, `stringify`, and `bytes` only | Sync or async |
| `supacsv/client` | Browser `File` and `Blob` parsing and encoding without dropping 60fps frames | Async (`Promise` and `AsyncIterable`) |
| `supacsv/parallel` | Multi-core columnar parsing (`layout: "columns"`) and parallel byte encoding | Async; resolves to `supacsv/parallel/threads` in Node and Bun and `supacsv/parallel/web` in browsers |

## Parse data

Pass a `string`, `Uint8Array`, or `Buffer` to `parse()`. If you already have raw bytes, pass the `Uint8Array` or `Buffer` directly instead of decoding it to a string first — `supacsv` routes buffers of 8 KB or larger through its inline WebAssembly SIMD128 scanner.

```ts
import * as CSV from "supacsv";

// Defaults: header: true, cast: true, quote-aware delimiter and newline detection
const rows = CSV.parse(csvBytes);

// Return string[][] without headers or type casting
const matrix = CSV.parse(csvText, { header: false, cast: false });

// Project specific columns and parse into column-typed arrays
const cols = CSV.parse(csvBytes, {
  columns: ["id", "price", "region"],
  layout: "columns",
});
// cols.id -> Float64Array, cols.price -> Float64Array, cols.region -> string[]
```

### Parse options and defaults

- `header` (`boolean | string[]`, default `true`): Uses the first row as object keys. Pass `false` for array rows, or pass a `string[]` to assign column names to headerless input.
- `cast` (`boolean | Array<CastName | Function>`, default `true`): Casts unquoted finite numbers and `true` or `false` booleans while keeping quoted fields and empty strings as strings. Numbers outside `Number.MAX_SAFE_INTEGER` remain strings.
- `delimiter` (`string`): Autodetects `,`, `;`, `\t`, `|`, and `^` outside quotes when omitted.
- `newline` (`string`): Autodetects `\r\n`, `\n`, and `\r` outside quotes when omitted.
- `columns` (`string[]`): Parses only the named columns and skips decoding unrequested fields.
- `layout` (`"rows" | "columns"`, default `"rows"`): When set to `"columns"`, returns column-typed vectors — `Float64Array` for numeric columns, `boolean[]` for boolean columns, and `string[]` for string and mixed columns. In `supacsv/parallel` and `supacsv/client`, pass `packed: true` to keep strings as `StringColumn` and booleans as bit-packed `BooleanColumn` without materializing JS arrays.
- `skip` (`number`) and `limit` (`number`): Skip leading data rows and stop after the requested row count.

## Stream large files

If a file does not fit comfortably in memory, use `stream.parse()`. Pass a callback instead of `for await` when throughput matters on multi-gigabyte inputs — callback mode avoids per-row `Promise` and iterator allocations.

```ts
import { stream } from "supacsv";

// Sync iterator over a string, Uint8Array, or sync Iterable
for (const row of stream.parse(csvText)) {
  if (row.amount > 1000) break;
}

// Callback mode over a ReadableStream, fetch().body, or fs.createReadStream
await stream.parse(fileStream, { cast: false }, (row, index) => {
  processRow(row, index);
});
```

## Encode to strings or UTF-8 bytes

Use `stringify()` for text output, `bytes()` for a single `Uint8Array`, and `stream.stringify()` or `stream.bytes()` for chunked output.

```ts
import { bytes, stream, stringify } from "supacsv";

// Defaults: header: true for object and columnar inputs, false for arrays
// delimiter: ",", newline: "\r\n"
const text = stringify(rows);
const utf8 = bytes(rows, { newline: "\n" });

for (const chunk of stream.bytes(rows)) {
  writer.write(chunk);
}
```

## Parse and encode in browsers with `supacsv/client`

Use `supacsv/client` for browser uploads and downloads. If an input is smaller than 3 MB, `supacsv/client` parses it inline on the main thread. If an input is 3 MB or larger, `supacsv/client` splits the `File` or `Blob` across a warm Web Worker pool with `File.slice()` and shuts the workers down after 10 seconds of inactivity.

```ts
import * as CSV from "supacsv/client";

const rows = await CSV.parse(file);

for await (const row of CSV.stream.parse(file, { signal: controller.signal })) {
  renderRow(row);
}

// Stream zero-copy Uint8Array chunks from workers into a download Blob
const chunks = await Array.fromAsync(
  CSV.stream.bytes(rows, {
    onProgress: ({ ratio }) => updateBar(ratio ?? 0),
  })
);
const blob = new Blob(chunks, { type: "text/csv;charset=utf-8" });
```

Pass `worker: false` to force main-thread execution, `worker: true` to require a worker, or `terminateWorker()` to release the worker pool immediately.

## Parse multi-megabyte files across CPU cores with `supacsv/parallel`

If you need multi-core columnar parsing on Node or Bun, import `supacsv/parallel` (or `supacsv/parallel/threads` explicitly). Pass a file path, `URL`, `SharedArrayBuffer`, or `Uint8Array` with `layout: "columns"`. Inputs of 2 MB or larger split across a warm worker thread pool. By default (`packed: false`), columnar results materialize `Float64Array`, `boolean[]`, and `string[]`. Pass `packed: true` to return zero-copy `StringColumn` (packed UTF-8 bytes + offsets) and bit-packed `BooleanColumn` (1 bit per row) instances for maximum throughput and minimal memory.

```ts
import {
  BooleanColumn,
  parse,
  StringColumn,
  terminateWorkers,
} from "supacsv/parallel";

const cols = await parse("/data/events.csv", {
  layout: "columns",
  packed: true, // default false returns string[] and boolean[]
});

const region = cols.region as StringColumn;
const first = region.get(0);       // decodes a single cell on demand
const raw = region.getBytes(0);    // zero-copy Uint8Array view
const all = region.toArray();      // materializes string[]

const active = cols.active as BooleanColumn;
const isFirstActive = active.get(0); // reads 1 bit without materializing boolean[]
const flags = active.toArray();      // materializes boolean[]

await terminateWorkers();          // optional; idle workers unref and exit automatically
```

## Common pitfalls

- **Do not use `new CSV()` or `CSV.blobify()`.** `supacsv` exports pure functions only. Build a `Blob` from `stream.bytes()` chunks instead.
- **Do not pass `cellDelimiter` or `lineDelimiter`.** Use `delimiter` and `newline`.
- **Do not decode `Uint8Array` or `Buffer` to a string before calling `parse()`.** Passing bytes directly activates the WASM SIMD128 scanner at 8 KB and avoids an upfront UTF-16 copy.
- **Do not pass custom `cast` functions when `worker: true`.** Functions cannot cross `postMessage`. Use built-in cast names or run inline with `worker: false`.
