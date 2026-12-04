import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parse as denoParse } from "@std/csv";
import { parse as csvSyncParse } from "csv/sync";
import * as d3 from "d3-dsv";
import { do_not_optimize, measure } from "mitata";
import pl from "nodejs-polars";
import Papa from "papaparse";
import type CSVType from "../src/index";

const benchDir = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(benchDir, "..");
const DATASETS_DIR = path.join(benchDir, "datasets");
const BENCH_DIR = path.join(ROOT, "benchmarks");
fs.mkdirSync(BENCH_DIR, { recursive: true });

const distEntry = new URL("../dist/index.mjs", import.meta.url).href;
const { default: CSV } = (await import(distEntry)) as { default: typeof CSVType };

const rt = process.argv[2] as "bun" | "node" | "chrome";
const dataDirIdx = process.argv.indexOf("--data-dir");
const DATA = dataDirIdx !== -1 && process.argv[dataDirIdx + 1] ? process.argv[dataDirIdx + 1]! : "/tmp/supacsv-bench";

function readJson<T>(p: string): T {
  return JSON.parse(fs.readFileSync(p, "utf8")) as T;
}
function readJsonl<T>(p: string): T[] {
  if (!fs.existsSync(p)) return [];
  return fs
    .readFileSync(p, "utf8")
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l.startsWith("{"))
    .map((l) => JSON.parse(l) as T);
}

const LIB_KEY_TO_NAME: Record<string, string> = {
  supacsv: "supacsv",
  "csvjs-wasm": "supacsv",
  "csvjs-str": "supacsv",
  papa: "PapaParse",
  d3: "d3-dsv",
  stdcsv: "@std/csv",
  csvparser: "csv-parser",
  neatcsv: "neat-csv",
  csvsync: "csv",
  fastcsv: "fast-csv",
  polars: "nodejs-polars",
};

const MITATA_NAME_TO_CANON: Record<string, string> = {
  supacsv: "supacsv",
  PapaParse: "PapaParse",
  "d3-dsv": "d3-dsv",
  "@std/csv": "@std/csv",
  "csv (sync)": "csv",
  "csv (sync cast: true)": "csv",
  "fast-csv": "fast-csv",
  "csv-parser": "csv-parser",
  "neat-csv": "neat-csv",
  "nodejs-polars": "nodejs-polars",
};

if (rt === "bun" || rt === "node") {
  interface MitataRow {
    group: string;
    name: string;
    byteSize: number;
    p50Ns: number;
    mbPerSec: number;
  }
  interface RamRow {
    file: string;
    lib: string;
    mode: string;
    rows: number;
    elapsedMs?: number;
    mbPerSec?: number;
    rssDeltaMB: number;
    peakHeapDeltaMB: number;
  }

  const mitataPayload = readJson<{ runtime: string; results: MitataRow[] }>(path.join(DATA, `mitata-${rt}.json`));
  const inmem = readJsonl<RamRow>(path.join(DATA, `ram-inmem-${rt}.jsonl`));
  const encRam = readJsonl<RamRow>(path.join(DATA, `ram-encode-${rt}.jsonl`));
  const s1m = readJsonl<RamRow>(path.join(DATA, `ram-stream-${rt}.jsonl`));
  const s10m = readJsonl<RamRow>(path.join(DATA, `ram-10m-${rt}.jsonl`));

  const groupToFile: Record<string, string> = {
    "S1-CSV: iris.csv (3.8 KB)": "iris.csv",
    "S2-CSV: titanic.csv (59 KB)": "titanic.csv",
    "M3-CSV: diamonds.csv (2.7 MB)": "diamonds.csv",
    "M3-TSV: diamonds.tsv (2.4 MB)": "diamonds.tsv",
    "L3-CSV: customers-100k (16.9 MB)": "customers-100000.csv",
    "L3-TSV: customers-100k (16.7 MB)": "customers-100000.tsv",
  };

  const outRows: Array<Record<string, unknown>> = [];

  // 1. Existing mitata results (header: true cast: false, header: true cast: true, encode)
  for (const r of mitataPayload.results) {
    const [prefix, modeRaw] = r.group.split(" — ");
    const dataset = groupToFile[prefix!] ?? prefix!;
    const parser = MITATA_NAME_TO_CANON[r.name] ?? r.name;
    const isEncode = modeRaw?.includes("encode");
    const isCast = modeRaw?.includes("cast: true");
    const operation = isEncode ? "encode" : "parse";
    const ramList = isEncode ? encRam : inmem;
    const ramMatch = ramList.find((x) => x.file === dataset && LIB_KEY_TO_NAME[x.lib] === parser);
    outRows.push({
      runtime: mitataPayload.runtime,
      dataset,
      size_bytes: r.byteSize,
      operation,
      header: true,
      cast: isEncode ? "" : Boolean(isCast),
      parser,
      mb_per_sec: Number(r.mbPerSec.toFixed(1)),
      p50_ms: Number((r.p50Ns / 1e6).toFixed(3)),
      peak_rss_delta_mb: ramMatch && !isCast ? ramMatch.rssDeltaMB : "",
    });
  }

  // 2. Measure header: false (cast: false & cast: true) for parsers that support array-row output
  const datasets = [
    "iris.csv",
    "titanic.csv",
    "diamonds.csv",
    "diamonds.tsv",
    "customers-100000.csv",
    "customers-100000.tsv",
  ];
  for (const f of datasets) {
    const bytes = fs.readFileSync(path.join(DATASETS_DIR, f));
    const text = bytes.toString("utf8");
    const delim = f.endsWith(".tsv") ? "\t" : ",";
    const isTsv = delim === "\t";
    const nl = text.includes("\r\n") ? "\r\n" : "\n";
    const size = bytes.byteLength;
    const mb = size / (1024 * 1024);
    const isLarge = size >= 1024 * 1024;
    const buf = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);

    for (const cast of [false, true]) {
      const fns: Array<[string, () => unknown]> = [
        ["supacsv", () => do_not_optimize(CSV.parse(bytes, { cellDelimiter: delim, lineDelimiter: nl, header: false, cast }))],
        ["PapaParse", () => do_not_optimize(Papa.parse(text, { delimiter: delim, newline: nl, header: false, dynamicTyping: cast }))],
        ["csv", () => do_not_optimize(csvSyncParse(text, { columns: false, delimiter: delim, cast }))],
        [
          "nodejs-polars",
          () =>
            do_not_optimize(
              pl
                .readCSV(buf, { sep: delim, hasHeader: false, ...(cast ? {} : { inferSchemaLength: 0 }) })
                .toObject()
            ),
        ],
      ];
      if (!cast) {
        fns.push(
          ["d3-dsv", () => do_not_optimize(isTsv ? d3.tsvParseRows(text) : d3.csvParseRows(text))],
          ["@std/csv", () => do_not_optimize(denoParse(text, { skipFirstRow: false, separator: delim }))]
        );
      }

      for (const [parser, fn] of fns) {
        const stats = await measure(fn, {
          min_cpu_time: 140e6,
          warmup_samples: 1,
          min_samples: isLarge ? 4 : 8,
          max_samples: isLarge ? 20 : 120,
        });
        outRows.push({
          runtime: mitataPayload.runtime,
          dataset: f,
          size_bytes: size,
          operation: "parse",
          header: false,
          cast,
          parser,
          mb_per_sec: Number((mb / (stats.p50 / 1e9)).toFixed(1)),
          p50_ms: Number((stats.p50 / 1e6).toFixed(3)),
          peak_rss_delta_mb: "",
        });
      }
    }
  }

  // 3. Streaming 1M and 10M
  for (const row of [...s1m, ...s10m]) {
    const fullPath = path.join(DATASETS_DIR, row.file);
    const size = fs.existsSync(fullPath) ? fs.statSync(fullPath).size : 0;
    outRows.push({
      runtime: mitataPayload.runtime,
      dataset: row.file,
      size_bytes: size,
      operation: "stream",
      header: true,
      cast: false,
      parser: LIB_KEY_TO_NAME[row.lib] ?? row.lib,
      mb_per_sec: Number((row.mbPerSec ?? 0).toFixed(1)),
      p50_ms: Number((row.elapsedMs ?? 0).toFixed(1)),
      peak_rss_delta_mb: row.rssDeltaMB,
    });
  }

  const csvOut = CSV.encode(outRows, { header: true, lineDelimiter: "\n" });
  const outPath = path.join(BENCH_DIR, `${rt}.csv`);
  fs.writeFileSync(outPath, csvOut + "\n", "utf8");
  console.log(`Wrote ${outRows.length} rows to ${outPath}`);
} else if (rt === "chrome") {
  interface ChromeRow {
    dataset: string;
    sizeBytes: number;
    mode: string;
    worker: boolean;
    wallMs: number;
    maxFrameDeltaMs: number;
    heapDeltaMB: number;
    rows: number;
  }
  const payload = readJson<{ userAgent: string; results: ChromeRow[] }>(path.join(DATA, "chrome-bench.json"));
  const outRows = payload.results.map((r) => {
    const mb = r.sizeBytes / (1024 * 1024);
    return {
      runtime: "Chrome 158",
      dataset: r.dataset,
      size_bytes: r.sizeBytes,
      operation: "parse",
      header: true,
      cast: false,
      parser: r.mode,
      worker: r.worker,
      mb_per_sec: Number((mb / (r.wallMs / 1000)).toFixed(1)),
      wall_ms: Number(r.wallMs.toFixed(2)),
      max_raf_ms: Number(r.maxFrameDeltaMs.toFixed(1)),
      peak_js_heap_delta_mb: r.heapDeltaMB,
      rows: r.rows,
    };
  });
  const csvOut = CSV.encode(outRows, { header: true, lineDelimiter: "\n" });
  const outPath = path.join(BENCH_DIR, "chrome.csv");
  fs.writeFileSync(outPath, csvOut + "\n", "utf8");
  console.log(`Wrote ${outRows.length} rows to ${outPath}`);
}
