import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import { CsvParseStream, parse as denoParse, stringify as denoStringify } from "@std/csv";
import { parse as csvParse } from "csv";
import csvParser from "csv-parser";
import { parse as csvSyncParse, stringify as csvSyncStringify } from "csv/sync";
import * as d3 from "d3-dsv";
import { parseFile as fastCsvParseFile, parseString as fastCsvParseString, writeToString as fastCsvWriteToString } from "fast-csv";
import { barplot, bench, do_not_optimize, group, measure, run, summary } from "mitata";
import neatCsv from "neat-csv";
import Papa from "papaparse";
import type CSVType from "../src/index";

const distEntry = new URL("../dist/index.mjs", import.meta.url).href;
const { default: CSV } = (await import(distEntry)) as { default: typeof CSVType };

const require = createRequire(import.meta.url);
const LegacyCSV = require("./legacy-3.6.4.cjs");

const benchDir = path.dirname(fileURLToPath(import.meta.url));
const fixturesDir = path.resolve(benchDir, "..", "tests", "fixtures", "historical");
const datasetsDir = path.join(benchDir, "datasets");

// Parse CLI args: [filter] [--json <path>] [--quiet]
let filterArg: string | undefined;
let jsonOutPath: string | undefined;
let quiet = false;
const rawArgs = process.argv.slice(2);
for (let i = 0; i < rawArgs.length; i++) {
  const arg = rawArgs[i]!;
  if (arg === "--json" && i + 1 < rawArgs.length) {
    jsonOutPath = rawArgs[++i]!;
  } else if (arg === "--quiet") {
    quiet = true;
  } else if (!arg.startsWith("-")) {
    filterArg = arg.toLowerCase();
  }
}

function loadOptionalDataset(filename: string): { text: string; bytes: Uint8Array } | null {
  const fullPath = path.join(datasetsDir, filename);
  if (!fs.existsSync(fullPath)) return null;
  const text = fs.readFileSync(fullPath, "utf8");
  return { text, bytes: new TextEncoder().encode(text) };
}

function repeatCSVWithHeader(csv: string, targetBytes: number): string {
  const firstNL = csv.indexOf("\n");
  const header = csv.slice(0, firstNL + 1);
  let body = csv.slice(firstNL + 1);
  if (!body.endsWith("\n")) body += "\n";
  const repeats = Math.max(1, Math.ceil((targetBytes - header.length) / body.length));
  return header + body.repeat(repeats);
}

function buildQuotedProseCSV(targetBytes: number): string {
  const header = "id,title,summary,notes,flag\n";
  const rows: string[] = [header];
  const sample =
    '1042,"Quarterly ""Alpha"" Report","Revenue grew 14.2%, driven by EMEA,\nAPAC, and North America.","Includes ""one-time"" adjustments; see footnote 3.",true\n';
  const count = Math.ceil((targetBytes - header.length) / sample.length);
  for (let i = 0; i < count; i++) rows.push(sample);
  return rows.join("");
}

function fastCsvParseAll(input: string, delimiter: string, headers: boolean): Promise<unknown[]> {
  return new Promise((resolve, reject) => {
    const out: unknown[] = [];
    fastCsvParseString(input, { headers, delimiter })
      .on("error", reject)
      .on("data", (row) => out.push(row))
      .on("end", () => resolve(out));
  });
}

function csvParserAll(input: Uint8Array, delimiter: string): Promise<unknown[]> {
  return new Promise((resolve, reject) => {
    const out: unknown[] = [];
    const s = csvParser({ separator: delimiter });
    s.on("error", reject)
      .on("data", (row) => out.push(row))
      .on("end", () => resolve(out));
    // csv-parser mutates Buffer in place when unescaping; copy per iteration
    s.write(Buffer.from(input));
    s.end();
  });
}

function detectLine(csv: string): "\r\n" | "\n" {
  return csv.includes("\r\n") ? "\r\n" : "\n";
}

const enc = new TextEncoder();

// Downloaded CSVs + generated TSVs (3.8 KB -> 16.9 MB)
const irisCsv = loadOptionalDataset("iris.csv");
const irisTsv = loadOptionalDataset("iris.tsv");
const titanicCsv = loadOptionalDataset("titanic.csv");
const titanicTsv = loadOptionalDataset("titanic.tsv");
const diamondsCsv = loadOptionalDataset("diamonds.csv");
const diamondsTsv = loadOptionalDataset("diamonds.tsv");
const airportsCsv = loadOptionalDataset("airports.csv");
const customersCsv = loadOptionalDataset("customers-100000.csv");
const customersTsv = loadOptionalDataset("customers-100000.tsv");

// Historical + synthetic CSVs
const marriageRaw = fs.readFileSync(path.join(fixturesDir, "marriage_census.csv"), "utf8");
const worldbankRaw = fs.readFileSync(path.join(fixturesDir, "worldbank.csv"), "utf8");
const marriage2M = repeatCSVWithHeader(marriageRaw, 2 * 1024 * 1024);
const marriage2MBytes = enc.encode(marriage2M);
const worldbank2M = repeatCSVWithHeader(worldbankRaw, 2 * 1024 * 1024);
const worldbank2MBytes = enc.encode(worldbank2M);
const quoted4M = buildQuotedProseCSV(4 * 1024 * 1024);
const quoted4MBytes = enc.encode(quoted4M);

interface RegisteredMeta {
  group: string;
  name: string;
  byteSize: number;
}

const metaList: RegisteredMeta[] = [];

function shouldRunGroup(groupName: string): boolean {
  if (!filterArg) return true;
  return groupName.toLowerCase().includes(filterArg);
}

function reg(groupName: string, name: string, byteSize: number, fn: () => unknown, highlight = false) {
  metaList.push({ group: groupName, name, byteSize });
  const b = bench(name, fn);
  if (highlight) b.highlight("cyan");
  return b;
}

function addParseGroup(
  label: string,
  text: string,
  bytes: Uint8Array,
  delim: "," | "\t",
  opts: { cast: boolean; includeLegacy?: boolean }
) {
  const mode = opts.cast ? "parse (headers, cast: true)" : "parse (headers, cast: false)";
  const gName = `${label} — ${mode}`;
  if (!shouldRunGroup(gName)) return;

  const nl = detectLine(text);
  const size = bytes.byteLength;
  const isTsv = delim === "\t";

  group(gName, () => {
    barplot(() => {
      summary(() => {
        reg(gName, "supacsv", size, () =>
          do_not_optimize(CSV.parse(text, { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: opts.cast }))
        , true).baseline();

        reg(gName, "supacsv (WASM)", size, () =>
          do_not_optimize(CSV.parse(bytes, { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: opts.cast }))
        , true);

        reg(gName, "PapaParse", size, () =>
          do_not_optimize(Papa.parse(text, { delimiter: delim, newline: nl, header: true, dynamicTyping: opts.cast }))
        );

        if (!opts.cast) {
          reg(gName, "d3-dsv", size, () =>
            do_not_optimize(isTsv ? d3.tsvParse(text) : d3.csvParse(text))
          );

          reg(gName, "@std/csv", size, () =>
            do_not_optimize(denoParse(text, { skipFirstRow: true, separator: delim }))
          );

          reg(gName, "csv (sync)", size, () =>
            do_not_optimize(csvSyncParse(text, { columns: true, delimiter: delim }))
          );

          reg(gName, "fast-csv", size, async () =>
            do_not_optimize(await fastCsvParseAll(text, delim, true))
          );

          reg(gName, "csv-parser", size, async () =>
            do_not_optimize(await csvParserAll(bytes, delim))
          );

          reg(gName, "neat-csv", size, async () =>
            do_not_optimize(await neatCsv(Readable.from([Buffer.from(bytes)]), { separator: delim }))
          );
        } else {
          reg(gName, "csv (sync cast: true)", size, () =>
            do_not_optimize(csvSyncParse(text, { columns: true, delimiter: delim, cast: true }))
          );
        }

        if (opts.includeLegacy) {
          reg(gName, "CSV.js 3.6.4", size, () =>
            do_not_optimize(LegacyCSV.parse(text, { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: opts.cast }))
          );
        }
      });
    });
  });
}

function addEncodeGroup(
  label: string,
  text: string,
  bytes: Uint8Array,
  delim: "," | "\t",
  opts: { includeLegacy?: boolean }
) {
  const gName = `${label} — encode (objects)`;
  if (!shouldRunGroup(gName)) return;

  const nl = detectLine(text);
  const rows = CSV.parse(text, { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: true }) as Record<string, unknown>[];
  const cols = Object.keys(rows[0]!);
  const size = bytes.byteLength;
  const isTsv = delim === "\t";

  group(gName, () => {
    barplot(() => {
      summary(() => {
        reg(gName, "supacsv", size, () =>
          do_not_optimize(CSV.encode(rows, { header: true, cellDelimiter: delim, lineDelimiter: "\n" }))
        , true).baseline();

        reg(gName, "PapaParse", size, () =>
          do_not_optimize(Papa.unparse(rows, { header: true, delimiter: delim, newline: "\n" }))
        );

        reg(gName, "d3-dsv", size, () =>
          do_not_optimize(isTsv ? d3.tsvFormat(rows) : d3.csvFormat(rows))
        );

        reg(gName, "@std/csv", size, () =>
          do_not_optimize(denoStringify(rows, { columns: cols, separator: delim }))
        );

        reg(gName, "csv (sync)", size, () =>
          do_not_optimize(csvSyncStringify(rows, { header: true, delimiter: delim }))
        );

        reg(gName, "fast-csv", size, async () =>
          do_not_optimize(await fastCsvWriteToString(rows, { headers: true, delimiter: delim }))
        );

        if (opts.includeLegacy) {
          reg(gName, "CSV.js 3.6.4", size, () =>
            do_not_optimize(LegacyCSV.encode(rows, { header: true, cellDelimiter: delim, lineDelimiter: "\n" }))
          );
        }
      });
    });
  });
}

if (!irisCsv || !irisTsv || !titanicCsv || !titanicTsv || !diamondsCsv || !diamondsTsv || !airportsCsv || !customersCsv || !customersTsv) {
  console.log("Note: some datasets in scripts/datasets/ are missing; run `bun run scripts/fetch-datasets.ts` to include all CSV & TSV sets.");
}

interface CappedStreamTarget {
  groupName: string;
  filePath: string;
  byteSize: number;
  samples: number;
  warmups: number;
  includeNeat: boolean;
}

const cappedTargets: CappedStreamTarget[] = [];
const customers1MPath = path.join(datasetsDir, "customers-1000000.csv");
if (
  filterArg &&
  (filterArg.includes("1m") || filterArg.includes("stream")) &&
  fs.existsSync(customers1MPath)
) {
  const gName = "L4-CSV: customers-1M.csv (165 MB) — stream (headers, cast: false)";
  if (shouldRunGroup(gName)) {
    cappedTargets.push({
      groupName: gName,
      filePath: customers1MPath,
      byteSize: fs.statSync(customers1MPath).size,
      samples: 6,
      warmups: 1,
      includeNeat: true,
    });
  }
}

const customers10MPath = path.join(datasetsDir, "customers-10000000.csv");
if (filterArg && filterArg.includes("10m") && fs.existsSync(customers10MPath)) {
  const gName = "L5-CSV: customers-10M.csv (1.65 GB) — stream (headers, cast: false)";
  if (shouldRunGroup(gName)) {
    cappedTargets.push({
      groupName: gName,
      filePath: customers10MPath,
      byteSize: fs.statSync(customers10MPath).size,
      samples: 3,
      warmups: 1,
      includeNeat: false,
    });
  }
}

// Small CSV + TSV
if (irisCsv) {
  addParseGroup("S1-CSV: iris.csv (3.8 KB)", irisCsv.text, irisCsv.bytes, ",", { cast: false, includeLegacy: true });
  addParseGroup("S1-CSV: iris.csv (3.8 KB)", irisCsv.text, irisCsv.bytes, ",", { cast: true });
  addEncodeGroup("S1-CSV: iris.csv (3.8 KB)", irisCsv.text, irisCsv.bytes, ",", { includeLegacy: true });
}
if (irisTsv) {
  addParseGroup("S1-TSV: iris.tsv (3.8 KB)", irisTsv.text, irisTsv.bytes, "\t", { cast: false });
  addParseGroup("S1-TSV: iris.tsv (3.8 KB)", irisTsv.text, irisTsv.bytes, "\t", { cast: true });
}

if (titanicCsv) {
  addParseGroup("S2-CSV: titanic.csv (59 KB)", titanicCsv.text, titanicCsv.bytes, ",", { cast: false });
  addParseGroup("S2-CSV: titanic.csv (59 KB)", titanicCsv.text, titanicCsv.bytes, ",", { cast: true });
  addEncodeGroup("S2-CSV: titanic.csv (59 KB)", titanicCsv.text, titanicCsv.bytes, ",", {});
}
if (titanicTsv) {
  addParseGroup("S2-TSV: titanic.tsv (57 KB)", titanicTsv.text, titanicTsv.bytes, "\t", { cast: false });
  addParseGroup("S2-TSV: titanic.tsv (57 KB)", titanicTsv.text, titanicTsv.bytes, "\t", { cast: true });
}

// Medium CSV + TSV
addParseGroup("M1-CSV: marriage_census (2.0 MB)", marriage2M, marriage2MBytes, ",", { cast: false, includeLegacy: true });
addParseGroup("M1-CSV: marriage_census (2.0 MB)", marriage2M, marriage2MBytes, ",", { cast: true });
addEncodeGroup("M1-CSV: marriage_census (2.0 MB)", marriage2M, marriage2MBytes, ",", { includeLegacy: true });

addParseGroup("M2-CSV: worldbank (2.0 MB)", worldbank2M, worldbank2MBytes, ",", { cast: false });
addParseGroup("M2-CSV: worldbank (2.0 MB)", worldbank2M, worldbank2MBytes, ",", { cast: true });

if (diamondsCsv) {
  addParseGroup("M3-CSV: diamonds.csv (2.7 MB)", diamondsCsv.text, diamondsCsv.bytes, ",", { cast: false });
  addParseGroup("M3-CSV: diamonds.csv (2.7 MB)", diamondsCsv.text, diamondsCsv.bytes, ",", { cast: true });
  addEncodeGroup("M3-CSV: diamonds.csv (2.7 MB)", diamondsCsv.text, diamondsCsv.bytes, ",", {});
}
if (diamondsTsv) {
  addParseGroup("M3-TSV: diamonds.tsv (2.4 MB)", diamondsTsv.text, diamondsTsv.bytes, "\t", { cast: false });
  addParseGroup("M3-TSV: diamonds.tsv (2.4 MB)", diamondsTsv.text, diamondsTsv.bytes, "\t", { cast: true });
}

// Large & Big CSV + TSV
addParseGroup("L1-CSV: quoted prose (4.0 MB)", quoted4M, quoted4MBytes, ",", { cast: false });
addParseGroup("L1-CSV: quoted prose (4.0 MB)", quoted4M, quoted4MBytes, ",", { cast: true });

if (airportsCsv) {
  addParseGroup("L2-CSV: airports.csv (12.5 MB)", airportsCsv.text, airportsCsv.bytes, ",", { cast: false });
  addParseGroup("L2-CSV: airports.csv (12.5 MB)", airportsCsv.text, airportsCsv.bytes, ",", { cast: true });
}

if (customersCsv) {
  addParseGroup("L3-CSV: customers-100k (16.9 MB)", customersCsv.text, customersCsv.bytes, ",", { cast: false });
  addParseGroup("L3-CSV: customers-100k (16.9 MB)", customersCsv.text, customersCsv.bytes, ",", { cast: true });
  addEncodeGroup("L3-CSV: customers-100k (16.9 MB)", customersCsv.text, customersCsv.bytes, ",", {});
}
if (customersTsv) {
  addParseGroup("L3-TSV: customers-100k (16.7 MB)", customersTsv.text, customersTsv.bytes, "\t", { cast: false });
  addParseGroup("L3-TSV: customers-100k (16.7 MB)", customersTsv.text, customersTsv.bytes, "\t", { cast: true });
}

const isBun = typeof (globalThis as Record<string, unknown>).Bun !== "undefined";
const runtimeLabel = isBun
  ? `Bun ${(globalThis as { Bun: { version: string } }).Bun.version} (JavaScriptCore)`
  : `Node ${process.version} (V8)`;

if (!quiet) {
  console.log(`\nRuntime: ${runtimeLabel} | arch: ${process.arch}`);
}

const res = metaList.length > 0
  ? await run({ format: quiet ? "quiet" : "mitata" })
  : { benchmarks: [] };

interface ExportRow {
  group: string;
  name: string;
  byteSize: number;
  p50Ns: number;
  avgNs: number;
  minNs: number;
  maxNs: number;
  mbPerSec: number;
}

const rows: ExportRow[] = [];
for (let i = 0; i < res.benchmarks.length; i++) {
  const trial = res.benchmarks[i]!;
  const meta = metaList[i]!;
  const r = trial.runs[0];
  if (!r || !r.stats) continue;
  const mb = meta.byteSize / (1024 * 1024);
  const mbPerSec = mb / (r.stats.p50 / 1e9);
  rows.push({
    group: meta.group,
    name: meta.name,
    byteSize: meta.byteSize,
    p50Ns: r.stats.p50,
    avgNs: r.stats.avg,
    minNs: r.stats.min,
    maxNs: r.stats.max,
    mbPerSec,
  });
}

for (const target of cappedTargets) {
  const { groupName, filePath, byteSize, samples, warmups, includeNeat } = target;
  const mb = byteSize / (1024 * 1024);
  const runners: Array<[string, () => Promise<unknown>]> = [
    [
      "supacsv",
      async () => {
        let n = 0;
        await CSV.stream(
          fs.createReadStream(filePath, { encoding: "utf8", highWaterMark: 256 * 1024 }),
          { cellDelimiter: ",", lineDelimiter: "\r\n", header: true, cast: false },
          () => {
            n++;
          }
        );
        return do_not_optimize(n);
      },
    ],
    [
      "supacsv (WASM)",
      async () => {
        let n = 0;
        await CSV.stream(
          fs.createReadStream(filePath, { highWaterMark: 256 * 1024 }),
          { cellDelimiter: ",", lineDelimiter: "\r\n", header: true, cast: false },
          () => {
            n++;
          }
        );
        return do_not_optimize(n);
      },
    ],
    [
      "PapaParse",
      async () =>
        do_not_optimize(
          await new Promise<number>((resolve, reject) => {
            let count = 0;
            Papa.parse(fs.createReadStream(filePath, { highWaterMark: 256 * 1024 }), {
              delimiter: ",",
              newline: "\r\n",
              header: true,
              dynamicTyping: false,
              skipEmptyLines: true,
              chunk: (r: { data: unknown[] }) => {
                count += r.data.length;
              },
              complete: () => resolve(count),
              error: reject,
            });
          })
        ),
    ],
    [
      "csv-parser",
      async () =>
        do_not_optimize(
          await new Promise<number>((resolve, reject) => {
            let count = 0;
            fs.createReadStream(filePath, { highWaterMark: 256 * 1024 })
              .pipe(csvParser({ separator: "," }))
              .on("data", () => {
                count++;
              })
              .on("end", () => resolve(count))
              .on("error", reject);
          })
        ),
    ],
    [
      "@std/csv",
      async () => {
        let n = 0;
        const webStream = Readable.toWeb(fs.createReadStream(filePath, { highWaterMark: 256 * 1024 }))
          .pipeThrough(new TextDecoderStream() as never)
          .pipeThrough(new CsvParseStream({ skipFirstRow: true, separator: "," }) as never) as AsyncIterable<unknown>;
        for await (const _ of webStream) n++;
        return do_not_optimize(n);
      },
    ],
    [
      "csv",
      async () =>
        do_not_optimize(
          await new Promise<number>((resolve, reject) => {
            let count = 0;
            fs.createReadStream(filePath, { highWaterMark: 256 * 1024 })
              .pipe(csvParse({ columns: true, delimiter: "," }))
              .on("data", () => {
                count++;
              })
              .on("end", () => resolve(count))
              .on("error", reject);
          })
        ),
    ],
    [
      "fast-csv",
      async () =>
        do_not_optimize(
          await new Promise<number>((resolve, reject) => {
            let count = 0;
            fastCsvParseFile(filePath, { headers: true, delimiter: "," })
              .on("data", () => {
                count++;
              })
              .on("end", () => resolve(count))
              .on("error", reject);
          })
        ),
    ],
  ];

  if (includeNeat) {
    runners.push([
      "neat-csv",
      async () =>
        do_not_optimize(
          (
            await neatCsv(fs.createReadStream(filePath, { highWaterMark: 256 * 1024 }), {
              separator: ",",
            })
          ).length
        ),
    ]);
  }

  for (const [name, fn] of runners) {
    const stats = await measure(fn, {
      min_samples: samples,
      max_samples: samples,
      warmup_samples: warmups,
      min_cpu_time: 1,
    });
    rows.push({
      group: groupName,
      name,
      byteSize,
      p50Ns: stats.p50,
      avgNs: stats.avg,
      minNs: stats.min,
      maxNs: stats.max,
      mbPerSec: mb / (stats.p50 / 1e9),
    });
  }
}

if (!quiet) {
  console.log("\n=== Throughput Summary (MB/s from mitata p50, higher is better) ===");
  let curGroup = "";
  for (const row of rows) {
    if (row.group !== curGroup) {
      curGroup = row.group;
      console.log(`\n${curGroup}`);
    }
    const ms = row.p50Ns / 1e6;
    console.log(
      `  ${row.name.padEnd(26)} ${row.mbPerSec.toFixed(1).padStart(7)} MB/s  (${ms.toFixed(3).padStart(9)} ms p50)`
    );
  }
}

if (jsonOutPath) {
  fs.writeFileSync(jsonOutPath, JSON.stringify({ runtime: runtimeLabel, results: rows }, null, 2));
}
