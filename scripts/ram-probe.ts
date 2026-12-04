import fs from "node:fs";
import path from "node:path";
import { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import { CsvParseStream, parse as denoParse } from "@std/csv";
import { parse as csvParse } from "csv";
import csvParser from "csv-parser";
import { parse as csvSyncParse } from "csv/sync";
import * as d3 from "d3-dsv";
import { parseFile as fastCsvParseFile, parseString as fastCsvParseString } from "fast-csv";
import neatCsv from "neat-csv";
import Papa from "papaparse";
import type CSVType from "../src/index";

const distEntry = new URL("../dist/index.mjs", import.meta.url).href;
const { default: CSV } = (await import(distEntry)) as { default: typeof CSVType };

const benchDir = path.dirname(fileURLToPath(import.meta.url));
const datasetsDir = path.join(benchDir, "datasets");

const file = process.argv[2];
const lib = process.argv[3];
const isStream = process.argv.includes("--stream");

function parseNumFlag(flag: string, def: number): number {
  const idx = process.argv.indexOf(flag);
  if (idx !== -1 && idx + 1 < process.argv.length) {
    const v = Number(process.argv[idx + 1]);
    if (Number.isFinite(v) && v >= 0) return Math.floor(v);
  }
  return def;
}

const streamSamples = parseNumFlag("--samples", 1);
const streamWarmups = parseNumFlag("--warmups", 0);

if (!file || !lib) {
  console.error("Usage: ram-probe.ts <filename> <csvjs-str|csvjs-wasm|papa|d3|stdcsv|csvsync|fastcsv> [--stream]");
  process.exit(1);
}

const fullPath = path.join(datasetsDir, file);
const delim = file.endsWith(".tsv") ? "\t" : ",";
const isTsv = delim === "\t";
const fileSize = fs.statSync(fullPath).size;

function detectLineFromHead(p: string): "\r\n" | "\n" {
  const fd = fs.openSync(p, "r");
  try {
    const buf = Buffer.alloc(4096);
    const n = fs.readSync(fd, buf, 0, 4096, 0);
    const head = buf.subarray(0, n).toString("utf8");
    return head.includes("\r\n") ? "\r\n" : "\n";
  } finally {
    fs.closeSync(fd);
  }
}

const nl = detectLineFromHead(fullPath);

function forceGC(): void {
  const bunGlobal = (globalThis as Record<string, unknown>).Bun as { gc?: (force: boolean) => void } | undefined;
  if (bunGlobal?.gc) {
    bunGlobal.gc(true);
    return;
  }
  const gcFn = (globalThis as Record<string, unknown>).gc as (() => void) | undefined;
  if (gcFn) gcFn();
}

function fastCsvParseAll(input: string, delimiter: string): Promise<unknown[]> {
  return new Promise((resolve, reject) => {
    const out: unknown[] = [];
    fastCsvParseString(input, { headers: true, delimiter })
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
    s.write(input);
    s.end();
  });
}

// Warm up ONLY the active library on a tiny 2-row sample BEFORE GC & baseMem
const tinyStr = isTsv ? 'a\tb\n"x\t1"\t2\n' : 'a,b\n"x,1",2\n';
const tinyWasmBytes = new TextEncoder().encode("a".repeat(5000) + delim + "b\n\"x\",2\n");

if (isStream) {
  if (lib === "csvjs-str") {
    await CSV.stream([tinyStr], { cellDelimiter: delim, lineDelimiter: "\n", header: true, cast: false }, () => {});
  } else if (lib === "csvjs-wasm") {
    await CSV.stream([tinyWasmBytes], { cellDelimiter: delim, lineDelimiter: "\n", header: true, cast: false }, () => {});
  } else if (lib === "papa") {
    Papa.parse(tinyStr, { delimiter: delim, newline: "\n", header: true, dynamicTyping: false });
  } else if (lib === "d3") {
    isTsv ? d3.tsvParse(tinyStr) : d3.csvParse(tinyStr);
  } else if (lib === "stdcsv") {
    const rs = Readable.toWeb(Readable.from([Buffer.from(tinyStr)]))
      .pipeThrough(new TextDecoderStream() as never)
      .pipeThrough(new CsvParseStream({ skipFirstRow: true, separator: delim }) as never) as AsyncIterable<unknown>;
    for await (const _ of rs) {
      // warmup
    }
  } else if (lib === "csvsync") {
    await new Promise<void>((resolve, reject) => {
      Readable.from([tinyStr])
        .pipe(csvParse({ columns: true, delimiter: delim }))
        .on("data", () => {})
        .on("end", resolve)
        .on("error", reject);
    });
  } else if (lib === "fastcsv") {
    await fastCsvParseAll(tinyStr, delim);
  } else if (lib === "csvparser") {
    await csvParserAll(Buffer.from(tinyStr), delim);
  } else if (lib === "neatcsv") {
    await neatCsv(Readable.from([Buffer.from(tinyStr)]), { separator: delim });
  } else {
    throw new Error(`Unknown lib: ${lib}`);
  }

  async function runStreamPass(): Promise<number> {
    let count = 0;
    if (lib === "csvjs-str") {
      await CSV.stream(
        fs.createReadStream(fullPath, { encoding: "utf8", highWaterMark: 256 * 1024 }),
        { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: false },
        () => {
          count++;
        }
      );
    } else if (lib === "csvjs-wasm") {
      await CSV.stream(
        fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 }),
        { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: false },
        () => {
          count++;
        }
      );
    } else if (lib === "papa") {
      await new Promise<void>((resolve, reject) => {
        Papa.parse(fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 }), {
          delimiter: delim,
          newline: nl,
          header: true,
          dynamicTyping: false,
          skipEmptyLines: true,
          chunk: (r: { data: unknown[] }) => {
            count += r.data.length;
          },
          complete: () => resolve(),
          error: reject,
        });
      });
    } else if (lib === "d3") {
      const text = fs.readFileSync(fullPath, "utf8");
      if (isTsv) {
        d3.tsvParse(text, () => {
          count++;
          return null;
        });
      } else {
        d3.csvParse(text, () => {
          count++;
          return null;
        });
      }
    } else if (lib === "stdcsv") {
      const webStream = Readable.toWeb(fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 }))
        .pipeThrough(new TextDecoderStream() as never)
        .pipeThrough(new CsvParseStream({ skipFirstRow: true, separator: delim }) as never) as AsyncIterable<unknown>;
      for await (const _ of webStream) {
        count++;
      }
    } else if (lib === "csvsync") {
      await new Promise<void>((resolve, reject) => {
        fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 })
          .pipe(csvParse({ columns: true, delimiter: delim }))
          .on("data", () => {
            count++;
          })
          .on("end", resolve)
          .on("error", reject);
      });
    } else if (lib === "fastcsv") {
      await new Promise<void>((resolve, reject) => {
        fastCsvParseFile(fullPath, { headers: true, delimiter: delim })
          .on("data", () => {
            count++;
          })
          .on("end", resolve)
          .on("error", reject);
      });
    } else if (lib === "csvparser") {
      await new Promise<void>((resolve, reject) => {
        fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 })
          .pipe(csvParser({ separator: delim }))
          .on("data", () => {
            count++;
          })
          .on("end", resolve)
          .on("error", reject);
      });
    } else if (lib === "neatcsv") {
      const rows = await neatCsv(fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 }), {
        separator: delim,
      });
      count = rows.length;
    }
    return count;
  }

  forceGC();
  const baseMem = process.memoryUsage();
  let peakRss = baseMem.rss;
  let peakHeap = baseMem.heapUsed;

  const timer = setInterval(() => {
    const m = process.memoryUsage();
    if (m.rss > peakRss) peakRss = m.rss;
    if (m.heapUsed > peakHeap) peakHeap = m.heapUsed;
  }, 15);
  timer.unref?.();

  let rowCount = 0;
  const timesMs: number[] = [];
  try {
    for (let w = 0; w < streamWarmups; w++) {
      await runStreamPass();
    }
    for (let s = 0; s < Math.max(1, streamSamples); s++) {
      const t0 = performance.now();
      rowCount = await runStreamPass();
      timesMs.push(performance.now() - t0);
    }
  } finally {
    clearInterval(timer);
  }
  timesMs.sort((a, b) => a - b);
  const p50Ms = timesMs[Math.floor((timesMs.length - 1) * 0.5)]!;
  const endMem = process.memoryUsage();
  if (endMem.rss > peakRss) peakRss = endMem.rss;
  if (endMem.heapUsed > peakHeap) peakHeap = endMem.heapUsed;

  forceGC();
  const postGCMem = process.memoryUsage();
  if (postGCMem.rss > peakRss) peakRss = postGCMem.rss;

  const toMB = (n: number) => Number((n / 1048576).toFixed(2));
  const mbPerSec = Number(((fileSize / 1048576) / (p50Ms / 1000)).toFixed(2));
  console.log(
    JSON.stringify({
      file,
      lib,
      mode: "stream",
      samples: timesMs.length,
      warmups: streamWarmups,
      rows: rowCount,
      elapsedMs: Number(p50Ms.toFixed(1)),
      mbPerSec,
      rssDeltaMB: toMB(Math.max(0, peakRss - baseMem.rss)),
      peakHeapDeltaMB: toMB(Math.max(0, peakHeap - baseMem.heapUsed)),
      retainedHeapMB: toMB(Math.max(0, postGCMem.heapUsed - baseMem.heapUsed)),
    })
  );
} else {
  const bytes = fs.readFileSync(fullPath);
  const text = bytes.toString("utf8");

  if (lib === "csvjs-str") {
    CSV.parse(tinyStr, { cellDelimiter: delim, lineDelimiter: "\n", header: true, cast: false });
  } else if (lib === "csvjs-wasm") {
    CSV.parse(tinyWasmBytes, { cellDelimiter: delim, lineDelimiter: "\n", header: true, cast: false });
  } else if (lib === "papa") {
    Papa.parse(tinyStr, { delimiter: delim, newline: "\n", header: true, dynamicTyping: false });
  } else if (lib === "d3") {
    isTsv ? d3.tsvParse(tinyStr) : d3.csvParse(tinyStr);
  } else if (lib === "stdcsv") {
    denoParse(tinyStr, { skipFirstRow: true, separator: delim });
  } else if (lib === "csvsync") {
    csvSyncParse(tinyStr, { columns: true, delimiter: delim });
  } else if (lib === "fastcsv") {
    await fastCsvParseAll(tinyStr, delim);
  } else if (lib === "csvparser") {
    await csvParserAll(Buffer.from(tinyStr), delim);
  } else if (lib === "neatcsv") {
    await neatCsv(Readable.from([Buffer.from(tinyStr)]), { separator: delim });
  } else {
    throw new Error(`Unknown lib: ${lib}`);
  }

  forceGC();
  const baseMem = process.memoryUsage();

  let result: unknown[] = [];
  if (lib === "csvjs-str") {
    result = CSV.parse(text, { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: false });
  } else if (lib === "csvjs-wasm") {
    result = CSV.parse(bytes, { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: false });
  } else if (lib === "papa") {
    result = Papa.parse(text, { delimiter: delim, newline: nl, header: true, dynamicTyping: false, skipEmptyLines: true }).data;
  } else if (lib === "d3") {
    result = isTsv ? d3.tsvParse(text) : d3.csvParse(text);
  } else if (lib === "stdcsv") {
    result = denoParse(text, { skipFirstRow: true, separator: delim });
  } else if (lib === "csvsync") {
    result = csvSyncParse(text, { columns: true, delimiter: delim });
  } else if (lib === "fastcsv") {
    result = await fastCsvParseAll(text, delim);
  } else if (lib === "csvparser") {
    result = await csvParserAll(bytes, delim);
  } else if (lib === "neatcsv") {
    result = await neatCsv(Readable.from([bytes]), { separator: delim });
  }

  const peakMem = process.memoryUsage();
  forceGC();
  const postGCMem = process.memoryUsage();
  const rowCount = result.length;

  const toMB = (n: number) => Number((n / 1048576).toFixed(2));
  console.log(
    JSON.stringify({
      file,
      lib,
      mode: "in-memory",
      rows: rowCount,
      peakHeapDeltaMB: toMB(Math.max(0, peakMem.heapUsed - baseMem.heapUsed, postGCMem.heapUsed - baseMem.heapUsed)),
      retainedHeapMB: toMB(Math.max(0, postGCMem.heapUsed - baseMem.heapUsed)),
      rssDeltaMB: toMB(Math.max(0, peakMem.rss - baseMem.rss, postGCMem.rss - baseMem.rss)),
    })
  );
}
