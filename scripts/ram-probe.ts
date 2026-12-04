import fs from "node:fs";
import path from "node:path";
import { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import type CSVType from "../src/index";

const benchDir = path.dirname(fileURLToPath(import.meta.url));
const datasetsDir = path.join(benchDir, "datasets");

const file = process.argv[2];
const rawLib = process.argv[3];
const isStream = process.argv.includes("--stream");
const isEncode = process.argv.includes("--encode");
const isAdaptive = process.argv.includes("--adaptive");
const isCast = process.argv.includes("--cast");
const useHeader = !process.argv.includes("--no-header");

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

if (!file || !rawLib) {
  console.error(
    "Usage: ram-probe.ts <filename> <supacsv|papa|d3|stdcsv|csvsync|fastcsv|csvparser|neatcsv|polars> [--stream|--encode] [--adaptive]"
  );
  process.exit(1);
}

// Normalize aliases while preserving original lib label in JSON output for chart compatibility
const lib = rawLib === "csvjs-wasm" || rawLib === "csvjs-str" ? "supacsv" : rawLib;
const outLib = rawLib;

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

async function loadCSV(): Promise<typeof CSVType> {
  const distEntry = new URL("../dist/index.mjs", import.meta.url).href;
  const mod = (await import(distEntry)) as { default: typeof CSVType };
  return mod.default;
}

// Warm up ONLY the active library on a tiny 2-row sample BEFORE GC & baseMem
const tinyStr = isTsv ? 'a\tb\n"x\t1"\t2\n' : 'a,b\n"x,1",2\n';
const tinyWasmBytes = new TextEncoder().encode("a".repeat(9000) + delim + 'b\n"x",2\n');
const toMB = (n: number) => Number((n / 1048576).toFixed(2));

if (isStream) {
  let runStreamPass: () => Promise<number>;

  if (lib === "supacsv") {
    const CSV = await loadCSV();
    await CSV.stream([tinyWasmBytes], { cellDelimiter: delim, lineDelimiter: "\n", header: useHeader, cast: isCast }, () => {});
    runStreamPass = async () => {
      let count = 0;
      await CSV.stream(
        fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 }),
        { cellDelimiter: delim, lineDelimiter: nl, header: useHeader, cast: isCast },
        () => {
          count++;
        }
      );
      return count;
    };
  } else if (lib === "papa") {
    const { default: Papa } = await import("papaparse");
    Papa.parse(tinyStr, { delimiter: delim, newline: "\n", header: useHeader, dynamicTyping: isCast });
    runStreamPass = async () => {
      let count = 0;
      await new Promise<void>((resolve, reject) => {
        Papa.parse(fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 }), {
          delimiter: delim,
          newline: nl,
          header: useHeader,
          dynamicTyping: isCast,
          skipEmptyLines: true,
          chunk: (r: { data: unknown[] }) => {
            count += r.data.length;
          },
          complete: () => resolve(),
          error: reject,
        });
      });
      return count;
    };
  } else if (lib === "d3") {
    const d3 = await import("d3-dsv");
    const parseD3 = (src: string) =>
      useHeader
        ? isCast
          ? isTsv ? d3.tsvParse(src, d3.autoType) : d3.csvParse(src, d3.autoType)
          : isTsv ? d3.tsvParse(src) : d3.csvParse(src)
        : isCast
          ? isTsv ? d3.tsvParseRows(src, d3.autoType as never) : d3.csvParseRows(src, d3.autoType as never)
          : isTsv ? d3.tsvParseRows(src) : d3.csvParseRows(src);
    parseD3(tinyStr);
    runStreamPass = async () => {
      let count = 0;
      const text = fs.readFileSync(fullPath, "utf8");
      const conv = (row: unknown) => {
        if (isCast) (d3.autoType as (r: unknown) => unknown)(row);
        count++;
        return null;
      };
      if (useHeader) {
        if (isTsv) d3.tsvParse(text, conv as never);
        else d3.csvParse(text, conv as never);
      } else {
        if (isTsv) d3.tsvParseRows(text, conv as never);
        else d3.csvParseRows(text, conv as never);
      }
      return count;
    };
  } else if (lib === "stdcsv") {
    const { CsvParseStream } = await import("@std/csv");
    const rs = Readable.toWeb(Readable.from([Buffer.from(tinyStr)]))
      .pipeThrough(new TextDecoderStream() as never)
      .pipeThrough(new CsvParseStream({ skipFirstRow: useHeader, separator: delim }) as never) as AsyncIterable<unknown>;
    for await (const _ of rs) {
      // warmup
    }
    runStreamPass = async () => {
      let count = 0;
      const webStream = Readable.toWeb(fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 }))
        .pipeThrough(new TextDecoderStream() as never)
        .pipeThrough(new CsvParseStream({ skipFirstRow: useHeader, separator: delim }) as never) as AsyncIterable<unknown>;
      for await (const _ of webStream) count++;
      return count;
    };
  } else if (lib === "csvsync") {
    const { parse: csvParse } = await import("csv");
    await new Promise<void>((resolve, reject) => {
      Readable.from([tinyStr])
        .pipe(csvParse({ columns: useHeader, delimiter: delim, cast: isCast }))
        .on("data", () => {})
        .on("end", resolve)
        .on("error", reject);
    });
    runStreamPass = async () => {
      let count = 0;
      await new Promise<void>((resolve, reject) => {
        fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 })
          .pipe(csvParse({ columns: useHeader, delimiter: delim, cast: isCast }))
          .on("data", () => {
            count++;
          })
          .on("end", resolve)
          .on("error", reject);
      });
      return count;
    };
  } else if (lib === "fastcsv") {
    const { parseFile: fastCsvParseFile, parseString: fastCsvParseString } = await import("fast-csv");
    await new Promise<void>((resolve, reject) => {
      fastCsvParseString(tinyStr, { headers: true, delimiter: delim })
        .on("data", () => {})
        .on("end", resolve)
        .on("error", reject);
    });
    runStreamPass = async () => {
      let count = 0;
      await new Promise<void>((resolve, reject) => {
        fastCsvParseFile(fullPath, { headers: true, delimiter: delim })
          .on("data", () => {
            count++;
          })
          .on("end", resolve)
          .on("error", reject);
      });
      return count;
    };
  } else if (lib === "csvparser") {
    const { default: csvParser } = await import("csv-parser");
    await new Promise<void>((resolve, reject) => {
      const s = csvParser({ separator: delim });
      s.on("data", () => {}).on("end", resolve).on("error", reject);
      s.write(Buffer.from(tinyStr));
      s.end();
    });
    runStreamPass = async () => {
      let count = 0;
      await new Promise<void>((resolve, reject) => {
        fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 })
          .pipe(csvParser({ separator: delim }))
          .on("data", () => {
            count++;
          })
          .on("end", resolve)
          .on("error", reject);
      });
      return count;
    };
  } else if (lib === "neatcsv") {
    const { default: neatCsv } = await import("neat-csv");
    await neatCsv(Readable.from([Buffer.from(tinyStr)]), { separator: delim });
    runStreamPass = async () => {
      const rows = await neatCsv(fs.createReadStream(fullPath, { highWaterMark: 256 * 1024 }), {
        separator: delim,
      });
      return rows.length;
    };
  } else {
    throw new Error(`Unknown stream lib: ${lib}`);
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
  let warmupsUsed = 0;
  const timesMs: number[] = [];
  try {
    if (isAdaptive) {
      const t0 = performance.now();
      rowCount = await runStreamPass();
      const pass1Ms = performance.now() - t0;
      if (pass1Ms >= 10_000) {
        // Slow pass (>= 10 s): JIT already settled in first ~1% of stream; 1 pass is sufficient
        timesMs.push(pass1Ms);
      } else if (pass1Ms >= 2_500) {
        timesMs.push(pass1Ms);
        const t1 = performance.now();
        rowCount = await runStreamPass();
        timesMs.push(performance.now() - t1);
      } else {
        // Fast pass (< 2.5 s): treat pass 1 as warmup and take median of 3 warm passes
        warmupsUsed = 1;
        for (let s = 0; s < 3; s++) {
          const ts = performance.now();
          rowCount = await runStreamPass();
          timesMs.push(performance.now() - ts);
        }
      }
    } else {
      warmupsUsed = streamWarmups;
      for (let w = 0; w < streamWarmups; w++) {
        await runStreamPass();
      }
      for (let s = 0; s < Math.max(1, streamSamples); s++) {
        const t0 = performance.now();
        rowCount = await runStreamPass();
        timesMs.push(performance.now() - t0);
      }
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

  const mbPerSec = Number(((fileSize / 1048576) / (p50Ms / 1000)).toFixed(2));
  console.log(
    JSON.stringify({
      file,
      lib: outLib,
      mode: "stream",
      samples: timesMs.length,
      warmups: warmupsUsed,
      rows: rowCount,
      elapsedMs: Number(p50Ms.toFixed(1)),
      mbPerSec,
      rssDeltaMB: toMB(Math.max(0, peakRss - baseMem.rss)),
      peakHeapDeltaMB: toMB(Math.max(0, peakHeap - baseMem.heapUsed)),
      retainedHeapMB: toMB(Math.max(0, postGCMem.heapUsed - baseMem.heapUsed)),
    })
  );
} else if (isEncode) {
  const CSV = await loadCSV();
  const text = fs.readFileSync(fullPath, "utf8");
  const rows = CSV.parse(text, { cellDelimiter: delim, lineDelimiter: nl, header: true, cast: true }) as Record<
    string,
    unknown
  >[];
  const cols = Object.keys(rows[0]!);
  const tinyRows = [rows[0]!, rows[1] ?? rows[0]!];

  let encodeFn: () => Promise<string> | string;

  if (lib === "supacsv") {
    CSV.encode(tinyRows, { header: true, cellDelimiter: delim, lineDelimiter: "\n" });
    encodeFn = () => CSV.encode(rows, { header: true, cellDelimiter: delim, lineDelimiter: "\n" });
  } else if (lib === "papa") {
    const { default: Papa } = await import("papaparse");
    Papa.unparse(tinyRows, { header: true, delimiter: delim, newline: "\n" });
    encodeFn = () => Papa.unparse(rows, { header: true, delimiter: delim, newline: "\n" });
  } else if (lib === "d3") {
    const d3 = await import("d3-dsv");
    isTsv ? d3.tsvFormat(tinyRows) : d3.csvFormat(tinyRows);
    encodeFn = () => (isTsv ? d3.tsvFormat(rows) : d3.csvFormat(rows));
  } else if (lib === "stdcsv") {
    const { stringify: denoStringify } = await import("@std/csv");
    denoStringify(tinyRows, { columns: cols, separator: delim });
    encodeFn = () => denoStringify(rows, { columns: cols, separator: delim });
  } else if (lib === "csvsync") {
    const { stringify: csvSyncStringify } = await import("csv/sync");
    csvSyncStringify(tinyRows, { header: true, delimiter: delim });
    encodeFn = () => csvSyncStringify(rows, { header: true, delimiter: delim });
  } else if (lib === "fastcsv") {
    const { writeToString: fastCsvWriteToString } = await import("fast-csv");
    await fastCsvWriteToString(tinyRows, { headers: true, delimiter: delim });
    encodeFn = () => fastCsvWriteToString(rows, { headers: true, delimiter: delim });
  } else if (lib === "polars") {
    const { default: pl } = await import("nodejs-polars");
    pl.DataFrame(tinyRows).writeCSV({ separator: delim }).toString("utf8");
    encodeFn = () => pl.DataFrame(rows).writeCSV({ separator: delim }).toString("utf8");
  } else {
    throw new Error(`Unknown encode lib: ${lib}`);
  }

  forceGC();
  const baseMem = process.memoryUsage();
  const out = await encodeFn();
  const peakMem = process.memoryUsage();
  forceGC();
  const postGCMem = process.memoryUsage();

  console.log(
    JSON.stringify({
      file,
      lib: outLib,
      mode: "encode",
      rows: rows.length,
      bytesOut: out.length,
      peakHeapDeltaMB: toMB(Math.max(0, peakMem.heapUsed - baseMem.heapUsed, postGCMem.heapUsed - baseMem.heapUsed)),
      retainedHeapMB: toMB(Math.max(0, postGCMem.heapUsed - baseMem.heapUsed)),
      rssDeltaMB: toMB(Math.max(0, peakMem.rss - baseMem.rss, postGCMem.rss - baseMem.rss)),
    })
  );
} else {
  const bytes = fs.readFileSync(fullPath);
  const text = bytes.toString("utf8");
  let parseFn: () => Promise<unknown> | unknown;

  if (lib === "supacsv") {
    const CSV = await loadCSV();
    CSV.parse(tinyWasmBytes, { cellDelimiter: delim, lineDelimiter: "\n", header: useHeader, cast: isCast });
    parseFn = () => CSV.parse(bytes, { cellDelimiter: delim, lineDelimiter: nl, header: useHeader, cast: isCast });
  } else if (lib === "papa") {
    const { default: Papa } = await import("papaparse");
    Papa.parse(tinyStr, { delimiter: delim, newline: "\n", header: useHeader, dynamicTyping: isCast });
    parseFn = () =>
      Papa.parse(text, { delimiter: delim, newline: nl, header: useHeader, dynamicTyping: isCast, skipEmptyLines: true }).data;
  } else if (lib === "d3") {
    const d3 = await import("d3-dsv");
    const parseD3 = (src: string) =>
      useHeader
        ? isCast
          ? isTsv ? d3.tsvParse(src, d3.autoType) : d3.csvParse(src, d3.autoType)
          : isTsv ? d3.tsvParse(src) : d3.csvParse(src)
        : isCast
          ? isTsv ? d3.tsvParseRows(src, d3.autoType as never) : d3.csvParseRows(src, d3.autoType as never)
          : isTsv ? d3.tsvParseRows(src) : d3.csvParseRows(src);
    parseD3(tinyStr);
    parseFn = () => parseD3(text);
  } else if (lib === "stdcsv") {
    const { parse: denoParse } = await import("@std/csv");
    denoParse(tinyStr, { skipFirstRow: useHeader, separator: delim });
    parseFn = () => denoParse(text, { skipFirstRow: useHeader, separator: delim });
  } else if (lib === "csvsync") {
    const { parse: csvSyncParse } = await import("csv/sync");
    csvSyncParse(tinyStr, { columns: useHeader, delimiter: delim, cast: isCast });
    parseFn = () => csvSyncParse(text, { columns: useHeader, delimiter: delim, cast: isCast });
  } else if (lib === "fastcsv") {
    const { parseString: fastCsvParseString } = await import("fast-csv");
    const parseAll = (input: string) =>
      new Promise<unknown[]>((resolve, reject) => {
        const out: unknown[] = [];
        fastCsvParseString(input, { headers: useHeader, delimiter: delim })
          .on("error", reject)
          .on("data", (row) => out.push(row))
          .on("end", () => resolve(out));
      });
    await parseAll(tinyStr);
    parseFn = () => parseAll(text);
  } else if (lib === "csvparser") {
    const { default: csvParser } = await import("csv-parser");
    const parseAll = (input: Uint8Array) =>
      new Promise<unknown[]>((resolve, reject) => {
        const out: unknown[] = [];
        const s = csvParser({ separator: delim });
        s.on("error", reject)
          .on("data", (row) => out.push(row))
          .on("end", () => resolve(out));
        s.write(Buffer.from(input));
        s.end();
      });
    await parseAll(Buffer.from(tinyStr));
    parseFn = () => parseAll(bytes);
  } else if (lib === "neatcsv") {
    const { default: neatCsv } = await import("neat-csv");
    await neatCsv(Readable.from([Buffer.from(tinyStr)]), { separator: delim });
    parseFn = () => neatCsv(Readable.from([bytes]), { separator: delim });
  } else if (lib === "polars") {
    const { default: pl } = await import("nodejs-polars");
    pl.readCSV(Buffer.from(tinyStr), { sep: delim, ...(isCast ? {} : { inferSchemaLength: 0 }), hasHeader: useHeader }).toObject();
    parseFn = () => pl.readCSV(bytes, { sep: delim, ...(isCast ? {} : { inferSchemaLength: 0 }), hasHeader: useHeader }).toObject();
  } else {
    throw new Error(`Unknown lib: ${lib}`);
  }

  forceGC();
  const baseMem = process.memoryUsage();
  const result = await parseFn();
  const peakMem = process.memoryUsage();
  forceGC();
  const postGCMem = process.memoryUsage();

  const rowCount = Array.isArray(result)
    ? result.length
    : result && typeof result === "object"
      ? (Object.values(result as Record<string, unknown[]>)[0]?.length ?? 0)
      : 0;

  console.log(
    JSON.stringify({
      file,
      lib: outLib,
      mode: "in-memory",
      rows: rowCount,
      peakHeapDeltaMB: toMB(Math.max(0, peakMem.heapUsed - baseMem.heapUsed, postGCMem.heapUsed - baseMem.heapUsed)),
      retainedHeapMB: toMB(Math.max(0, postGCMem.heapUsed - baseMem.heapUsed)),
      rssDeltaMB: toMB(Math.max(0, peakMem.rss - baseMem.rss, postGCMem.rss - baseMem.rss)),
    })
  );
}
