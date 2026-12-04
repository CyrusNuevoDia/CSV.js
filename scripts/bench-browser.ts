import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const ROOT = path.resolve(import.meta.dir, "..");
const TMP_DIR = "/tmp/csvjs-client-bench";
const DATASETS_DIR = path.join(ROOT, "scripts", "datasets");
const CHROME_CANDIDATES = [
  process.env.CHROME_PATH,
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  "/Applications/Chromium.app/Contents/MacOS/Chromium",
  "/usr/bin/google-chrome",
  "/usr/bin/chromium",
  "/usr/bin/chromium-browser",
].filter((p): p is string => Boolean(p));

function findChromeBinary(): string {
  for (const candidate of CHROME_CANDIDATES) {
    if (fs.existsSync(candidate)) return candidate;
  }
  throw new Error(
    `Could not find Chrome/Chromium binary. Checked: ${CHROME_CANDIDATES.join(", ")}`
  );
}

interface BenchMetric {
  dataset: string;
  sizeBytes: number;
  mode: string;
  worker: boolean;
  wallMs: number;
  maxFrameDeltaMs: number;
  heapDeltaMB: number;
  rows: number;
}

interface CDPResponse {
  id?: number;
  method?: string;
  params?: Record<string, unknown>;
  result?: Record<string, unknown>;
  error?: { code: number; message: string };
}

class CDPClient {
  private ws: WebSocket;
  private nextId = 1;
  private pending = new Map<
    number,
    { resolve: (v: Record<string, unknown>) => void; reject: (e: Error) => void }
  >();
  private listeners = new Map<string, Array<(params: Record<string, unknown>) => void>>();

  constructor(ws: WebSocket) {
    this.ws = ws;
    ws.onmessage = (event) => {
      const msg = JSON.parse(String(event.data)) as CDPResponse;
      if (msg.id !== undefined) {
        const entry = this.pending.get(msg.id);
        if (!entry) return;
        this.pending.delete(msg.id);
        if (msg.error) {
          entry.reject(new Error(`CDP error ${msg.error.code}: ${msg.error.message}`));
        } else {
          entry.resolve(msg.result ?? {});
        }
        return;
      }
      if (msg.method) {
        const handlers = this.listeners.get(msg.method);
        if (handlers) {
          for (const handler of handlers) {
            handler(msg.params ?? {});
          }
        }
      }
    };
  }

  static async connect(wsUrl: string): Promise<CDPClient> {
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(wsUrl);
      ws.onopen = () => resolve(new CDPClient(ws));
      ws.onerror = (err) => reject(new Error(`CDP WebSocket error: ${String(err)}`));
    });
  }

  send(method: string, params?: Record<string, unknown>): Promise<Record<string, unknown>> {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }

  on(method: string, handler: (params: Record<string, unknown>) => void): void {
    const existing = this.listeners.get(method);
    if (existing) {
      existing.push(handler);
    } else {
      this.listeners.set(method, [handler]);
    }
  }

  close(): void {
    this.ws.close();
  }
}

async function buildBenchBundle(): Promise<void> {
  fs.rmSync(TMP_DIR, { recursive: true, force: true });
  fs.mkdirSync(TMP_DIR, { recursive: true });

  const clientBuild = await Bun.build({
    entrypoints: [path.join(ROOT, "src", "client.ts")],
    outdir: TMP_DIR,
    naming: "client.mjs",
    format: "esm",
    target: "browser",
    minify: true,
  });
  if (!clientBuild.success) {
    throw new Error(`client.ts build failed: ${clientBuild.logs.join("\n")}`);
  }

  const workerBuild = await Bun.build({
    entrypoints: [path.join(ROOT, "src", "client-worker.ts")],
    outdir: TMP_DIR,
    naming: "client-worker.mjs",
    format: "esm",
    target: "browser",
    minify: true,
  });
  if (!workerBuild.success) {
    throw new Error(`client-worker.ts build failed: ${workerBuild.logs.join("\n")}`);
  }

  fs.copyFileSync(
    path.join(ROOT, "node_modules", "papaparse", "papaparse.min.js"),
    path.join(TMP_DIR, "papaparse.min.js")
  );

  // Bundle browser-compatible ESM competitors (d3-dsv, @std/csv, csv-parse/browser)
  const compEntry = path.join(ROOT, "node_modules", ".cache", "_bench_competitors.ts");
  fs.mkdirSync(path.dirname(compEntry), { recursive: true });
  fs.writeFileSync(
    compEntry,
    `export { csvParse as d3CsvParse, tsvParse as d3TsvParse } from "d3-dsv";
export { parse as stdCsvParse } from "@std/csv";
export { parse as csvSyncParse } from "csv-parse/browser/esm/sync";
`,
    "utf8"
  );
  const compBuild = await Bun.build({
    entrypoints: [compEntry],
    outdir: TMP_DIR,
    naming: "competitors.mjs",
    format: "esm",
    target: "browser",
    minify: true,
  });
  fs.rmSync(compEntry, { force: true });
  if (!compBuild.success) {
    throw new Error(`competitors build failed: ${compBuild.logs.join("\n")}`);
  }

  const html = `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>supacsv Browser Benchmark</title>
  <script src="/papaparse.min.js"></script>
</head>
<body>
  <script type="module">
    import { parse, stream, terminateWorker } from "/client.mjs";
    import { d3CsvParse, d3TsvParse, stdCsvParse, csvSyncParse } from "/competitors.mjs";

    const DATASETS = [
      "iris.csv",
      "titanic.csv",
      "diamonds.csv",
      "airports.csv",
      "customers-100000.csv",
      "customers-100000.tsv",
    ];

    function nextFrame() {
      return new Promise((resolve) => requestAnimationFrame(resolve));
    }

    function getHeapMB() {
      return performance.memory ? performance.memory.usedJSHeapSize / (1024 * 1024) : 0;
    }

    async function measureRun(fn) {
      if (typeof window.gc === "function") {
        window.gc();
        window.gc();
      }
      // Let rAF and GC settle before measuring.
      await nextFrame();
      await nextFrame();

      const baseHeapMB = getHeapMB();
      let peakHeapMB = baseHeapMB;

      let running = true;
      let maxFrameDeltaMs = 0;
      let lastFrame = performance.now();

      const rafLoop = (now) => {
        const delta = now - lastFrame;
        if (delta > maxFrameDeltaMs) maxFrameDeltaMs = delta;
        lastFrame = now;
        const h = getHeapMB();
        if (h > peakHeapMB) peakHeapMB = h;
        if (running) requestAnimationFrame(rafLoop);
      };
      requestAnimationFrame(rafLoop);

      const t0 = performance.now();
      const rows = await fn();
      const wallMs = performance.now() - t0;
      const afterHeapMB = getHeapMB();
      if (afterHeapMB > peakHeapMB) peakHeapMB = afterHeapMB;

      // Wait two frames so any post-resolve deserialization flushes.
      await nextFrame();
      await nextFrame();
      running = false;

      const heapDeltaMB = Math.max(0, Number((peakHeapMB - baseHeapMB).toFixed(1)));
      return { wallMs, maxFrameDeltaMs, heapDeltaMB, rows };
    }

    function median(values) {
      const sorted = [...values].sort((a, b) => a - b);
      return sorted[Math.floor(sorted.length / 2)];
    }

    async function runMedian(runs, fn) {
      const results = [];
      for (let i = 0; i < runs; i++) {
        results.push(await measureRun(fn));
      }
      return {
        wallMs: median(results.map((r) => r.wallMs)),
        maxFrameDeltaMs: median(results.map((r) => r.maxFrameDeltaMs)),
        heapDeltaMB: median(results.map((r) => r.heapDeltaMB)),
        rows: results[results.length - 1].rows,
      };
    }

    function parsePapa(file, worker, delim) {
      return new Promise((resolve, reject) => {
        window.Papa.parse(file, {
          header: true,
          delimiter: delim,
          dynamicTyping: false,
          skipEmptyLines: true,
          worker,
          complete: (res) => resolve(res.data.length),
          error: (err) => reject(err),
        });
      });
    }

    window.__runBench = async () => {
      const results = [];

      for (const name of DATASETS) {
        const resp = await fetch("/datasets/" + name);
        const buf = await resp.arrayBuffer();
        const sizeBytes = buf.byteLength;
        const isTsv = name.endsWith(".tsv");
        const delim = isTsv ? "\\t" : ",";
        const makeFile = () => new File([buf], name, { type: isTsv ? "text/tab-separated-values" : "text/csv" });
        const warmRuns = sizeBytes > 5 * 1024 * 1024 ? 3 : 5;
        const supaOpts = { header: true, cast: false, cellDelimiter: delim };

        // 1. supacsv/client (auto: inline < 3 MB, warm Web Worker stream >= 3 MB)
        const usesWorker = sizeBytes >= 3 * 1024 * 1024;
        if (!usesWorker) {
          await parse(makeFile(), { ...supaOpts, worker: "auto" }); // JIT warm
          const res = await runMedian(warmRuns, async () => {
            const rows = await parse(makeFile(), { ...supaOpts, worker: "auto" });
            return rows.length;
          });
          results.push({ dataset: name, sizeBytes, mode: "supacsv/client", worker: false, ...res });
        } else {
          // Warm singleton worker once
          await stream(makeFile(), { ...supaOpts, worker: "auto" }, () => {});
          const res = await runMedian(warmRuns, async () => {
            let count = 0;
            await stream(makeFile(), { ...supaOpts, worker: "auto" }, () => {
              count++;
            });
            return count;
          });
          results.push({ dataset: name, sizeBytes, mode: "supacsv/client (worker)", worker: true, ...res });
        }

        terminateWorker();

        // 2. d3-dsv (main thread)
        const d3Parse = isTsv ? d3TsvParse : d3CsvParse;
        d3Parse(await makeFile().text()); // JIT warm
        const d3Main = await runMedian(warmRuns, async () => {
          const rows = d3Parse(await makeFile().text());
          return rows.length;
        });
        results.push({ dataset: name, sizeBytes, mode: "d3-dsv", worker: false, ...d3Main });

        // 3. PapaParse (main thread)
        await parsePapa(makeFile(), false, delim); // JIT warm
        const papaMain = await runMedian(warmRuns, () => parsePapa(makeFile(), false, delim));
        results.push({ dataset: name, sizeBytes, mode: "PapaParse (main)", worker: false, ...papaMain });

        // 4. PapaParse (worker: true)
        const papaWorker = await runMedian(Math.min(warmRuns, 3), () => parsePapa(makeFile(), true, delim));
        results.push({ dataset: name, sizeBytes, mode: "PapaParse (worker)", worker: true, ...papaWorker });

        // 5. @std/csv (main thread)
        stdCsvParse(await makeFile().text(), { skipFirstRow: true, separator: delim }); // JIT warm
        const stdMain = await runMedian(Math.min(warmRuns, 3), async () => {
          const rows = stdCsvParse(await makeFile().text(), { skipFirstRow: true, separator: delim });
          return rows.length;
        });
        results.push({ dataset: name, sizeBytes, mode: "@std/csv", worker: false, ...stdMain });

        // 6. csv (csv-parse/browser/esm/sync, main thread)
        csvSyncParse(await makeFile().text(), { columns: true, delimiter: delim }); // JIT warm
        const csvSyncMain = await runMedian(Math.min(warmRuns, 3), async () => {
          const rows = csvSyncParse(await makeFile().text(), { columns: true, delimiter: delim });
          return rows.length;
        });
        results.push({ dataset: name, sizeBytes, mode: "csv", worker: false, ...csvSyncMain });
      }

      return {
        userAgent: navigator.userAgent,
        results,
      };
    };
  </script>
</body>
</html>
`;

  fs.writeFileSync(path.join(TMP_DIR, "bench.html"), html, "utf8");
}

function startStaticServer() {
  return Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch(req) {
      const url = new URL(req.url);
      if (url.pathname.startsWith("/datasets/")) {
        const fileName = path.basename(url.pathname);
        const filePath = path.join(DATASETS_DIR, fileName);
        if (!fs.existsSync(filePath)) {
          return new Response("Not found", { status: 404 });
        }
        return new Response(Bun.file(filePath), {
          headers: { "content-type": "text/csv; charset=utf-8" },
        });
      }

      const rel = url.pathname === "/" ? "bench.html" : url.pathname.slice(1);
      const filePath = path.join(TMP_DIR, path.basename(rel));
      if (!fs.existsSync(filePath)) {
        return new Response("Not found", { status: 404 });
      }

      const ext = path.extname(filePath);
      const contentType =
        ext === ".html"
          ? "text/html; charset=utf-8"
          : ext === ".mjs" || ext === ".js"
            ? "application/javascript; charset=utf-8"
            : "application/octet-stream";

      return new Response(Bun.file(filePath), {
        headers: { "content-type": contentType },
      });
    },
  });
}

async function waitForDevToolsPort(stderr: ReadableStream<Uint8Array>): Promise<number> {
  const reader = stderr.getReader();
  const decoder = new TextDecoder();
  let buffer = "";

  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    const match = buffer.match(/DevTools listening on ws:\/\/127\.0\.0\.1:(\d+)\//);
    if (match?.[1]) {
      reader.releaseLock();
      return Number(match[1]);
    }
  }
  throw new Error(`Timed out waiting for Chrome DevTools port. Stderr:\n${buffer}`);
}

function formatSize(bytes: number): string {
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  return `${(bytes / 1024).toFixed(1)} KB`;
}

function formatTable(results: BenchMetric[]): void {
  const byDataset = new Map<string, BenchMetric[]>();
  for (const row of results) {
    const list = byDataset.get(row.dataset);
    if (list) list.push(row);
    else byDataset.set(row.dataset, [row]);
  }

  for (const [dataset, rows] of byDataset) {
    const size = formatSize(rows[0]!.sizeBytes);
    console.log(`\n=== ${dataset} (${size}, ${rows[0]!.rows.toLocaleString()} rows) ===`);
    console.log(
      `${"Mode".padEnd(28)} ${"Wall (ms)".padStart(11)} ${"Max rAF (ms)".padStart(14)} ${"Heap Δ (MB)".padStart(13)} ${"Rows".padStart(9)}`
    );
    console.log("-".repeat(80));
    for (const r of rows) {
      console.log(
        `${r.mode.padEnd(28)} ${r.wallMs.toFixed(2).padStart(11)} ${r.maxFrameDeltaMs.toFixed(1).padStart(14)} ${r.heapDeltaMB.toFixed(1).padStart(13)} ${String(r.rows).padStart(9)}`
      );
    }
  }
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const jsonIdx = args.indexOf("--json");
  const jsonPath = jsonIdx !== -1 ? args[jsonIdx + 1] : undefined;

  const chromeBin = findChromeBinary();
  await buildBenchBundle();

  const server = startStaticServer();
  const profileDir = fs.mkdtempSync(path.join(os.tmpdir(), "csvjs-chrome-"));

  const chrome = Bun.spawn(
    [
      chromeBin,
      "--headless=new",
      "--remote-debugging-port=0",
      `--user-data-dir=${profileDir}`,
      "--no-first-run",
      "--no-default-browser-check",
      "--disable-gpu",
      "--enable-precise-memory-info",
      "--js-flags=--expose-gc",
      "--disable-background-timer-throttling",
      "--disable-renderer-backgrounding",
      "--disable-backgrounding-occluded-windows",
      "about:blank",
    ],
    {
      stdout: "ignore",
      stderr: "pipe",
    }
  );

  let cdp: CDPClient | null = null;
  try {
    const debugPort = await waitForDevToolsPort(chrome.stderr);
    const targetsResp = await fetch(`http://127.0.0.1:${debugPort}/json/list`);
    const targets = (await targetsResp.json()) as Array<{
      type: string;
      webSocketDebuggerUrl?: string;
    }>;
    const pageTarget = targets.find((t) => t.type === "page" && t.webSocketDebuggerUrl);
    if (!pageTarget?.webSocketDebuggerUrl) {
      throw new Error(`No inspectable page target found: ${JSON.stringify(targets)}`);
    }

    cdp = await CDPClient.connect(pageTarget.webSocketDebuggerUrl);
    await cdp.send("Page.enable");
    await cdp.send("Runtime.enable");

    cdp.on("Runtime.exceptionThrown", (params) => {
      console.error("[Chrome exception]", JSON.stringify(params));
    });

    const loadPromise = new Promise<void>((resolve) => {
      cdp!.on("Page.loadEventFired", () => resolve());
    });

    await cdp.send("Page.navigate", {
      url: `http://127.0.0.1:${server.port}/bench.html`,
    });
    await loadPromise;

    const evalRes = await cdp.send("Runtime.evaluate", {
      expression: "window.__runBench()",
      awaitPromise: true,
      returnByValue: true,
    });

    if (evalRes.exceptionDetails) {
      throw new Error(`Benchmark failed in browser: ${JSON.stringify(evalRes.exceptionDetails)}`);
    }

    const value = (evalRes.result as { value?: { userAgent: string; results: BenchMetric[] } })
      ?.value;
    if (!value) {
      throw new Error("Empty benchmark result from Chrome");
    }

    console.log(`Browser: ${value.userAgent}`);
    formatTable(value.results);
    if (jsonPath) {
      fs.writeFileSync(jsonPath, JSON.stringify(value, null, 2), "utf8");
      console.log(`Wrote JSON to ${jsonPath}`);
    }
  } finally {
    cdp?.close();
    chrome.kill();
    await chrome.exited;
    server.stop(true);
    fs.rmSync(profileDir, { recursive: true, force: true });
    fs.rmSync(TMP_DIR, { recursive: true, force: true });
  }
}

await main();
