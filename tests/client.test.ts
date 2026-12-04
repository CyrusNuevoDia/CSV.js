import { afterEach, describe, expect, test } from "bun:test";
import { encode, parse, stream, terminateWorker } from "../src/client";
import { CSV } from "../src/index";

const WORKER_URL = new URL("../src/client-worker.ts", import.meta.url);

const SAMPLE_CSV = [
  "id,name,score,active,notes",
  '1,Alice,98.5,true,"hello, ""world"""',
  '2,Bob,42,false,"line1\nline2"',
  "3,Charlie,0,true,plain",
].join("\n");

const SAMPLE_TSV = [
  "id\tname\tscore\tactive",
  "1\tAlice\t98.5\ttrue",
  "2\tBob\t42\tfalse",
  "3\tCharlie\t0\ttrue",
].join("\n");

function generateLargeCSV(targetBytes: number): string {
  const header = "id,name,email,score,active\n";
  const row = "1001,Alice Example,alice@example.com,98.5,true\n";
  const count = Math.ceil((targetBytes - header.length) / row.length);
  return header + row.repeat(count);
}

afterEach(() => {
  terminateWorker();
});

describe("client parse & stream inputs", () => {
  test("parses string, Uint8Array, Blob, and File identically to CSV.parse", async () => {
    const expected = CSV.parse(SAMPLE_CSV, { header: true });
    const bytes = new TextEncoder().encode(SAMPLE_CSV);
    const blob = new Blob([bytes], { type: "text/csv" });
    const file = new File([bytes], "sample.csv", { type: "text/csv" });

    expect(await parse(SAMPLE_CSV, { header: true, worker: false })).toEqual(expected);
    expect(await parse(bytes, { header: true, worker: false })).toEqual(expected);
    expect(await parse(blob, { header: true, worker: false })).toEqual(expected);
    expect(await parse(file, { header: true, worker: false })).toEqual(expected);
  });

  test.each([
    ["\r", "a,b,c\r1,2,3\r\"x,y\",q,z\r", "rows"],
    ['"', 'a,b\ntext"before,data\nrow,"x"tail\n', "rows"],
    ["\n", "a,b,c\n1,2,3\n\"x,y\",q,z\n", "columns"],
  ] as const)("preserves byte parsing with %j as the cell delimiter", async (cellDelimiter, record, layout) => {
    const bytes = new TextEncoder().encode(record.repeat(Math.ceil(9000 / record.length)));
    const options = { cellDelimiter, layout, cast: false };
    const actual = await parse(new Blob([bytes]), options);
    const expected = CSV.parse(bytes, options);
    expect(actual.length).toBe(expected.length);
    expect(actual).toEqual(expected);
  });

  test("detects delimiters in bytes when UTF-8 spans the detection window", async () => {
    const bytes = new TextEncoder().encode("é".repeat(4500) + ";right\nx;y\n");
    bytes[bytes.length - 2] = 0xff;
    const options = { cast: false };
    expect(await parse(new Blob([bytes]), options)).toEqual(CSV.parse(bytes, options));
  });

  test("preserves a second BOM before a quoted inline header", async () => {
    const record = "1,2,3," + "x".repeat(2048) + "\n";
    const bytes = new TextEncoder().encode('\uFEFF\uFEFF"a,b",c\n' + record.repeat(130));
    for (const cast of [false, true]) {
      const options = { header: true, cast };
      expect(await parse(new Blob([bytes]), options)).toEqual(CSV.parse(bytes, options));
    }
  });

  test("keeps explicit stream headers fixed across bundled worker batches", async () => {
    const client: typeof import("../src/client") = await import(new URL("../dist/client.mjs", import.meta.url).href);
    const header = ["id", "text"];
    const bytes = new TextEncoder().encode(("1," + "x".repeat(400) + "\n").repeat(8192));
    const options = { header, cast: false };
    const expected = CSV.parse(bytes, { ...options, limit: 1 })[0];
    let count = 0;
    let last: unknown;
    try {
      await client.stream(new Blob([bytes]), options, row => {
        if (count++ === 0) header[0] = "changed";
        last = row;
      });
      expect(count).toBe(8192);
      expect(last).toEqual(expected);
    } finally {
      client.terminateWorker();
    }
  });

  test("streams string, Uint8Array, Blob, and File in both for-await and callback modes", async () => {
    const expected = CSV.parse(SAMPLE_CSV, { header: true });
    const bytes = new TextEncoder().encode(SAMPLE_CSV);
    const blob = new Blob([bytes], { type: "text/csv" });
    const file = new File([bytes], "sample.csv", { type: "text/csv" });

    for (const input of [SAMPLE_CSV, bytes, blob, file]) {
      const iterRows: unknown[] = [];
      for await (const row of stream(input, { header: true, worker: false })) {
        iterRows.push(row);
      }
      expect(iterRows).toEqual(expected);

      const cbRows: unknown[] = [];
      const cbIndices: number[] = [];
      await stream(input, { header: true, worker: false }, (row, idx) => {
        cbRows.push(row);
        cbIndices.push(idx);
      });
      expect(cbRows).toEqual(expected);
      expect(cbIndices).toEqual([0, 1, 2]);
    }

    // Callback-only overload (no options)
    const noOptsRows: unknown[] = [];
    await stream(SAMPLE_CSV, (row) => {
      noOptsRows.push(row);
    });
    expect(noOptsRows).toEqual(CSV.parse(SAMPLE_CSV));
  });

  test("exact parity with CSV.parse on quoted/unquoted CSV and TSV in worker mode", async () => {
    const expectedCSV = CSV.parse(SAMPLE_CSV, { header: true });
    const expectedCSVArrays = CSV.parse(SAMPLE_CSV);
    const expectedTSV = CSV.parse(SAMPLE_TSV, { header: true });

    const csvFile = new File([SAMPLE_CSV], "sample.csv", { type: "text/csv" });
    const tsvBytes = new TextEncoder().encode(SAMPLE_TSV);

    expect(
      await parse(csvFile, { header: true, worker: true, workerUrl: WORKER_URL })
    ).toEqual(expectedCSV);
    expect(
      await parse(SAMPLE_CSV, { worker: true, workerUrl: WORKER_URL })
    ).toEqual(expectedCSVArrays);
    expect(
      await parse(tsvBytes, { header: true, worker: true, workerUrl: WORKER_URL })
    ).toEqual(expectedTSV);

    // Caller-owned Uint8Array must NOT be detached after worker transfer
    expect(tsvBytes.byteLength).toBeGreaterThan(0);
    expect(tsvBytes.buffer.byteLength).toBeGreaterThan(0);
  });
});

describe("worker auto-routing & fallbacks", () => {
  test("auto mode runs < 3 MB on main thread even when Worker is undefined", async () => {
    const origWorker = globalThis.Worker;
    let workerConstructed = false;
    try {
      (globalThis as Record<string, unknown>).Worker = undefined;
      const result = await parse(SAMPLE_CSV, { header: true, worker: "auto" });
      expect(result).toEqual(CSV.parse(SAMPLE_CSV, { header: true }));

      // Also verify with a spy constructor that < 1 MB never spawns a Worker
      (globalThis as Record<string, unknown>).Worker = class SpyWorker {
        constructor() {
          workerConstructed = true;
          throw new Error("should not spawn");
        }
      };
      const result2 = await parse(SAMPLE_CSV, { header: true, worker: "auto" });
      expect(result2).toEqual(CSV.parse(SAMPLE_CSV, { header: true }));
      expect(workerConstructed).toBe(false);
    } finally {
      (globalThis as Record<string, unknown>).Worker = origWorker;
    }
  });

  test("auto mode offloads >= 3 MB payloads to Worker and matches CSV.parse", async () => {
    const largeCSV = generateLargeCSV(3.1 * 1024 * 1024);
    const blob = new Blob([largeCSV], { type: "text/csv" });
    expect(blob.size).toBeGreaterThanOrEqual(3 * 1024 * 1024);

    let spawned = 0;
    const OrigWorker = globalThis.Worker;
    try {
      (globalThis as Record<string, unknown>).Worker = class TrackingWorker extends OrigWorker {
        constructor(url: string | URL, opts?: WorkerOptions) {
          super(url, opts);
          spawned++;
        }
      };

      const rows = await parse(blob, {
        header: true,
        worker: "auto",
        workerUrl: WORKER_URL,
      });
      expect(spawned).toBeGreaterThanOrEqual(2);
      expect(spawned).toBeLessThanOrEqual(8);
      const poolSize = spawned;
      expect(rows.length).toBeGreaterThan(20_000);
      expect(rows[0]).toEqual({
        id: 1001,
        name: "Alice Example",
        email: "alice@example.com",
        score: 98.5,
        active: true,
      });

      // Second call reuses the warm worker pool without spawning additional workers
      const rows2 = await parse(blob, {
        header: true,
        worker: "auto",
        workerUrl: WORKER_URL,
      });
      expect(spawned).toBe(poolSize);
      expect(rows2.length).toBe(rows.length);
    } finally {
      (globalThis as Record<string, unknown>).Worker = OrigWorker;
    }
  });

  test("worker: true throws clear errors when Worker is unavailable or cast has functions", async () => {
    const origWorker = globalThis.Worker;
    try {
      (globalThis as Record<string, unknown>).Worker = undefined;
      await expect(parse(SAMPLE_CSV, { worker: true })).rejects.toThrow(/Web Workers/i);
    } finally {
      (globalThis as Record<string, unknown>).Worker = origWorker;
    }

    await expect(
      parse(SAMPLE_CSV, {
        worker: true,
        workerUrl: WORKER_URL,
        cast: ["Number", (v: string) => v.toUpperCase()],
      })
    ).rejects.toThrow(/cast functions/i);
  });

  test("non-cloneable custom cast function falls back cleanly to main thread in auto mode", async () => {
    const rows = await parse(SAMPLE_CSV, {
      header: true,
      worker: 1, // below payload size, would normally use worker
      workerUrl: WORKER_URL,
      cast: [
        "Number",
        (v: string) => v.toUpperCase(),
        "Number",
        "Boolean",
        "String",
      ],
    });

    expect(rows[0]).toEqual({
      id: 1,
      name: "ALICE",
      score: 98.5,
      active: true,
      notes: 'hello, "world"',
    });
  });

  test("auto mode falls back to main thread when new Worker() throws (e.g. strict CSP)", async () => {
    const origWorker = globalThis.Worker;
    try {
      (globalThis as Record<string, unknown>).Worker = class BlockedWorker {
        constructor() {
          throw new Error("Blocked by CSP");
        }
      };

      const rows = await parse(SAMPLE_CSV, {
        header: true,
        worker: 1,
        workerUrl: WORKER_URL,
      });
      expect(rows).toEqual(CSV.parse(SAMPLE_CSV, { header: true }));
    } finally {
      (globalThis as Record<string, unknown>).Worker = origWorker;
    }
  });
});

describe("worker streaming, lifecycle, and AbortSignal", () => {
  test("worker stream yields all rows in batches and supports early break", async () => {
    const csv = generateLargeCSV(250_000); // ~5,000+ rows (> 2 batches of 2000)
    const expected = CSV.parse(csv, { header: true });

    const streamed: unknown[] = [];
    for await (const row of stream(csv, {
      header: true,
      worker: true,
      workerUrl: WORKER_URL,
    })) {
      streamed.push(row);
    }
    expect(streamed.length).toBe(expected.length);
    expect(streamed[0]).toEqual(expected[0]);
    expect(streamed[streamed.length - 1]).toEqual(expected[expected.length - 1]);

    // Early break
    const partial: unknown[] = [];
    for await (const row of stream(csv, {
      header: true,
      worker: true,
      workerUrl: WORKER_URL,
    })) {
      partial.push(row);
      if (partial.length === 5) break;
    }
    expect(partial.length).toBe(5);
    expect(partial).toEqual(expected.slice(0, 5));

    // Callback mode over worker
    let count = 0;
    await stream(
      new Blob([csv]),
      { header: true, worker: true, workerUrl: WORKER_URL },
      (_row, idx) => {
        expect(idx).toBe(count);
        count++;
      }
    );
    expect(count).toBe(expected.length);
  });

  test("supports concurrent requests on the warm singleton worker", async () => {
    const [a, b] = await Promise.all([
      parse(SAMPLE_CSV, { header: true, worker: true, workerUrl: WORKER_URL }),
      parse(SAMPLE_TSV, { header: true, worker: true, workerUrl: WORKER_URL }),
    ]);

    expect(a).toEqual(CSV.parse(SAMPLE_CSV, { header: true }));
    expect(b).toEqual(CSV.parse(SAMPLE_TSV, { header: true }));
  });

  test("terminateWorker() and idleTimeoutMs auto-terminate cleanly", async () => {
    let spawned = 0;
    let terminated = 0;
    const OrigWorker = globalThis.Worker;

    try {
      (globalThis as Record<string, unknown>).Worker = class LifecycleWorker extends OrigWorker {
        constructor(url: string | URL, opts?: WorkerOptions) {
          super(url, opts);
          spawned++;
        }
        override terminate(): void {
          terminated++;
          super.terminate();
        }
      };

      // 1. Auto-terminate after idleTimeoutMs
      await parse(SAMPLE_CSV, {
        worker: true,
        workerUrl: WORKER_URL,
        idleTimeoutMs: 50,
      });
      expect(spawned).toBe(1);
      expect(terminated).toBe(0);

      await Bun.sleep(100);
      expect(terminated).toBe(1);

      // 2. Spawns fresh worker after auto-terminate, then explicit terminateWorker()
      await parse(SAMPLE_CSV, {
        worker: true,
        workerUrl: WORKER_URL,
        idleTimeoutMs: 10_000,
      });
      expect(spawned).toBe(2);
      expect(terminated).toBe(1);

      terminateWorker();
      expect(terminated).toBe(2);
    } finally {
      (globalThis as Record<string, unknown>).Worker = OrigWorker;
    }
  });

  test("AbortSignal rejects already-aborted and in-flight worker requests", async () => {
    // Already aborted
    const aborted = new AbortController();
    aborted.abort();

    await expect(
      parse(SAMPLE_CSV, { signal: aborted.signal, worker: false })
    ).rejects.toMatchObject({ name: "AbortError" });

    await expect(
      parse(SAMPLE_CSV, {
        signal: aborted.signal,
        worker: true,
        workerUrl: WORKER_URL,
      })
    ).rejects.toMatchObject({ name: "AbortError" });

    // In-flight worker parse abort
    const largeCSV = generateLargeCSV(2 * 1024 * 1024);
    const controller = new AbortController();
    const promise = parse(largeCSV, {
      header: true,
      worker: true,
      workerUrl: WORKER_URL,
      signal: controller.signal,
    });
    controller.abort();

    await expect(promise).rejects.toMatchObject({ name: "AbortError" });

    // Worker can still be used for subsequent requests after abort
    const recovered = await parse(SAMPLE_CSV, {
      header: true,
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(recovered).toEqual(CSV.parse(SAMPLE_CSV, { header: true }));
  });
});

describe("multi-worker File.slice() pool", () => {
  function generateIndexedLargeCSV(
    targetBytes: number,
    options: { quoted?: boolean; multiline?: boolean; mixedScoreAtEnd?: boolean } = {}
  ): string {
    const lines: string[] = ["id,name,score,active,notes"];
    let bytes = lines[0]!.length + 1;
    let i = 0;
    while (bytes < targetBytes) {
      const score =
        options.mixedScoreAtEnd && bytes > targetBytes * 0.85 && i % 100 === 0
          ? "N/A"
          : (i * 0.5).toFixed(1);
      const active = i % 2 === 0 ? "true" : "false";
      let notes = `row-${i}-plain`;
      if (options.multiline && i % 4 === 0) {
        notes = `"multi ${i}\nline2 ""quoted""\nline3,end"`;
      } else if (options.quoted && i % 3 === 0) {
        notes = `"hello, ""world"" ${i}"`;
      }
      const line = `${i},User ${i},${score},${active},${notes}`;
      lines.push(line);
      bytes += line.length + 1;
      i++;
    }
    return lines.join("\n") + "\n";
  }

  test("parse() and stream() match CSV.parse exactly on >3 MB unquoted & quoted Blob/Uint8Array", async () => {
    const text = generateIndexedLargeCSV(3.2 * 1024 * 1024, { quoted: true });
    const bytes = new TextEncoder().encode(text);
    const file = new File([bytes], "large-quoted.csv", { type: "text/csv" });
    const expected = CSV.parse<Record<string, unknown>>(bytes, { header: true, cast: true });

    // Parallel Blob parse
    const parsedFile = await parse<Record<string, unknown>>(file, {
      header: true,
      cast: true,
      worker: "auto",
      workerUrl: WORKER_URL,
    });
    expect(parsedFile.length).toBe(expected.length);
    expect(parsedFile[0]).toEqual(expected[0]);
    expect(parsedFile[Math.floor(expected.length / 2)]).toEqual(
      expected[Math.floor(expected.length / 2)]
    );
    expect(parsedFile[expected.length - 1]).toEqual(expected[expected.length - 1]);

    // Parallel Uint8Array parse (cast: false) — caller buffer must stay intact
    const expectedRaw = CSV.parse<Record<string, unknown>>(bytes, { header: true, cast: false });
    const parsedU8 = await parse<Record<string, unknown>>(bytes, {
      header: true,
      cast: false,
      worker: "auto",
      workerUrl: WORKER_URL,
    });
    expect(parsedU8.length).toBe(expectedRaw.length);
    expect(parsedU8[0]).toEqual(expectedRaw[0]);
    expect(parsedU8[expectedRaw.length - 1]).toEqual(expectedRaw[expectedRaw.length - 1]);
    expect(bytes.byteLength).toBeGreaterThan(3 * 1024 * 1024);

    // Parallel ordered stream() on File
    const streamed: Record<string, unknown>[] = [];
    for await (const row of stream<Record<string, unknown>>(file, {
      header: true,
      cast: true,
      worker: "auto",
      workerUrl: WORKER_URL,
    })) {
      streamed.push(row);
    }
    expect(streamed.length).toBe(expected.length);
    // Verify strict file ordering across all rows
    for (let i = 0; i < expected.length; i += 997) {
      expect(streamed[i]).toEqual(expected[i]);
    }
    expect(streamed[expected.length - 1]).toEqual(expected[expected.length - 1]);
  });

  test("multiline quoted fields straddling slice boundaries fall back seamlessly with exact parity", async () => {
    const text = generateIndexedLargeCSV(3.2 * 1024 * 1024, { multiline: true });
    const bytes = new TextEncoder().encode(text);
    const blob = new Blob([bytes], { type: "text/csv" });
    const expected = CSV.parse<Record<string, unknown>>(bytes, { header: true, cast: true });

    const parsed = await parse<Record<string, unknown>>(blob, {
      header: true,
      cast: true,
      worker: "auto",
      workerUrl: WORKER_URL,
    });
    expect(parsed.length).toBe(expected.length);
    for (let i = 0; i < expected.length; i += 503) {
      expect(parsed[i]).toEqual(expected[i]);
    }
    expect(parsed[expected.length - 1]).toEqual(expected[expected.length - 1]);

    const streamed: Record<string, unknown>[] = [];
    for await (const row of stream<Record<string, unknown>>(blob, {
      header: true,
      cast: true,
      worker: "auto",
      workerUrl: WORKER_URL,
    })) {
      streamed.push(row);
    }
    expect(streamed.length).toBe(expected.length);
    for (let i = 0; i < expected.length; i += 503) {
      expect(streamed[i]).toEqual(expected[i]);
    }
    expect(streamed[expected.length - 1]).toEqual(expected[expected.length - 1]);
  });

  test("layout: 'columns' merges Float64Array and mixed-type promotion across slices accurately", async () => {
    const text = generateIndexedLargeCSV(3.2 * 1024 * 1024, {
      quoted: true,
      mixedScoreAtEnd: true,
    });
    const bytes = new TextEncoder().encode(text);
    const blob = new Blob([bytes], { type: "text/csv" });

    const expected = CSV.parse(bytes, {
      header: true,
      cast: true,
      layout: "columns",
    }) as Record<string, Float64Array | unknown[]>;

    const actual = (await parse(blob, {
      header: true,
      cast: true,
      layout: "columns",
      worker: "auto",
      workerUrl: WORKER_URL,
    })) as unknown as Record<string, Float64Array | unknown[]>;

    // `id` is pure numeric across all slices -> stays Float64Array
    expect(actual.id).toBeInstanceOf(Float64Array);
    expect(actual.id!.length).toBe(expected.id!.length);
    expect(actual.id![0]).toBe(expected.id![0]);
    expect(actual.id![actual.id!.length - 1]).toBe(expected.id![expected.id!.length - 1]);

    // `score` is numeric in early slices and has "N/A" near EOF -> promoted cleanly to Array
    expect(Array.isArray(actual.score)).toBe(true);
    expect(actual.score!.length).toBe(expected.score!.length);
    expect(actual.score![0]).toBe(expected.score![0]);
    expect(actual.score![actual.score!.length - 1]).toBe(
      expected.score![expected.score!.length - 1]
    );

    // Column projection with layout: "columns"
    const expectedProj = CSV.parse(bytes, {
      header: true,
      cast: true,
      layout: "columns",
      columns: ["id", "notes"],
    }) as Record<string, Float64Array | unknown[]>;
    const actualProj = (await parse(blob, {
      header: true,
      cast: true,
      layout: "columns",
      columns: ["id", "notes"],
      worker: "auto",
      workerUrl: WORKER_URL,
    })) as unknown as Record<string, Float64Array | unknown[]>;
    expect(Object.keys(actualProj)).toEqual(["id", "notes"]);
    expect(actualProj.id).toBeInstanceOf(Float64Array);
    expect(actualProj.id!.length).toBe(expectedProj.id!.length);
    expect(actualProj.notes![actualProj.notes!.length - 1]).toBe(
      expectedProj.notes![expectedProj.notes!.length - 1]
    );
  });

  test("skip/limit, AbortSignal, and terminateWorker() behave cleanly on >3 MB payloads", async () => {
    const text = generateIndexedLargeCSV(3.1 * 1024 * 1024);
    const bytes = new TextEncoder().encode(text);
    const blob = new Blob([bytes], { type: "text/csv" });

    // skip + limit parity
    const expectedSlice = CSV.parse(bytes, {
      header: true,
      cast: true,
      skip: 500,
      limit: 25,
    });
    const actualSlice = await parse(blob, {
      header: true,
      cast: true,
      skip: 500,
      limit: 25,
      worker: "auto",
      workerUrl: WORKER_URL,
    });
    expect(actualSlice).toEqual(expectedSlice);

    // In-flight AbortSignal on multi-worker parse
    const controller = new AbortController();
    const abortedParse = parse(blob, {
      header: true,
      worker: "auto",
      workerUrl: WORKER_URL,
      signal: controller.signal,
    });
    controller.abort();
    await expect(abortedParse).rejects.toMatchObject({ name: "AbortError" });

    // terminateWorker() terminates every spawned worker in the pool
    let spawned = 0;
    let terminated = 0;
    const OrigWorker = globalThis.Worker;
    try {
      (globalThis as Record<string, unknown>).Worker = class PoolTracker extends OrigWorker {
        constructor(url: string | URL, opts?: WorkerOptions) {
          super(url, opts);
          spawned++;
        }
        override terminate(): void {
          terminated++;
          super.terminate();
        }
      };

      await parse(blob, {
        header: true,
        worker: "auto",
        workerUrl: WORKER_URL,
      });
      expect(spawned).toBeGreaterThanOrEqual(2);
      expect(terminated).toBe(0);

      terminateWorker();
      expect(terminated).toBe(spawned);
    } finally {
      (globalThis as Record<string, unknown>).Worker = OrigWorker;
    }
  });
});

describe("client worker transport regressions", () => {
  const worker = { worker: true, workerUrl: WORKER_URL } as const;

  test("a paused consumer holds the pool until the last slice is delivered", async () => {
    const count = 115_000;
    const record = "one,two,three,4,5,6,seven,eight,nine,10";
    const file = new Blob([(record + "\n").repeat(count)]);
    let received = 0;
    for await (const row of stream(file, { ...worker, cast: false, idleTimeoutMs: 0 })) {
      received++;
      if (received === 1) await Bun.sleep(120);
      if (received === count) expect(row.join(",")).toBe(record);
    }
    expect(received).toBe(count);
  });

  test("abort and callback errors stop delivery inside a worker batch", async () => {
    const file = new Blob([generateLargeCSV(4 * 1024 * 1024)]);
    const signal = new AbortController();
    let received = 0;
    await expect(stream(file, { ...worker, signal: signal.signal }, () => {
      if (++received === 3) signal.abort();
    })).rejects.toMatchObject({ name: "AbortError" });
    expect(received).toBe(3);

    const inFlight = new AbortController();
    const reason = new Error("cancel this parse");
    const reading = parse(file, { ...worker, signal: inFlight.signal });
    const timer = setTimeout(() => inFlight.abort(reason), 2);
    try {
      await expect(reading).rejects.toBe(reason);
    } finally {
      clearTimeout(timer);
    }

    const failure = new Error("consumer stopped");
    received = 0;
    await expect(stream(file, { workerUrl: WORKER_URL }, () => {
      if (++received === 3) throw failure;
    })).rejects.toBe(failure);
    expect(received).toBe(3);
    expect(await parse(SAMPLE_TSV, worker)).toEqual(CSV.parse(SAMPLE_TSV));
  });

  test("transfers only the input view and keeps its caller-owned backing buffer intact", async () => {
    for (const text of [SAMPLE_CSV, generateLargeCSV(3.2 * 1024 * 1024)]) {
      const parent = Buffer.from("prefix" + text + "suffix");
      const view = parent.subarray(6, parent.length - 6);
      const expected = CSV.parse(view, { header: true });
      const actual = await parse(view, { ...worker, header: true });
      expect(actual).toEqual(expected);
      expect(parent.toString("utf8", 0, 6)).toBe("prefix");
      expect(parent.toString("utf8", parent.length - 6)).toBe("suffix");
      expect(view.toString()).toBe(text);
    }
  });

  test("pooled columns preserve wide strings, embedded NUL and mixed dictionary values", async () => {
    const padding = "é".repeat(270);
    const rows = ["__proto__,label,text,mixed,numeric"];
    for (let i = 0; i < 12_000; i++) {
      const label = i < 6_000 ? "repeat" : "label-" + i;
      const mixed = ["0", "-0", "one", "true"][i % 4];
      rows.push(`${i},${label},${padding}\0🌲${i},${mixed},${i % 2 ? "-0" : "0"}`);
    }
    const data = new TextEncoder().encode(rows.join("\n"));
    const core = { header: true, cast: true, layout: "columns" } as const;
    const expected = CSV.parse(data, core);
    const actual = await parse(new Blob([data]), { ...core, ...worker });
    expect(Object.hasOwn(actual, "__proto__")).toBe(true);
    expect<unknown>(actual).toEqual(expected);
  });

  test("a BOM after the header cannot turn literal quotes into a multiline field", async () => {
    const large = "0,1," + "p".repeat(130) + "\n";
    const text = 'a,b,c\n\uFEFF"multi\nline",b,c\n' + large.repeat(24_500);
    const bytes = new TextEncoder().encode(text);
    const file = new Blob([bytes]);
    const core = { header: true, cast: false } as const;
    const expected = CSV.parse(bytes, core);
    expect(await parse(file, { ...worker, ...core })).toEqual(expected);
    const columns = { ...core, layout: "columns" } as const;
    expect<unknown>(await parse(file, { ...worker, ...columns })).toEqual(CSV.parse(bytes, columns));
    const streamed: unknown[] = [];
    await stream(file, { ...worker, ...core }, row => streamed.push(row));
    expect(streamed).toEqual(expected);
  });

  test("streams small byte inputs with the same field-level BOM semantics as parse", async () => {
    const bytes = new TextEncoder().encode("id,value\n" + "1,façade,\uFEFFvalue\n".repeat(300));
    const expected = CSV.parse(bytes, { cast: false });
    for (const options of [{ worker: false } as const, worker]) {
      const received: unknown[] = [];
      await stream(new Blob([bytes]), { ...options, cast: false }, row => received.push(row));
      expect(received).toEqual(expected);
      const iterated: unknown[] = [];
      for await (const row of stream(bytes, { ...options, cast: false })) iterated.push(row);
      expect(iterated).toEqual(expected);
    }
  });

  test("custom byte separators retain field BOM and skip semantics across streamed chunks", async () => {
    const input = new TextEncoder().encode("ignore||a@@b||" + '1@@"\uFEFFé||note"||'.repeat(8_000));
    for (const options of [{ worker: false } as const, worker]) {
      const core = { header: true, cast: false, cellDelimiter: "@@", lineDelimiter: "||", skip: 1 } as const;
      const expected = CSV.parse(input, core);
      const rows: unknown[] = [];
      await stream(new Blob([input]), { ...options, ...core }, (row) => rows.push(row));
      expect(rows).toEqual(expected);
    }
  });

  test("whitespace-only spans of a nonblank file retain their rows across worker ranges", async () => {
    const bytes = new TextEncoder().encode("x\n" + (" ".repeat(150) + "\n").repeat(23_000) + "z\n");
    const input = new Blob([bytes]);
    const core = { header: true, cast: false } as const;
    const expected = CSV.parse(bytes, core);
    expect(await parse(input, { ...core, ...worker })).toEqual(expected);
    const columns = { ...core, layout: "columns" } as const;
    expect<unknown>(await parse(input, { ...columns, ...worker })).toEqual(CSV.parse(bytes, columns));
    const rows: unknown[] = [];
    await stream(input, { ...core, ...worker }, row => rows.push(row));
    expect(rows).toEqual(expected);
  });

  test("singleton workers detect delimiters from the same bytes as CSV.parse", async () => {
    const data = new TextEncoder().encode("é".repeat(5_000) + ";b\n" + "x;y\n".repeat(15_000));
    const expected = CSV.parse(data, { cast: false });
    expect(await parse(data, { ...worker, cast: false })).toEqual(expected);
    const rows: unknown[] = [];
    await stream(data, { ...worker, cast: false }, row => rows.push(row));
    expect(rows).toEqual(expected);
  });
});

describe("client encode() returning Promise<Blob>", () => {
  test("encodes arrays of objects and arrays with exact CSV.encode parity and MIME types", async () => {
    const objects = [
      { id: 1, name: 'Alice "A"', score: 98.5, active: true, notes: null },
      { id: 2, name: "Bob, Jr.", score: 42, active: false, notes: "line1\nline2" },
      { id: 3, name: "日本語", score: 0, active: true, notes: "plain" },
    ];
    const expectedCsv = CSV.encode(objects, { header: true, lineDelimiter: "\n" });
    const expectedTsv = CSV.encode(objects, {
      header: true,
      cellDelimiter: "\t",
      lineDelimiter: "\n",
    });

    for (const workerMode of [false, "auto", true] as const) {
      const csvBlob = await encode(objects, {
        header: true,
        lineDelimiter: "\n",
        worker: workerMode,
        workerUrl: WORKER_URL,
      });
      expect(csvBlob).toBeInstanceOf(Blob);
      expect(csvBlob.type).toBe("text/csv;charset=utf-8");
      expect(await csvBlob.text()).toBe(expectedCsv);

      const tsvBlob = await encode(objects, {
        header: true,
        cellDelimiter: "\t",
        lineDelimiter: "\n",
        worker: workerMode,
        workerUrl: WORKER_URL,
      });
      expect(tsvBlob.type).toBe("text/tab-separated-values;charset=utf-8");
      expect(await tsvBlob.text()).toBe(expectedTsv);
    }

    const arrays = [
      [1, 'a"b', true, null],
      [2, "c,d", false, 3.14],
    ];
    const expectedArr = CSV.encode(arrays, { header: ["id", "val", "flag", "num"] });
    const arrBlob = await encode(arrays, {
      header: ["id", "val", "flag", "num"],
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(await arrBlob.text()).toBe(expectedArr);

    const emptyBlob = await encode([], { header: true });
    expect(emptyBlob.size).toBe(0);
    expect(emptyBlob.type).toBe("text/csv;charset=utf-8");
  });

  test("encodes multi-chunk (>5000 rows) arrays with exact parity across worker pool and time-sliced main thread", async () => {
    const rows = Array.from({ length: 5500 }, (_, i) =>
      i % 2 === 0
        ? { id: i, name: `User "${i}"`, city: "San Francisco", active: i % 3 === 0 }
        : { active: i % 3 === 0, city: "New, York", name: `User ${i}`, id: i }
    );
    const expected = CSV.encode(rows, { header: true, lineDelimiter: "\n" });

    const blobAuto = await encode(rows, {
      header: true,
      lineDelimiter: "\n",
      worker: "auto",
      workerUrl: WORKER_URL,
    });
    expect(blobAuto.type).toBe("text/csv;charset=utf-8");
    expect(await blobAuto.text()).toBe(expected);

    const blobMain = await encode(rows, {
      header: true,
      lineDelimiter: "\n",
      worker: false,
    });
    expect(await blobMain.text()).toBe(expected);
  });

  test("encodes sync Iterable and AsyncIterable inputs in both main-thread and worker modes", async () => {
    const rows = Array.from({ length: 2600 }, (_, i) => ({
      idx: i,
      label: i % 10 === 0 ? `quoted "val" ${i}` : `val-${i}`,
      ok: i % 2 === 0,
    }));
    const expected = CSV.encode(rows, { header: true, lineDelimiter: "\n" });

    function* syncGen() {
      for (const r of rows) yield r;
    }
    async function* asyncGen() {
      for (const r of rows) yield r;
    }

    const syncMain = await encode(syncGen(), { header: true, lineDelimiter: "\n", worker: false });
    expect(await syncMain.text()).toBe(expected);

    const syncWorker = await encode(syncGen(), {
      header: true,
      lineDelimiter: "\n",
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(await syncWorker.text()).toBe(expected);

    const asyncMain = await encode(asyncGen(), { header: true, lineDelimiter: "\n", worker: false });
    expect(await asyncMain.text()).toBe(expected);

    const asyncWorker = await encode(asyncGen(), {
      header: true,
      lineDelimiter: "\n",
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(await asyncWorker.text()).toBe(expected);

    async function* emptyAsync() {
      // yields nothing
    }
    const emptyRes = await encode(emptyAsync(), {
      header: true,
      delimiter: "\t",
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(emptyRes.size).toBe(0);
    expect(emptyRes.type).toBe("text/tab-separated-values;charset=utf-8");
  });

  test("handles custom cast functions, AbortSignal, strict worker errors, and invalid input", async () => {
    const rows = [
      { id: 1, name: "alice" },
      { id: 2, name: "bob" },
    ];
    const castOpt = ["Primitive", (v: unknown) => `"${String(v).toUpperCase()}"`] as const;
    const expected = CSV.encode(rows, { header: true, cast: castOpt, lineDelimiter: "\n" });

    // auto falls back cleanly to main thread when cast has functions
    const autoBlob = await encode(rows, {
      header: true,
      cast: castOpt,
      lineDelimiter: "\n",
      worker: "auto",
      workerUrl: WORKER_URL,
    });
    expect(await autoBlob.text()).toBe(expected);

    // worker: true throws on custom cast function
    await expect(
      encode(rows, { header: true, cast: castOpt, worker: true, workerUrl: WORKER_URL })
    ).rejects.toThrow("Custom cast functions cannot be used with worker: true");

    // AbortSignal rejects already-aborted requests
    const preAborted = new AbortController();
    preAborted.abort();
    await expect(encode(rows, { signal: preAborted.signal })).rejects.toMatchObject({
      name: "AbortError",
    });

    // Invalid input throws Incompatible format!
    await expect(encode("not-an-array" as unknown as never)).rejects.toThrow(
      "Incompatible format!"
    );
    await expect(encode({} as unknown as never)).rejects.toThrow("Incompatible format!");
    await expect(encode({ a: 123 } as unknown as never)).rejects.toThrow("Incompatible format!");
  });

  test("encodes CSVColumnarResult with 100% byte-for-byte parity across core CSV.encode, main-thread, and worker pool", async () => {
    const rowCount = 6500;
    const rows = Array.from({ length: rowCount }, (_, i) => ({
      id: i,
      price: Number((i * 1.25 + 0.5).toFixed(2)),
      category: i % 11 === 0 ? `cat, "quoted" ${i}` : `cat-${i % 7}`,
      active: i % 2 === 0,
      note: i % 17 === 0 ? null : `row\n${i}`,
    }));

    const expected = CSV.encode(rows, { header: true, lineDelimiter: "\n" });
    const columnar = CSV.parse(expected, { header: true, cast: true, layout: "columns" });
    expect(columnar.id).toBeInstanceOf(Float64Array);
    expect(columnar.price).toBeInstanceOf(Float64Array);

    // Core CSV.encode(columnar) exact parity (including round-trip + explicit header reorder + callback)
    const rowsFromRoundTrip = CSV.parse<Record<string, unknown>>(expected, {
      header: true,
      cast: true,
    });
    const expectedFromParsed = CSV.encode(rowsFromRoundTrip, { header: true, lineDelimiter: "\n" });
    expect(CSV.encode(columnar, { header: true, lineDelimiter: "\n" })).toBe(expectedFromParsed);

    const reorderedExpected = CSV.encode(rowsFromRoundTrip, {
      header: ["category", "price", "id"],
      lineDelimiter: "\n",
    });
    expect(
      CSV.encode(columnar, { header: ["category", "price", "id"], lineDelimiter: "\n" })
    ).toBe(reorderedExpected);

    const streamedLines: string[] = [];
    new CSV(columnar, { header: true, lineDelimiter: "\n" }).forEach((line: string) => {
      streamedLines.push(line);
    });
    expect(streamedLines.join("\n")).toBe(expectedFromParsed);

    // Client encode() main-thread time-sliced
    const blobMain = await encode(columnar, {
      header: true,
      lineDelimiter: "\n",
      worker: false,
    });
    expect(await blobMain.text()).toBe(expectedFromParsed);

    // Client encode() multi-worker pool (zero-copy Float64Array transfer)
    const blobWorker = await encode(columnar, {
      header: true,
      lineDelimiter: "\n",
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(await blobWorker.text()).toBe(expectedFromParsed);

    // Caller Float64Array buffers must NOT be detached after worker transfer
    expect((columnar.id as Float64Array).byteLength).toBe(rowCount * 8);
    expect((columnar.id as Float64Array)[rowCount - 1]).toBe(rowCount - 1);

    // Empty columnar object with empty arrays returns empty Blob
    const emptyColBlob = await encode({ a: new Float64Array(0), b: [] }, { header: true });
    expect(emptyColBlob.size).toBe(0);
  });

  test("onProgress reports monotonic progress across inline, time-sliced, worker pool, columnar, and iterables", async () => {
    const assertMonotonic = (
      events: Array<{
        completedRows: number;
        totalRows?: number;
        encodedBytes: number;
        ratio?: number;
      }>,
      expectedRows: number,
      expectedBytes: number,
      expectTotal: boolean
    ) => {
      expect(events.length).toBeGreaterThan(0);
      for (let i = 0; i < events.length; i++) {
        const ev = events[i]!;
        expect(ev.completedRows).toBeGreaterThan(0);
        expect(ev.encodedBytes).toBeGreaterThan(0);
        if (i > 0) {
          expect(ev.completedRows).toBeGreaterThanOrEqual(events[i - 1]!.completedRows);
          expect(ev.encodedBytes).toBeGreaterThanOrEqual(events[i - 1]!.encodedBytes);
        }
        if (expectTotal) {
          expect(ev.totalRows).toBe(expectedRows);
          expect(ev.ratio).toBeCloseTo(ev.completedRows / expectedRows, 10);
          expect(ev.ratio!).toBeGreaterThan(0);
          expect(ev.ratio!).toBeLessThanOrEqual(1);
        } else {
          expect(ev.totalRows).toBeUndefined();
          expect(ev.ratio).toBeUndefined();
        }
      }
      const last = events[events.length - 1]!;
      expect(last.completedRows).toBe(expectedRows);
      expect(last.encodedBytes).toBe(expectedBytes);
      if (expectTotal) {
        expect(last.ratio).toBe(1);
      }
    };

    // 1. Small inline array (<= 1000 rows)
    const smallRows = Array.from({ length: 120 }, (_, i) => ({ id: i, name: `n-${i}` }));
    const smallEvents: Array<{
      completedRows: number;
      totalRows?: number;
      encodedBytes: number;
      ratio?: number;
    }> = [];
    const smallBlob = await encode(smallRows, {
      header: true,
      lineDelimiter: "\n",
      worker: false,
      onProgress: (p) => smallEvents.push(p),
    });
    expect(smallEvents.length).toBe(1);
    assertMonotonic(smallEvents, 120, smallBlob.size, true);

    // 2. Multi-chunk array (main thread time-sliced + worker pool)
    const bigRows = Array.from({ length: 5500 }, (_, i) => ({
      id: i,
      name: `user-${i}`,
      score: i * 0.5,
    }));

    const mainEvents: typeof smallEvents = [];
    const mainBlob = await encode(bigRows, {
      header: true,
      lineDelimiter: "\n",
      worker: false,
      onProgress: (p) => mainEvents.push(p),
    });
    expect(mainEvents.length).toBeGreaterThan(1);
    assertMonotonic(mainEvents, 5500, mainBlob.size, true);

    const workerEvents: typeof smallEvents = [];
    const workerBlob = await encode(bigRows, {
      header: true,
      lineDelimiter: "\n",
      worker: true,
      workerUrl: WORKER_URL,
      onProgress: (p) => workerEvents.push(p),
    });
    expect(workerEvents.length).toBeGreaterThan(1);
    assertMonotonic(workerEvents, 5500, workerBlob.size, true);

    // 3. Columnar input (main thread + worker pool)
    const columnar = {
      id: Float64Array.from({ length: 5500 }, (_, i) => i),
      name: Array.from({ length: 5500 }, (_, i) => `user-${i}`),
      score: Float64Array.from({ length: 5500 }, (_, i) => i * 0.5),
    };

    const colMainEvents: typeof smallEvents = [];
    const colMainBlob = await encode(columnar, {
      header: true,
      lineDelimiter: "\n",
      worker: false,
      onProgress: (p) => colMainEvents.push(p),
    });
    assertMonotonic(colMainEvents, 5500, colMainBlob.size, true);

    const colWorkerEvents: typeof smallEvents = [];
    const colWorkerBlob = await encode(columnar, {
      header: true,
      lineDelimiter: "\n",
      worker: true,
      workerUrl: WORKER_URL,
      onProgress: (p) => colWorkerEvents.push(p),
    });
    assertMonotonic(colWorkerEvents, 5500, colWorkerBlob.size, true);

    // 4. Sync Iterable & AsyncIterable (totalRows & ratio must be undefined)
    function* syncIter() {
      for (const r of bigRows.slice(0, 3200)) yield r;
    }
    async function* asyncIter() {
      for (const r of bigRows.slice(0, 3200)) yield r;
    }

    const syncEvents: typeof smallEvents = [];
    const syncBlob = await encode(syncIter(), {
      header: true,
      lineDelimiter: "\n",
      worker: false,
      onProgress: (p) => syncEvents.push(p),
    });
    assertMonotonic(syncEvents, 3200, syncBlob.size, false);

    const asyncEvents: typeof smallEvents = [];
    const asyncBlob = await encode(asyncIter(), {
      header: true,
      lineDelimiter: "\n",
      worker: true,
      workerUrl: WORKER_URL,
      onProgress: (p) => asyncEvents.push(p),
    });
    assertMonotonic(asyncEvents, 3200, asyncBlob.size, false);
  });
});

test("the bundled row pool preserves strings, casts, and exceptional batches in file order", async () => {
  const client: typeof import("../src/client") = await import(new URL("../dist/client.mjs", import.meta.url).href);
  const padding = "x".repeat(256);
  const lines = ["\uFEFFid,name,name,#40,active,text"];
  for (let i = 0; i < 13_000; i++) {
    const text = i % 2 ? `"é🌲\0${padding}, ""${i}"""` : `${padding}\uFEFF${i}`;
    lines.push(`${i},left,right,"42",${i % 2 ? "true" : "false"},${text}`);
  }
  // Keep regular batches before two outliers: one short record and one cell beyond 16-bit lengths.
  lines.push("13000,short", `13001,left,right,,false,${"🌲".repeat(33_000)}`, "13002,last,right,,true,end");
  const bytes = new TextEncoder().encode(lines.join("\n"));
  const file = new File([bytes], "mixed.csv");
  const proto = ["__proto__", "name", "name", "#40", "active", "text"];
  expect(file.size).toBeGreaterThan(3 * 1024 * 1024);
  try {
    for (const options of [
      { header: true, cast: true },
      { header: false, cast: false },
      { header: proto, cast: true },
    ] as const) {
      const rows = await client.parse(file, options);
      expect(rows).toEqual(CSV.parse(bytes, options));
      if (options.header === proto) {
        expect(Object.hasOwn(rows[1], "__proto__")).toBe(true);
        expect(rows[1]["__proto__"]).toBe(0);
      }
    }
  } finally {
    client.terminateWorker();
  }
});

describe("client worker encode byte parity", () => {
  async function expectWorkerBytes(
    rows: readonly (readonly unknown[] | Record<string, unknown>)[],
    header: string[]
  ) {
    const options = { header, cellDelimiter: ";", lineDelimiter: "\r\n" };
    const blob = await encode(rows, { ...options, worker: true, workerUrl: WORKER_URL });
    await expectBlobBytes(blob, CSV.encode(rows, options));
  }

  async function expectBlobBytes(blob: Blob, csv: string) {
    const expected = new TextEncoder().encode(csv);
    const actual = new Uint8Array(await blob.arrayBuffer());
    expect(actual.length).toBe(expected.length);
    expect(actual.findIndex((byte, index) => byte !== expected[index])).toBe(-1);
  }

  test("keeps array widths with a short explicit header and a late ragged row", async () => {
    const rows: unknown[][] = Array.from({ length: 4300 }, (_, i) => [
      [i, Infinity, -Infinity, NaN, -0][i % 5],
      `row ${i}; "note"\n`,
      i % 2 === 0,
    ]);
    rows[rows.length - 10] = ["short"];
    rows[rows.length - 2] = ["longer", null, true, "extra"];

    await expectWorkerBytes(rows, ["only one label"]);
  });

  test("keeps explicit object key order, duplicates, and mixed values across chunks", async () => {
    const mixed = [1, false, null, undefined, ["one", "two"], { plain: true }, 5n];
    const rows = Array.from({ length: 4300 }, (_, i) => ({
      omitted: i,
      ["__proto__"]: `proto-${i}`,
      constructor: i % 2 === 0,
      ["column.\"name\"\n"]: `value-${i}`,
      mixed: mixed[i % mixed.length],
    }));

    await expectWorkerBytes(rows, [
      "mixed",
      "column.\"name\"\n",
      "__proto__",
      "constructor",
      "mixed",
      "missing",
    ]);
  });

  test("clones the original object rows in strict worker mode", async () => {
    const rows = Array.from({ length: 1800 }, (_, i) => ({
      value: i,
      callback: i === 20 ? () => i : i,
    }));

    for (const header of [["value", "callback"], ["value"]]) {
      await expect(
        encode(rows, { header, worker: true, workerUrl: WORKER_URL })
      ).rejects.toMatchObject({ name: "DataCloneError" });
    }
  });

  test("keeps surrogate pairs intact across UTF-8 chunk boundaries", async () => {
    const rows = Array.from({ length: 4300 }, () => ["\udc00x\ud800"]);
    const columns = { text: rows.map(row => row[0]!) };
    const options = { lineDelimiter: "\udc00\ud800", cast: ["primitive" as const] };
    const expected = CSV.encode(rows, options);
    for (const worker of [false, true]) {
      for (const input of [rows, columns, rows.values(), (async function* () { yield* rows; })()]) {
        let bytes = 0;
        const blob = await encode(input, {
          ...options, worker, workerUrl: WORKER_URL,
          onProgress(event) {
            expect(event.encodedBytes).toBeGreaterThanOrEqual(bytes);
            bytes = event.encodedBytes;
          },
        });
        expect(bytes).toBe(blob.size);
        await expectBlobBytes(blob, expected);
      }
    }
  });

  test("stops consuming a paused producer after its progress callback throws", async () => {
    const error = new Error("progress failed");
    let resume!: () => void;
    const resumed = new Promise<void>(resolve => { resume = resolve; });
    let closed!: () => void;
    const finished = new Promise<void>(resolve => { closed = resolve; });
    let pulledAfterPause = 0;
    async function* produce() {
      try {
        for (let i = 0; i < 2000; i++) yield [i];
        await resumed;
        for (let i = 0; i < 100; i++) {
          pulledAfterPause++;
          yield [i];
        }
      } finally {
        closed();
      }
    }
    await expect(encode(produce(), {
      worker: true,
      workerUrl: WORKER_URL,
      onProgress() { throw error; },
    })).rejects.toBe(error);
    resume();
    await finished;
    expect(pulledAfterPause).toBe(1);
  });

  test("rejects with the signal reason when aborted from worker progress", async () => {
    const controller = new AbortController();
    const reason = new Error("stop encoding");
    const rows = Array.from({ length: 4300 }, (_, i) => ({ value: i }));

    await expect(
      encode(rows, {
        worker: true,
        workerUrl: WORKER_URL,
        signal: controller.signal,
        onProgress: () => controller.abort(reason),
      })
    ).rejects.toBe(reason);
  });

  test("keeps workers alive while an async producer pauses between batches", async () => {
    const rows = Array.from({ length: 2030 }, (_, i) => ({ value: i }));
    const completed: number[] = [];
    let resume!: () => void;
    const firstBatchComplete = new Promise<void>((resolve) => {
      resume = resolve;
    });
    async function* produce() {
      yield* rows.slice(0, 2000);
      await firstBatchComplete;
      await Bun.sleep(0);
      yield* rows.slice(2000);
    }

    const blob = await encode(produce(), {
      header: true,
      worker: true,
      workerUrl: WORKER_URL,
      idleTimeoutMs: 0,
      onProgress: ({ completedRows }) => {
        completed.push(completedRows);
        resume();
      },
    });

    expect(completed).toEqual([2000, rows.length]);
    await expectBlobBytes(blob, CSV.encode(rows, { header: true }));
  });

  test("auto workers encode projected object cells with the same bytes as CSV.encode", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);
    const mixed = [NaN, -0, null, undefined, true, 7n, Symbol("cell"), { toString: () => 'a;"b' }];
    const rows = Array.from({ length: 4300 }, (_, i) => ({
      "#40": i < 2000 ? i + 0.5 : mixed[i % mixed.length],
      ['a"\n\u2028']: i,
      ["__proto__"]: `row ${i}`,
      unused: () => i,
    }));
    const options = { header: ['a"\n\u2028', "#40", "__proto__", "missing", "#40", "toString"], cellDelimiter: ";" };
    const expected = CSV.encode(rows, options);
    try {
      for (const input of [rows, rows.values(), (async function* () { yield* rows; })()]) {
        await expectBlobBytes(await client.encode(input, options), expected);
      }
      await expect(client.encode(rows, { ...options, worker: true })).rejects.toMatchObject({ name: "DataCloneError" });
    } finally {
      client.terminateWorker();
    }
  });

  test("auto workers preserve rectangular and ragged array widths independently of header labels", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);
    const rows: unknown[][] = Array.from({ length: 4300 }, (_, i) => [i, "value", i % 2 === 0]);
    rows[4200] = [];
    rows[4250] = [Symbol("extra"), "cells", { toString: () => "at" }, "end"];
    try {
      for (const header of [true, ["short"], []]) {
        const options = { header, lineDelimiter: "\udc00\ud800" };
        await expectBlobBytes(await client.encode(rows, options), CSV.encode(rows, options));
      }
    } finally {
      client.terminateWorker();
    }
  });

  test("auto workers preserve selected property reads and coercion order", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);
    const options = { header: ["a", "b"] };
    const makeRows = (length: number) => Array.from({ length }, () => {
      let reads = 0;
      const row = {
        a: { toString() { row.b = "changed"; return "first"; } },
        b: "original",
        get unused() { throw Error("unused getter"); },
      };
      Object.defineProperty(row, "b", {
        get: () => String(++reads),
        set(value: string) { Object.defineProperty(row, "b", { value }); },
        configurable: true,
      });
      return new Proxy(row, { getOwnPropertyDescriptor() { throw Error("descriptor unavailable"); } });
    });
    try {
      for (const count of [20, 4300]) {
        await expectBlobBytes(await client.encode(makeRows(count), options), CSV.encode(makeRows(count), options));
      }
    } finally {
      client.terminateWorker();
    }
  });

  test("encodes named columns in the built client with its bundled worker", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);
    const rowCount = 4300;
    const backing = Float64Array.from({ length: rowCount + 2 }, (_, i) => i - 0.5);
    const numbers = backing.subarray(1, -1);
    const before = backing.slice();
    const shortStrings = ["\ud800", "\udc00", "🛰", "\u0000", "é"];
    const mixed = [0, false, null, undefined, "astral 🛰"];
    const columns = {
      shortStrings: Array.from({ length: rowCount }, (_, i) => shortStrings[i % shortStrings.length]!),
      longOutlier: Array.from({ length: rowCount }, (_, i) =>
        i === 1200 ? "🛰".repeat(40_000) : shortStrings[i % shortStrings.length]!
      ),
      mixed: Array.from({ length: rowCount }, (_, i) => mixed[i % mixed.length]),
      numericFirst: Array.from({ length: rowCount - 8 }, (_, i) =>
        i === rowCount - 20 ? "late" : i
      ),
      short: ["early", "done"],
      tail: [...Array<unknown>(rowCount - 1), "last"],
      numbers,
    };
    const options = { header: Object.keys(columns).reverse(), lineDelimiter: "\r\n" };
    const expected = CSV.encode(columns, options);

    try {
      const blob = await client.encode(columns, { ...options, worker: true });
      await expectBlobBytes(blob, expected);
      expect(numbers.byteLength).toBe(rowCount * Float64Array.BYTES_PER_ELEMENT);
      expect(backing.byteLength).toBe(before.byteLength);
      expect(backing.findIndex((value, i) => value !== before[i])).toBe(-1);
    } finally {
      client.terminateWorker();
    }
  });
});
