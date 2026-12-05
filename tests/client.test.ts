import { afterEach, describe, expect, test } from "bun:test";
import { bytes as encodeBytes, parse, stream, stringify, terminateWorker } from "../src/client";
import * as CSV from "../src/index";

const WORKER_URL = new URL("../src/client/worker.ts", import.meta.url);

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
  ] as const)("preserves byte parsing with %j as the delimiter", async (delimiter, record, layout) => {
    const bytes = new TextEncoder().encode(record.repeat(Math.ceil(9000 / record.length)));
    const options = { delimiter, layout, header: false as const, cast: false };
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
      await client.stream.parse(new Blob([bytes]), options, row => {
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
      for await (const row of stream.parse(input, { header: true, worker: false })) {
        iterRows.push(row);
      }
      expect(iterRows).toEqual(expected);

      const cbRows: unknown[] = [];
      const cbIndices: number[] = [];
      await stream.parse(input, { header: true, worker: false }, (row, idx) => {
        cbRows.push(row);
        cbIndices.push(idx);
      });
      expect(cbRows).toEqual(expected);
      expect(cbIndices).toEqual([0, 1, 2]);
    }

    // Callback-only overload (no options)
    const noOptsRows: unknown[] = [];
    await stream.parse(SAMPLE_CSV, (row) => {
      noOptsRows.push(row);
    });
    expect(noOptsRows).toEqual(CSV.parse(SAMPLE_CSV));
  });

  test("exact parity with CSV.parse on quoted/unquoted CSV and TSV in worker mode", async () => {
    const expectedCSV = CSV.parse(SAMPLE_CSV, { header: true });
    const expectedCSVArrays = CSV.parse(SAMPLE_CSV, { header: false });
    const expectedTSV = CSV.parse(SAMPLE_TSV, { header: true });

    const csvFile = new File([SAMPLE_CSV], "sample.csv", { type: "text/csv" });
    const tsvBytes = new TextEncoder().encode(SAMPLE_TSV);

    expect(
      await parse(csvFile, { header: true, worker: true, workerUrl: WORKER_URL })
    ).toEqual(expectedCSV);
    expect(
      await parse(SAMPLE_CSV, { header: false, worker: true, workerUrl: WORKER_URL })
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
    for await (const row of stream.parse(csv, {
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
    for await (const row of stream.parse(csv, {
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
    await stream.parse(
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

    // Parallel ordered stream.parse() on File
    const streamed: Record<string, unknown>[] = [];
    for await (const row of stream.parse<Record<string, unknown>>(file, {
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
    for await (const row of stream.parse<Record<string, unknown>>(blob, {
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
    for await (const row of stream.parse<string[]>(file, { ...worker, header: false, cast: false, idleTimeoutMs: 0 })) {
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
    await expect(stream.parse(file, { ...worker, signal: signal.signal }, () => {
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
    await expect(stream.parse(file, { workerUrl: WORKER_URL }, () => {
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
    await stream.parse(file, { ...worker, ...core }, row => streamed.push(row));
    expect(streamed).toEqual(expected);
  });

  test("streams small byte inputs with the same field-level BOM semantics as parse", async () => {
    const bytes = new TextEncoder().encode("id,value\n" + "1,façade,\uFEFFvalue\n".repeat(300));
    const expected = CSV.parse(bytes, { cast: false });
    for (const options of [{ worker: false } as const, worker]) {
      const received: unknown[] = [];
      await stream.parse(new Blob([bytes]), { ...options, cast: false }, row => received.push(row));
      expect(received).toEqual(expected);
      const iterated: unknown[] = [];
      for await (const row of stream.parse(bytes, { ...options, cast: false })) iterated.push(row);
      expect(iterated).toEqual(expected);
    }
  });

  test("custom byte separators retain field BOM and skip semantics across streamed chunks", async () => {
    const input = new TextEncoder().encode("ignore||a@@b||" + '1@@"\uFEFFé||note"||'.repeat(8_000));
    for (const options of [{ worker: false } as const, worker]) {
      const core = { header: true, cast: false, delimiter: "@@", newline: "||", skip: 1 } as const;
      const expected = CSV.parse(input, core);
      const rows: unknown[] = [];
      await stream.parse(new Blob([input]), { ...options, ...core }, (row) => rows.push(row));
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
    await stream.parse(input, { ...core, ...worker }, row => rows.push(row));
    expect(rows).toEqual(expected);
  });

  test("singleton workers detect delimiters from the same bytes as CSV.parse", async () => {
    const data = new TextEncoder().encode("é".repeat(5_000) + ";b\n" + "x;y\n".repeat(15_000));
    const expected = CSV.parse(data, { header: true, cast: false });
    expect(await parse(data, { ...worker, header: true, cast: false })).toEqual(expected);
    const rows: unknown[] = [];
    await stream.parse(data, { ...worker, header: true, cast: false }, row => rows.push(row));
    expect(rows).toEqual(expected);
  });
});

async function encodeToBytes(
  data: Parameters<typeof encodeBytes>[0],
  options?: Parameters<typeof encodeBytes>[1]
): Promise<Uint8Array> {
  return encodeBytes(data, options);
}

describe("client stringify, bytes, stream.stringify, and stream.bytes", () => {
  test("encodes arrays of objects and arrays with exact CSV.stringify / CSV.bytes parity", async () => {
    const objects = [
      { id: 1, name: 'Alice "A"', score: 98.5, active: true, notes: null },
      { id: 2, name: "Bob, Jr.", score: 42, active: false, notes: "line1\nline2" },
      { id: 3, name: "日本語", score: 0, active: true, notes: "plain" },
    ];
    const expectedCsv = CSV.stringify(objects, { header: true, newline: "\n" });
    const expectedTsv = CSV.stringify(objects, {
      header: true,
      delimiter: "\t",
      newline: "\n",
    });

    for (const workerMode of [false, "auto", true] as const) {
      const csvText = await stringify(objects, {
        header: true,
        newline: "\n",
        worker: workerMode,
        workerUrl: WORKER_URL,
      });
      expect(csvText).toBe(expectedCsv);

      const csvBytes = await encodeBytes(objects, {
        header: true,
        newline: "\n",
        worker: workerMode,
        workerUrl: WORKER_URL,
      });
      expect(csvBytes).toEqual(new TextEncoder().encode(expectedCsv));

      const tsvText = await stringify(objects, {
        header: true,
        delimiter: "\t",
        newline: "\n",
        worker: workerMode,
        workerUrl: WORKER_URL,
      });
      expect(tsvText).toBe(expectedTsv);

      const streamedText = (
        await Array.fromAsync(
          stream.stringify(objects, {
            header: true,
            delimiter: "\t",
            newline: "\n",
            worker: workerMode,
            workerUrl: WORKER_URL,
          })
        )
      ).join("");
      expect(streamedText).toBe(expectedTsv);
    }

    const arrays = [
      [1, 'a"b', true, null],
      [2, "c,d", false, 3.14],
    ];
    const expectedArr = CSV.stringify(arrays, { header: ["id", "val", "flag", "num"] });
    const arrStr = await stringify(arrays, {
      header: ["id", "val", "flag", "num"],
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(arrStr).toBe(expectedArr);

    const emptyBytes = await encodeBytes([], { header: true });
    expect(emptyBytes.byteLength).toBe(0);
    expect(await stringify([], { header: true })).toBe("");
  });

  test("encodes multi-chunk (>5000 rows) arrays with exact parity across worker pool and time-sliced main thread", async () => {
    const rows = Array.from({ length: 5500 }, (_, i) =>
      i % 2 === 0
        ? { id: i, name: `User "${i}"`, city: "San Francisco", active: i % 3 === 0 }
        : { active: i % 3 === 0, city: "New, York", name: `User ${i}`, id: i }
    );
    const expected = CSV.stringify(rows, { header: true, newline: "\n" });

    const strAuto = await stringify(rows, {
      header: true,
      newline: "\n",
      worker: "auto",
      workerUrl: WORKER_URL,
    });
    expect(strAuto).toBe(expected);

    const bytesMain = await encodeBytes(rows, {
      header: true,
      newline: "\n",
      worker: false,
    });
    expect(new TextDecoder().decode(bytesMain)).toBe(expected);

    const streamBlob = new Blob(
      (await Array.fromAsync(
        stream.bytes(rows, {
          header: true,
          newline: "\n",
          worker: "auto",
          workerUrl: WORKER_URL,
        })
      )) as Uint8Array<ArrayBuffer>[]
    );
    expect(await streamBlob.text()).toBe(expected);
  });

  test("encodes sync Iterable and AsyncIterable inputs in both main-thread and worker modes", async () => {
    const rows = Array.from({ length: 2600 }, (_, i) => ({
      idx: i,
      label: i % 10 === 0 ? `quoted "val" ${i}` : `val-${i}`,
      ok: i % 2 === 0,
    }));
    const expected = CSV.stringify(rows, { header: true, newline: "\n" });

    function* syncGen() {
      for (const r of rows) yield r;
    }
    async function* asyncGen() {
      for (const r of rows) yield r;
    }

    const syncMain = await stringify(syncGen(), { header: true, newline: "\n", worker: false });
    expect(syncMain).toBe(expected);

    const syncWorker = await encodeBytes(syncGen(), {
      header: true,
      newline: "\n",
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(new TextDecoder().decode(syncWorker)).toBe(expected);

    const asyncMain = await stringify(asyncGen(), { header: true, newline: "\n", worker: false });
    expect(asyncMain).toBe(expected);

    const asyncWorker = await stringify(asyncGen(), {
      header: true,
      newline: "\n",
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(asyncWorker).toBe(expected);

    const streamedAsyncStr = (
      await Array.fromAsync(
        stream.stringify(asyncGen(), {
          header: true,
          newline: "\n",
          worker: true,
          workerUrl: WORKER_URL,
        })
      )
    ).join("");
    expect(streamedAsyncStr).toBe(expected);

    async function* emptyAsync() {
      // yields nothing
    }
    const emptyRes = await encodeBytes(emptyAsync(), {
      header: true,
      delimiter: "\t",
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(emptyRes.byteLength).toBe(0);
  });

  test("handles custom cast functions, AbortSignal, strict worker errors, and invalid input", async () => {
    const rows = [
      { id: 1, name: "alice" },
      { id: 2, name: "bob" },
    ];
    const castOpt = ["Primitive", (v: unknown) => `"${String(v).toUpperCase()}"`] as const;
    const expected = CSV.stringify(rows, { header: true, cast: castOpt, newline: "\n" });

    // auto falls back cleanly to main thread when cast has functions
    const autoText = await stringify(rows, {
      header: true,
      cast: castOpt,
      newline: "\n",
      worker: "auto",
      workerUrl: WORKER_URL,
    });
    expect(autoText).toBe(expected);

    // worker: true throws on custom cast function
    await expect(
      encodeBytes(rows, { header: true, cast: castOpt, worker: true, workerUrl: WORKER_URL })
    ).rejects.toThrow("Custom cast functions cannot be used with worker: true");

    // AbortSignal rejects already-aborted requests
    const preAborted = new AbortController();
    preAborted.abort();
    await expect(encodeBytes(rows, { signal: preAborted.signal })).rejects.toMatchObject({
      name: "AbortError",
    });

    // Invalid input throws Incompatible format!
    await expect(stringify("not-an-array" as unknown as never)).rejects.toThrow(
      "Incompatible format!"
    );
    await expect(encodeBytes({} as unknown as never)).rejects.toThrow("Incompatible format!");
    await expect(encodeBytes({ a: 123 } as unknown as never)).rejects.toThrow("Incompatible format!");
  });

  test("encodes CSVColumnarResult with 100% byte-for-byte parity across core CSV.stringify, main-thread, and worker pool", async () => {
    const rowCount = 6500;
    const rows = Array.from({ length: rowCount }, (_, i) => ({
      id: i,
      price: Number((i * 1.25 + 0.5).toFixed(2)),
      category: i % 11 === 0 ? `cat, "quoted" ${i}` : `cat-${i % 7}`,
      active: i % 2 === 0,
      note: i % 17 === 0 ? null : `row\n${i}`,
    }));

    const expected = CSV.stringify(rows, { header: true, newline: "\n" });
    const columnar = CSV.parse(expected, { header: true, cast: true, layout: "columns" });
    expect(columnar.id).toBeInstanceOf(Float64Array);
    expect(columnar.price).toBeInstanceOf(Float64Array);

    // Core CSV.stringify(columnar) exact parity (including round-trip + explicit header reorder + stream)
    const rowsFromRoundTrip = CSV.parse<Record<string, unknown>>(expected, {
      header: true,
      cast: true,
    });
    const expectedFromParsed = CSV.stringify(rowsFromRoundTrip, { header: true, newline: "\n" });
    expect(CSV.stringify(columnar, { header: true, newline: "\n" })).toBe(expectedFromParsed);

    const reorderedExpected = CSV.stringify(rowsFromRoundTrip, {
      header: ["category", "price", "id"],
      newline: "\n",
    });
    expect(
      CSV.stringify(columnar, { header: ["category", "price", "id"], newline: "\n" })
    ).toBe(reorderedExpected);

    expect([...CSV.stream.stringify(columnar, { header: true, newline: "\n" })].join("")).toBe(
      expectedFromParsed
    );

    // Client stringify() main-thread time-sliced
    const textMain = await stringify(columnar, {
      header: true,
      newline: "\n",
      worker: false,
    });
    expect(textMain).toBe(expectedFromParsed);

    // Client bytes() multi-worker pool (zero-copy Float64Array transfer)
    const bytesWorker = await encodeBytes(columnar, {
      header: true,
      newline: "\n",
      worker: true,
      workerUrl: WORKER_URL,
    });
    expect(new TextDecoder().decode(bytesWorker)).toBe(expectedFromParsed);

    // Caller Float64Array buffers must NOT be detached after worker transfer
    expect((columnar.id as Float64Array).byteLength).toBe(rowCount * 8);
    expect((columnar.id as Float64Array)[rowCount - 1]).toBe(rowCount - 1);

    // Empty columnar object with empty arrays returns empty output
    const emptyColBytes = await encodeBytes({ a: new Float64Array(0), b: [] }, { header: true });
    expect(emptyColBytes.byteLength).toBe(0);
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
    const smallOut = await encodeBytes(smallRows, {
      header: true,
      newline: "\n",
      worker: false,
      onProgress: (p) => smallEvents.push(p),
    });
    expect(smallEvents.length).toBe(1);
    assertMonotonic(smallEvents, 120, smallOut.byteLength, true);

    // 2. Multi-chunk array (main thread time-sliced + worker pool)
    const bigRows = Array.from({ length: 5500 }, (_, i) => ({
      id: i,
      name: `user-${i}`,
      score: i * 0.5,
    }));

    const mainEvents: typeof smallEvents = [];
    const mainOut = await encodeBytes(bigRows, {
      header: true,
      newline: "\n",
      worker: false,
      onProgress: (p) => mainEvents.push(p),
    });
    expect(mainEvents.length).toBeGreaterThan(1);
    assertMonotonic(mainEvents, 5500, mainOut.byteLength, true);

    const workerEvents: typeof smallEvents = [];
    const workerOut = await encodeBytes(bigRows, {
      header: true,
      newline: "\n",
      worker: true,
      workerUrl: WORKER_URL,
      onProgress: (p) => workerEvents.push(p),
    });
    expect(workerEvents.length).toBeGreaterThan(1);
    assertMonotonic(workerEvents, 5500, workerOut.byteLength, true);

    // 3. Columnar input (main thread + worker pool)
    const columnar = {
      id: Float64Array.from({ length: 5500 }, (_, i) => i),
      name: Array.from({ length: 5500 }, (_, i) => `user-${i}`),
      score: Float64Array.from({ length: 5500 }, (_, i) => i * 0.5),
    };

    const colMainEvents: typeof smallEvents = [];
    const colMainOut = await encodeBytes(columnar, {
      header: true,
      newline: "\n",
      worker: false,
      onProgress: (p) => colMainEvents.push(p),
    });
    assertMonotonic(colMainEvents, 5500, colMainOut.byteLength, true);

    const colWorkerEvents: typeof smallEvents = [];
    const colWorkerOut = await encodeBytes(columnar, {
      header: true,
      newline: "\n",
      worker: true,
      workerUrl: WORKER_URL,
      onProgress: (p) => colWorkerEvents.push(p),
    });
    assertMonotonic(colWorkerEvents, 5500, colWorkerOut.byteLength, true);

    // 4. Sync Iterable & AsyncIterable (totalRows & ratio must be undefined)
    function* syncIter() {
      for (const r of bigRows.slice(0, 3200)) yield r;
    }
    async function* asyncIter() {
      for (const r of bigRows.slice(0, 3200)) yield r;
    }

    const syncEvents: typeof smallEvents = [];
    const syncOut = await encodeBytes(syncIter(), {
      header: true,
      newline: "\n",
      worker: false,
      onProgress: (p) => syncEvents.push(p),
    });
    assertMonotonic(syncEvents, 3200, syncOut.byteLength, false);

    const asyncEvents: typeof smallEvents = [];
    const asyncOut = await encodeBytes(asyncIter(), {
      header: true,
      newline: "\n",
      worker: true,
      workerUrl: WORKER_URL,
      onProgress: (p) => asyncEvents.push(p),
    });
    assertMonotonic(asyncEvents, 3200, asyncOut.byteLength, false);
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
    const options = { header, delimiter: ";", newline: "\r\n" };
    const actual = await encodeBytes(rows, { ...options, worker: true, workerUrl: WORKER_URL });
    expectBytesEqual(actual, CSV.stringify(rows, options));
  }

  function expectBytesEqual(actual: Uint8Array, csv: string) {
    const expected = new TextEncoder().encode(csv);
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
        encodeBytes(rows, { header, worker: true, workerUrl: WORKER_URL })
      ).rejects.toMatchObject({ name: "DataCloneError" });
    }
  });

  test("preserves a leading BOM from a primitive cell on the string and stream worker paths", async () => {
    const rows = Array.from({ length: 4200 }, (_, i) => [i ? "plain" : "\ufefffirst"]);
    const options = { header: false, cast: ["primitive"] as const, worker: true as const, workerUrl: WORKER_URL };
    const expected = CSV.stringify(rows, options);
    expect(await stringify(rows, options)).toBe(expected);
    expect((await Array.fromAsync(stream.stringify(rows, options))).join("")).toBe(expected);
  });

  test("keeps surrogate pairs intact across UTF-8 chunk boundaries", async () => {
    const rows = Array.from({ length: 4300 }, () => ["\udc00x\ud800"]);
    const columns = { text: rows.map(row => row[0]!) };
    const options = { header: false, newline: "\udc00\ud800", cast: ["primitive" as const] };
    const expected = CSV.stringify(rows, options);
    for (const worker of [false, true]) {
      for (const input of [rows, columns, rows.values(), (async function* () { yield* rows; })()]) {
        let seenBytes = 0;
        const actual = await encodeToBytes(input, {
          ...options, worker, workerUrl: WORKER_URL,
          onProgress(event) {
            expect(event.encodedBytes).toBeGreaterThanOrEqual(seenBytes);
            seenBytes = event.encodedBytes;
          },
        });
        expect(seenBytes).toBe(actual.byteLength);
        expectBytesEqual(actual, expected);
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
    await expect(encodeBytes(produce(), {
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
      encodeBytes(rows, {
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

    const actual = await encodeBytes(produce(), {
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
    expectBytesEqual(actual, CSV.stringify(rows, { header: true }));
  });

  test("auto workers encode projected object cells with the same bytes as CSV.stringify", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);
    const mixed = [NaN, -0, null, undefined, true, 7n, Symbol("cell"), { toString: () => 'a;"b' }];
    const rows = Array.from({ length: 4300 }, (_, i) => ({
      "#40": i < 2000 ? i + 0.5 : mixed[i % mixed.length],
      ['a"\n\u2028']: i,
      ["__proto__"]: `row ${i}`,
      unused: () => i,
    }));
    const options = { header: ['a"\n\u2028', "#40", "__proto__", "missing", "#40", "toString"], delimiter: ";" };
    const expected = CSV.stringify(rows, options);
    try {
      for (const input of [rows, rows.values(), (async function* () { yield* rows; })()]) {
        expectBytesEqual(await client.bytes(input, options), expected);
      }
      await expect(client.bytes(rows, { ...options, worker: true })).rejects.toMatchObject({ name: "DataCloneError" });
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
        const options = { header, newline: "\udc00\ud800" };
        expectBytesEqual(await client.bytes(rows, options), CSV.stringify(rows, options));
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
        expectBytesEqual(await client.bytes(makeRows(count), options), CSV.stringify(makeRows(count), options));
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
    const options = { header: Object.keys(columns).reverse(), newline: "\r\n" };
    const expected = CSV.stringify(columns, options);

    try {
      const actual = await client.bytes(columns, { ...options, worker: true });
      expectBytesEqual(actual, expected);
      expect(numbers.byteLength).toBe(rowCount * Float64Array.BYTES_PER_ELEMENT);
      expect(backing.byteLength).toBe(before.byteLength);
      expect(backing.findIndex((value, i) => value !== before[i])).toBe(-1);
    } finally {
      client.terminateWorker();
    }
  });
});

describe("bundled worker fast-path parity regressions", () => {
  test("inline ASCII/UTF-8/BOM and >=256KB quoted peelInlineHeader match CSV.parse", async () => {
    const smallUTF8 = new Blob(["a,b\n1,café\n2,🚀\n"], { type: "text/csv" });
    const smallBOM = new Blob([new Uint8Array([0xef, 0xbb, 0xbf, ...Buffer.from("a,b\n1,hi\n")])]);
    const smallBadUTF8 = new Blob([new Uint8Array([...Buffer.from("a,b\n1,"), 0xff, 0x0a])]);
    for (const [blob, opts] of [
      [smallUTF8, { header: true, worker: false }] as const,
      [smallBOM, { header: true, worker: false }] as const,
      [smallBadUTF8, { header: true, worker: false }] as const,
    ]) {
      const bytes = new Uint8Array(await blob.arrayBuffer());
      expect(await parse(blob, opts)).toEqual(CSV.parse(bytes, opts));
    }

    const row = `"1001","quoted ""text""","TRUE","3.1415926535897932","ok"\r\n`;
    const quotedMedium = '"id","note","flag","pi","status"\r\n' + row.repeat(6000);
    const mediumBlob = new Blob([quotedMedium], { type: "text/csv" });
    expect(mediumBlob.size).toBeGreaterThanOrEqual(256 * 1024);
    expect(mediumBlob.size).toBeLessThan(3 * 1024 * 1024);
    for (const cast of [true, false]) {
      expect(await parse(mediumBlob, { header: true, cast, worker: false })).toEqual(
        CSV.parse(quotedMedium, { header: true, cast })
      );
    }
  });

  test("bundled SpanBatch streaming preserves nums, booleans, UTF-8, long cells, __proto__, and earlyLaunch fallbacks", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);
    const hdr = "id,flag,float17,city,__proto__,note";
    const lines: string[] = [hdr];
    for (let i = 0; i < 60_000; i++) {
      const flag = i % 2 === 0 ? "true" : "false";
      const f17 = i % 3 === 0 ? "38.7040221234567891" : "-74.9336899876543219";
      const city = i % 10 === 0 ? '"São ""Paulo"""' : "Austin";
      const note = i === 35_000 ? "z".repeat(16_500) : `note-${i}`;
      lines.push(`${i},${flag},${f17},${city},safe,${note}`);
    }
    const csvText = lines.join("\n") + "\n";
    const blob = new Blob([csvText], { type: "text/csv" });
    expect(blob.size).toBeGreaterThanOrEqual(3 * 1024 * 1024);
    const expected = CSV.parse(csvText, { header: true, cast: true });

    try {
      // earlyLaunch (explicit delimiter) callback
      const cbRows: unknown[] = [];
      await client.stream.parse(blob, { header: true, cast: true, delimiter: "," }, (r) => cbRows.push(r));
      expect(cbRows).toEqual(expected);

      // preload (autodetect delimiter) async iterator
      const iterRows: unknown[] = [];
      for await (const r of client.stream.parse(blob, { header: true, cast: true })) iterRows.push(r);
      expect(iterRows).toEqual(expected);

      // Explicit \r newline skips earlyLaunch cleanly and matches CSV.parse
      const crText = "a,b\r" + "1,x\r".repeat(800_000);
      const crBlob = new Blob([crText], { type: "text/csv" });
      expect(crBlob.size).toBeGreaterThanOrEqual(3 * 1024 * 1024);
      const crRows: unknown[] = [];
      await client.stream.parse(crBlob, { header: true, delimiter: ",", newline: "\r" }, (r) => crRows.push(r));
      expect(crRows).toEqual(CSV.parse(crText, { header: true, newline: "\r" }));

      // Ragged row right after 512KB triggers slice width-mismatch fallback (headOffset)
      const headChunk = "1,2,3\n".repeat(Math.ceil((512 * 1024) / 6));
      const tailChunk = "4,5,6\n".repeat(Math.ceil((2.7 * 1024 * 1024) / 6));
      const raggedText = `a,b,c\n${headChunk}9,8\n${tailChunk}`;
      const raggedBlob = new Blob([raggedText], { type: "text/csv" });
      expect(raggedBlob.size).toBeGreaterThanOrEqual(3 * 1024 * 1024);
      const raggedOut: unknown[] = [];
      await client.stream.parse(raggedBlob, { header: true, delimiter: "," }, (r) => raggedOut.push(r));
      expect(raggedOut).toEqual(CSV.parse(raggedText, { header: true }));

      // Abort mid-stream cancels active earlyLaunch workers cleanly
      const controller = new AbortController();
      await expect(
        client.stream.parse(blob, { header: true, delimiter: ",", signal: controller.signal }, (_r, idx) => {
          if (idx === 10) controller.abort(new Error("stop early"));
        })
      ).rejects.toThrow("stop early");
    } finally {
      client.terminateWorker();
    }
  });

  test("worker TSV batches resume at a split CRLF and replay a partial quoted record once", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);
    const options = { header: false, cast: true, delimiter: "\t", newline: "\r\n", worker: true } as const;
    const block = 256 * 1024;
    const line = `7\tfalse\t"東京"\t${"v".repeat(1024)}\r\n`;
    // Place CR at the last byte of the first block. In the next block, put a
    // numeric, a boolean and an escaped string before an unfinished field.
    const first = "1\ttrue\tx\t";
    const pad = first + "p".repeat(block - first.length - 1) + "\r\n";
    const prefix = '2\tfalse\t"a""b"\t"';
    const second = "3\ttrue\tx\tcomplete\r\n" + prefix + "q".repeat(block - prefix.length - 12) + '\nend"\r\n';
    const text = pad + second + line.repeat(3200) + "8\tlast";
    const expected = CSV.parse(text, options);
    const rows: unknown[] = [];
    try {
      await client.stream.parse(new Blob([text]), options, (row, index) => {
        expect(index).toBe(rows.length);
        rows.push(row);
      });
      expect(rows).toEqual(expected);
    } finally {
      client.terminateWorker();
    }
  });

  test("bundled encode configId cache handles late non-numeric demotion and sequential option switches", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);
    const rows = Array.from({ length: 7500 }, (_, i) => ({
      id: i,
      // Passes all 9 initial descriptor probes (0..3, 17, 200, 0.25N, 0.5N, 0.75N, N-1), demotes mid-stream at 4100
      elev: i === 4100 ? "N/A" : i * 2,
      label: `item-${i}`,
    }));

    try {
      const opts1 = { header: true, delimiter: ",", newline: "\n" };
      expect(await client.bytes(rows, opts1)).toEqual(
        new TextEncoder().encode(CSV.stringify(rows, opts1))
      );

      const chunks = await Array.fromAsync(client.stream.bytes(rows, opts1));
      expect(Buffer.concat(chunks)).toEqual(Buffer.from(CSV.stringify(rows, opts1)));

      // Reuse warm worker pool immediately with different delimiters and explicit headers (must not read stale configId)
      const opts2 = { header: ["label", "elev", "id"], delimiter: "\t", newline: "\r\n" };
      expect(await client.bytes(rows, opts2)).toEqual(
        new TextEncoder().encode(CSV.stringify(rows, opts2))
      );
    } finally {
      client.terminateWorker();
    }
  });

  test("inline >=1.5MB splitting and heterogeneous SpanBatch UTF-8/mask transitions preserve parity", async () => {
    const url = new URL("../dist/client.mjs", import.meta.url);
    const client: typeof import("../src/client") = await import(url.href);

    // 1. >=1.5MB quoted + multiline quoted field crossing midpoint cut (tests fallback + clean split)
    const rowNormal = '1,"alpha","beta",3.5\n';
    const bigLines = ['id,a,b,val\n'];
    const rowCount = Math.ceil((1.65 * 1024 * 1024) / rowNormal.length);
    for (let i = 0; i < rowCount; i++) {
      bigLines.push(i === Math.floor(rowCount * 0.25) ? `2,"line1\nline2","tail",4.25\n` : rowNormal);
    }
    const bigBytes = new TextEncoder().encode(bigLines.join(""));
    const bigBlob = new Blob([bigBytes], { type: "text/csv" });
    expect(bigBlob.size).toBeGreaterThanOrEqual(1.5 * 1024 * 1024);
    expect(bigBlob.size).toBeLessThan(3 * 1024 * 1024);
    expect(await parse(bigBlob, { header: true, cast: true, worker: false })).toEqual(
      CSV.parse(bigBytes, { header: true, cast: true })
    );
    expect(await parse(bigBlob, { header: false, cast: false, worker: false })).toEqual(
      CSV.parse(bigBytes, { header: false, cast: false })
    );

    // Also test clean CRLF inline splitting with explicit newline
    const crlfRows = '1,"alpha",3.5\r\n'.repeat(Math.ceil((1.65 * 1024 * 1024) / 16));
    const crlfBlob = new Blob([crlfRows], { type: "text/csv" });
    expect(await parse(crlfBlob, { header: false, cast: true, newline: "\r\n", worker: false })).toEqual(
      CSV.parse(crlfRows, { header: false, cast: true, newline: "\r\n" })
    );

    // 2. Heterogeneous >=3MB SpanBatch: early plain ASCII chunk -> mid chunk with nums/bools/2-4byte UTF-8 + bad bytes -> late ASCII chunk
    const chunks: Uint8Array[] = [new TextEncoder().encode("id,flag,label,note\n")];
    const plainRow = new TextEncoder().encode("plain,text,austin,ok\n");
    for (let i = 0; i < 45_000; i++) chunks.push(plainRow); // fills slice 0 & first 256KB chunk with zero masks
    const mixedLeft = new TextEncoder().encode('42,true,"Orăștie 日本 🚀","ok""q"\n43,false,');
    const mixedBad = new Uint8Array([0xff, 0xc0, 0xaf, 0xed, 0xa0, 0x80]); // invalid, overlong, UTF-16 surrogate
    const mixedRight = new TextEncoder().encode(",done\n");
    for (let i = 0; i < 15_000; i++) chunks.push(mixedLeft, mixedBad, mixedRight);
    for (let i = 0; i < 65_000; i++) chunks.push(plainRow);
    const totalLen = chunks.reduce((s, c) => s + c.length, 0);
    const merged = new Uint8Array(totalLen);
    let pos = 0;
    for (const c of chunks) {
      merged.set(c, pos);
      pos += c.length;
    }
    expect(merged.byteLength).toBeGreaterThanOrEqual(3 * 1024 * 1024);
    const expectedStream = CSV.parse(merged, { header: true, cast: true });
    try {
      const gotCb: unknown[] = [];
      await client.stream.parse(new Blob([merged]), { header: true, cast: true, delimiter: "," }, r => gotCb.push(r));
      expect(gotCb).toEqual(expectedStream);

      const gotIter: unknown[] = [];
      for await (const r of client.stream.parse(new Blob([merged]), { header: true, cast: true, delimiter: "," })) {
        gotIter.push(r);
      }
      expect(gotIter).toEqual(expectedStream);
    } finally {
      client.terminateWorker();
    }
  });
});
