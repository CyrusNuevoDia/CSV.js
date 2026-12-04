import { afterEach, describe, expect, test } from "bun:test";
import { parse, stream, terminateWorker } from "../src/client";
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
      expect(spawned).toBe(1);
      expect(rows.length).toBeGreaterThan(20_000);
      expect(rows[0]).toEqual({
        id: 1001,
        name: "Alice Example",
        email: "alice@example.com",
        score: 98.5,
        active: true,
      });

      // Second call reuses the warm singleton worker
      const rows2 = await parse(blob, {
        header: true,
        worker: "auto",
        workerUrl: WORKER_URL,
      });
      expect(spawned).toBe(1);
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
