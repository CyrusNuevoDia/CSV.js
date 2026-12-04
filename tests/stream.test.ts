import { describe, expect, test } from "bun:test";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import CSV, { stream } from "../src/index";

const spectrumDir = path.join(import.meta.dir, "fixtures", "spectrum");
const distDir = path.resolve(import.meta.dir, "..", "dist");
const require = createRequire(import.meta.url);
const enc = new TextEncoder();

const SPECTRUM_CASES = [
  "comma_in_quotes",
  "empty",
  "empty_crlf",
  "escaped_quotes",
  "json",
  "location_coordinates",
  "newlines",
  "newlines_crlf",
  "quotes_and_newlines",
  "simple",
  "simple_crlf",
  "utf8",
] as const;

function makePRNG(seed: number) {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

function* chunkStringSync(text: string, size: number): IterableIterator<string> {
  for (let i = 0; i < text.length; i += size) {
    yield text.slice(i, i + size);
  }
}

function* chunkBytesSync(bytes: Uint8Array, size: number): IterableIterator<Uint8Array> {
  for (let i = 0; i < bytes.length; i += size) {
    yield bytes.subarray(i, i + size);
  }
}

async function* chunkStringAsync(text: string, size: number): AsyncGenerator<string> {
  for (let i = 0; i < text.length; i += size) {
    yield text.slice(i, i + size);
  }
}

async function* chunkBytesAsync(bytes: Uint8Array, size: number): AsyncGenerator<Uint8Array> {
  for (let i = 0; i < bytes.length; i += size) {
    yield bytes.subarray(i, i + size);
  }
}

function toReadableStream<T>(chunks: T[]): ReadableStream<T> {
  let idx = 0;
  return new ReadableStream<T>({
    pull(controller) {
      if (idx < chunks.length) {
        controller.enqueue(chunks[idx++]!);
      } else {
        controller.close();
      }
    },
  });
}

async function collectAsync<T>(it: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const item of it) out.push(item);
  return out;
}

describe("CSV.stream sync and async compliance", () => {
  for (const name of SPECTRUM_CASES) {
    const csvText = fs.readFileSync(path.join(spectrumDir, `${name}.csv`), "utf8");
    const csvBytes = fs.readFileSync(path.join(spectrumDir, `${name}.csv`));
    const expected = JSON.parse(
      fs.readFileSync(path.join(spectrumDir, `${name}.json`), "utf8")
    );

    test(`spectrum ${name} matches across sync and async streams at tiny chunk sizes`, async () => {
      // Direct single string & single Uint8Array sync iterators
      expect([...CSV.stream(csvText, { header: true, cast: false })]).toEqual(expected);
      expect([...stream(csvBytes, { header: true, cast: false })]).toEqual(expected);

      for (const size of [1, 3, 7, 17, 64]) {
        const syncStrOut = [...CSV.stream(chunkStringSync(csvText, size), { header: true, cast: false })];
        expect(syncStrOut).toEqual(expected);

        const syncByteOut = [...stream(chunkBytesSync(csvBytes, size), { header: true, cast: false })];
        expect(syncByteOut).toEqual(expected);

        const asyncStrOut = await collectAsync(
          CSV.stream(chunkStringAsync(csvText, size), { header: true, cast: false })
        );
        expect(asyncStrOut).toEqual(expected);

        const asyncByteOut = await collectAsync(
          stream(chunkBytesAsync(csvBytes, size), { header: true, cast: false })
        );
        expect(asyncByteOut).toEqual(expected);
      }

      const rsChunks: Uint8Array[] = [];
      for (let i = 0; i < csvBytes.length; i += 5) {
        rsChunks.push(csvBytes.subarray(i, i + 5));
      }
      const rsOut = await collectAsync(
        CSV.stream(toReadableStream(rsChunks), { header: true, cast: false })
      );
      expect(rsOut).toEqual(expected);
    });
  }

  test("early break stops pulling sync Iterables and cancels async ReadableStreams cleanly", async () => {
    let syncPulls = 0;
    function* syncSource() {
      syncPulls++;
      yield "a,b\n1,2\n3,4\n";
      syncPulls++;
      yield "5,6\n7,8\n";
      syncPulls++;
      yield "9,10\n";
    }
    const firstSync: unknown[] = [];
    for (const row of CSV.stream(syncSource(), {
      header: true,
      cellDelimiter: ",",
      lineDelimiter: "\n",
    })) {
      firstSync.push(row);
      if (firstSync.length === 1) break;
    }
    expect(firstSync).toEqual([{ a: 1, b: 2 }]);
    expect(syncPulls).toBe(1);

    let autoPulls = 0;
    const bigLine = "a,b\n" + "1,2\n".repeat(1200);
    function* autoSource() {
      autoPulls++;
      yield bigLine;
      autoPulls++;
      yield "3,4\n";
      autoPulls++;
      yield "5,6\n";
    }
    const firstAuto: unknown[] = [];
    for (const row of CSV.stream(autoSource(), { header: true })) {
      firstAuto.push(row);
      if (firstAuto.length === 1) break;
    }
    expect(firstAuto).toEqual([{ a: 1, b: 2 }]);
    expect(autoPulls).toBe(1);

    let asyncCancelled = false;
    let asyncPulls = 0;
    const rs = new ReadableStream<Uint8Array>({
      pull(controller) {
        asyncPulls++;
        controller.enqueue(enc.encode(asyncPulls === 1 ? "x,y\n10,20\n" : "30,40\n"));
      },
      cancel() {
        asyncCancelled = true;
      },
    });
    const firstAsync: unknown[] = [];
    for await (const row of CSV.stream(rs, { header: true })) {
      firstAsync.push(row);
      if (firstAsync.length === 1) break;
    }
    expect(firstAsync).toEqual([{ x: 10, y: 20 }]);
    expect(asyncCancelled).toBe(true);
  });

  test("120 seeded fuzz CSVs match CSV.parse across sync, async, iterator, and callback modes", async () => {
    const rand = makePRNG(0x57ea1234);
    const delims = [",", ";", "\t", "|", "^"];
    const newlines = ["\r\n", "\n", "\r"];
    const tokens = [
      "abc",
      "123",
      "-45.67",
      "0",
      "true",
      "false",
      "",
      "café",
      "日本語",
      "🚀✨",
      'say "hi"',
      "a,b;c\td|e^f",
      "line1\nline2",
      "line1\r\nline2",
      "   ",
      "00123",
      "NaN",
      'a"b"c',
    ];

    const quoteCell = (val: string, delim: string) => {
      if (
        rand() < 0.35 ||
        val.includes('"') ||
        val.includes(delim) ||
        val.includes("\n") ||
        val.includes("\r")
      ) {
        return `"${val.replace(/"/g, '""')}"`;
      }
      return val;
    };

    for (let i = 0; i < 120; i++) {
      const delim = delims[i % delims.length]!;
      const nl = newlines[i % newlines.length]!;
      const cols = 1 + Math.floor(rand() * 7);
      const rows = 1 + Math.floor(rand() * 25);
      const useHeader = rand() < 0.5;
      const cast = rand() < 0.5;

      const lines: string[] = [];
      if (useHeader) {
        const hdrs = Array.from({ length: cols }, (_, c) => `h_${c}_${i}`);
        lines.push(hdrs.map((h) => quoteCell(h, delim)).join(delim));
      }
      for (let r = 0; r < rows; r++) {
        const rowCols = Math.max(1, cols + (rand() < 0.15 ? (rand() < 0.5 ? -1 : 1) : 0));
        const cells: string[] = [];
        for (let c = 0; c < rowCols; c++) {
          cells.push(quoteCell(tokens[Math.floor(rand() * tokens.length)]!, delim));
        }
        lines.push(cells.join(delim));
      }

      const csvText = lines.join(nl) + (rand() < 0.5 ? nl : "");
      const csvBytes = enc.encode(csvText);
      const opts = {
        cellDelimiter: delim,
        lineDelimiter: nl,
        header: useHeader,
        cast,
      };

      const expected = CSV.parse(csvText, opts);
      const expectedIndices = Array.from({ length: expected.length }, (_, k) => k);

      function* randSyncStrChunks() {
        let p = 0;
        while (p < csvText.length) {
          const step = 1 + Math.floor(rand() * 19);
          yield csvText.slice(p, p + step);
          p += step;
        }
      }
      expect([...CSV.stream(randSyncStrChunks(), opts)]).toEqual(expected);

      // Sync callback returns undefined synchronously (not a Promise)
      const syncCbRows: unknown[] = [];
      const syncCbIndices: number[] = [];
      const syncRet = CSV.stream(randSyncStrChunks(), opts, (row, idx) => {
        syncCbRows.push(row);
        syncCbIndices.push(idx);
      });
      expect(syncRet).toBeUndefined();
      expect(syncCbRows).toEqual(expected);
      expect(syncCbIndices).toEqual(expectedIndices);

      async function* randByteChunks() {
        let p = 0;
        while (p < csvBytes.length) {
          const step = 1 + Math.floor(rand() * 23);
          yield csvBytes.subarray(p, p + step);
          p += step;
        }
      }
      expect(await collectAsync(CSV.stream(randByteChunks(), opts))).toEqual(expected);

      const asyncCbRows: unknown[] = [];
      const asyncCbIndices: number[] = [];
      const asyncRet = await CSV.stream(randByteChunks(), opts, (row, idx) => {
        asyncCbRows.push(row);
        asyncCbIndices.push(idx);
      });
      expect(asyncRet).toBeUndefined();
      expect(asyncCbRows).toEqual(expected);
      expect(asyncCbIndices).toEqual(expectedIndices);
    }
  });

  test("large >300KB quoted & unquoted multi-chunk streams match CSV.parse across WASM & string engines", async () => {
    const header = "id,name,score,active,note\n";
    const rows: string[] = [];
    for (let i = 0; i < 6500; i++) {
      const note =
        i % 3 === 0
          ? `"note ""${i}"",\nline2 café"`
          : `plain_${i}`;
      rows.push(`${i},user_${i},${(i * 1.25).toFixed(2)},${i % 2 === 0},${note}`);
    }
    const bigText = header + rows.join("\n") + "\n";
    const bigBytes = enc.encode(bigText);

    const expectedCast = CSV.parse(bigText, { header: true, cast: true });
    const expectedRaw = CSV.parse(bigText, { header: true, cast: false });

    expect([...CSV.stream(chunkStringSync(bigText, 11177), { header: true, cast: true })]).toEqual(
      expectedCast
    );
    expect([...CSV.stream(chunkBytesSync(bigBytes, 11177), { header: true, cast: true })]).toEqual(
      expectedCast
    );

    const wasmRows: unknown[] = [];
    await CSV.stream(chunkBytesAsync(bigBytes, 13001), { header: true, cast: false }, (row) => {
      wasmRows.push(row);
    });
    expect(wasmRows).toEqual(expectedRaw);
  });

  test("adversarial chunk boundaries: split BOM, CRLF, escaped quotes, UTF-8, blanks, and custom delimiters", async () => {
    const bomPayload = enc.encode("a,b\n1,2\n");
    const splitBomStream = toReadableStream([
      new Uint8Array([0xef]),
      new Uint8Array([0xbb]),
      new Uint8Array([0xbf]),
      bomPayload.subarray(0, 3),
      bomPayload.subarray(3),
    ]);
    expect(await collectAsync(CSV.stream(splitBomStream, { header: true }))).toEqual([
      { a: 1, b: 2 },
    ]);

    expect([...CSV.stream(["\uFEFF", "a,b\n", "1,2"], { header: true })]).toEqual([
      { a: 1, b: 2 },
    ]);

    const emojiText = "k,v\r\nhello,\"🚀\r\nworld\"\r\nfoo,\"a\"\"b\"\"c\"\r\n";
    const emojiBytes = enc.encode(emojiText);
    const emojiExpected = CSV.parse(emojiText, { header: true });
    expect([...CSV.stream(chunkBytesSync(emojiBytes, 1), { header: true })]).toEqual(
      emojiExpected
    );
    expect([...CSV.stream(chunkStringSync(emojiText, 1), { header: true })]).toEqual(
      emojiExpected
    );

    expect([...CSV.stream([] as string[])]).toEqual([]);
    expect([...CSV.stream(["", "   ", "\n  "])]).toEqual([]);
    expect(
      await collectAsync(
        CSV.stream(
          toReadableStream([new Uint8Array([0xef, 0xbb]), new Uint8Array([0xbf, 32])])
        )
      )
    ).toEqual([]);

    const leadWs = "   \na,b\n1,2\n   ";
    expect([...CSV.stream(chunkStringSync(leadWs, 2), { header: false })]).toEqual(
      CSV.parse(leadWs, { header: false })
    );
    expect([...CSV.stream(chunkBytesSync(enc.encode(leadWs), 2), { header: false })]).toEqual(
      CSV.parse(leadWs, { header: false })
    );

    const malformed = 'a"b,c\n"unclosed,"still';
    expect([
      ...CSV.stream(chunkStringSync(malformed, 2), { header: false, cast: false }),
    ]).toEqual(CSV.parse(malformed, { header: false, cast: false }));
    expect([
      ...CSV.stream(chunkBytesSync(enc.encode(malformed), 2), {
        header: false,
        cast: false,
      }),
    ]).toEqual(CSV.parse(malformed, { header: false, cast: false }));

    const customDelim = "x::y;;10::true;;20::false";
    const customOpts = {
      cellDelimiter: "::",
      lineDelimiter: ";;",
      header: true,
      cast: [(v: string) => `#${v}`, "Boolean"] as const,
    };
    expect([...CSV.stream(chunkStringSync(customDelim, 3), customOpts)]).toEqual(
      CSV.parse(customDelim, customOpts)
    );
    expect([...CSV.stream(chunkBytesSync(enc.encode(customDelim), 3), customOpts)]).toEqual(
      CSV.parse(customDelim, customOpts)
    );

    const autoTsv = "col1\tcol2\n1\talpha\n2\tbeta\n";
    expect([...CSV.stream(chunkBytesSync(enc.encode(autoTsv), 4), { header: true })]).toEqual(
      CSV.parse(autoTsv, { header: true })
    );
  });

  test("limit stops custom casting inside the current chunk and preserves user errors", () => {
    const invalid = new Error("invalid value");
    const cast = [(value: string) => {
      if (value === "bad") throw invalid;
      return value;
    }];
    for (const chunk of ["ok\nbad\n", enc.encode("ok\nbad\n")]) {
      const options = { cast, lineDelimiter: "\n", cellDelimiter: "," };
      expect([...CSV.stream([chunk], { ...options, limit: 1 })]).toEqual([["ok"]]);
      expect(() => [...CSV.stream([chunk], { ...options, limit: 2 })]).toThrow(invalid);
      expect(() => CSV.stream([chunk], { ...options, limit: 1 }, () => {
        throw invalid;
      })).toThrow(invalid);
    }
  });

  test("a large input chunk yields buffered async rows in order and closes on return", async () => {
    let closed = 0;
    async function* source() {
      try {
        yield "a\nb\nc\n" + "x\n".repeat(150000) + "bad\n";
        throw new Error("unexpected second pull");
      } finally {
        closed++;
      }
    }
    const rows = CSV.stream(source(), {
      lineDelimiter: "\n", cellDelimiter: ",",
      cast: [(value: string) => {
        if (value === "bad") throw new Error("parsed past buffered rows");
        return value;
      }],
    });
    const [a, b] = await Promise.all([rows.next(), rows.next()]);
    expect([a.value, b.value]).toEqual([["a"], ["b"]]);
    const [c, end, after] = await Promise.all([rows.next(), rows.return!(), rows.next()]);
    expect(c).toEqual({ done: false, value: ["c"] });
    expect([end.done, after.done, closed]).toEqual([true, true, 1]);
  });

  test("async iteration awaits thenable rows already buffered from the same chunk", async () => {
    const rows = CSV.stream(chunkStringAsync("then\na\nb\nc\n", 64), {
      header: true, cellDelimiter: ",", lineDelimiter: "\n",
      cast: [(value: string) => (resolve: (s: string) => void, reject: (e: Error) => void) => {
        if (value === "c") reject(new Error("rejected row"));
        else resolve(value);
      }],
    });
    expect((await rows.next()).value).toBe("a");
    expect((await rows.next()).value).toBe("b");
    await expect(rows.next()).rejects.toThrow("rejected row");
    expect((await rows.next()).done).toBe(true);
  });

  test("a fragmented multiline field survives reused byte buffers and split text", () => {
    const note = 'café,🚀"quoted"\r\n'.repeat(4500) + "end";
    const text = '1,"' + note.replaceAll('"', '""') + '"\r\n2,done';
    const bytes = enc.encode(text);
    function* reusedBuffers() {
      const buffer = Buffer.alloc(2039);
      for (const chunk of chunkBytesSync(bytes, buffer.length)) {
        buffer.set(chunk);
        yield buffer.subarray(0, chunk.length);
      }
    }
    const options = { cellDelimiter: ",", lineDelimiter: "\r\n", cast: false };
    for (const source of [reusedBuffers(), chunkStringSync(text, 2039)]) {
      expect([...CSV.stream(source, options)]).toEqual([["1", note], ["2", "done"]]);
    }
  });

  test("array rows keep their own width and later cells retain their observed type", () => {
    const prefix = '1,true,"x,y"\n'.repeat(1100);
    const text = prefix + 'false,2\n"3",text,42,extra\n0,"false",end';
    for (const cast of [false, true]) {
      const rows = [...CSV.stream(chunkBytesSync(enc.encode(text), 4093), {
        cast, lineDelimiter: "\n", cellDelimiter: ",",
      })];
      expect(rows.length).toBe(1103);
      expect(rows[0]).not.toBe(rows[1]);
      expect(rows[0]).toEqual(cast ? [1, true, "x,y"] : ["1", "true", "x,y"]);
      expect(rows.slice(-3)).toEqual(cast
        ? [[false, 2], ["3", "text", 42, "extra"], [0, "false", "end"]]
        : [["false", "2"], ["3", "text", "42", "extra"], ["0", "false", "end"]]);
    }
  });

  test("iterator result completion is read once per upstream pull", async () => {
    function source() {
      let pulls = 0;
      return {
        [Symbol.iterator]() { return this; },
        next() {
          if (++pulls > 2) return { done: true as const, value: "" };
          let read = false;
          return {
            get done() {
              if (read) throw new Error("read done twice");
              read = true;
              return false as const;
            },
            value: pulls + "\n",
          };
        },
      };
    }
    const options = { lineDelimiter: "\n", cellDelimiter: "," };
    expect([...CSV.stream(source(), options)]).toEqual([[1], [2]]);
    const sync = source();
    const rows: unknown[] = [];
    await CSV.stream({ [Symbol.asyncIterator]: () => ({
      next: async () => sync.next(),
    }) }, options, row => rows.push(row));
    expect(rows).toEqual([[1], [2]]);
  });

  test("bulk byte skip preserves quoted lines, split CRLF, and an outer callback's tape", () => {
    const options = { lineDelimiter: "\r\n", cellDelimiter: ",", cast: false };
    const row = '"discard\r\nthis",x\r\n';
    const prefix = row.repeat(900);
    const bytes = enc.encode(prefix + "keep,1\r\nkeep,2");
    const source = [bytes.subarray(0, prefix.length - 1), bytes.subarray(prefix.length - 1)];
    expect([...CSV.stream(source, { ...options, skip: 900 })]).toEqual([["keep", "1"], ["keep", "2"]]);
    const outer = "left,right\r\n".repeat(1024);
    const rows: unknown[] = [];
    CSV.stream([enc.encode(outer)], options, (record, index) => {
      if (index === 20) {
        expect(CSV.parse(bytes, { ...options, skip: 1000 })).toEqual([]);
        expect(CSV.parse(bytes, { ...options, limit: 2 })).toEqual([
          ["discard\r\nthis", "x"], ["discard\r\nthis", "x"],
        ]);
      }
      rows.push(record);
    });
    expect(rows).toEqual(Array.from({ length: 1024 }, () => ["left", "right"]));
  });

  test("a short detection prefix followed by a large chunk preserves every projected row", () => {
    const values = Array.from({ length: 4200 }, (_, i) => ({
      id: i, note: i % 17 === 0 ? 'first\r\n"second"' : "left,right",
    }));
    const text = "\uFEFFid,unused,note\r\n" + values.map(({ id, note }) =>
      `${id},café,"${note.replaceAll('"', '""')}"`).join("\r\n");
    const options = { header: true as const, cast: true, columns: ["id", "note"] };
    const bytes = enc.encode(text);
    for (const chunks of [
      [text.slice(0, 2), text.slice(2)],
      [bytes.subarray(0, 1), bytes.subarray(1)],
    ]) {
      expect([...CSV.stream(chunks, options)]).toEqual(values);
      const rows: unknown[] = [];
      CSV.stream(chunks, options, (row, index) => { rows[index] = row; });
      expect(rows).toEqual(values);
    }
  });

  test("built ESM and CJS bundles expose CSV.stream and stream", async () => {
    const esm = await import(path.join(distDir, "index.mjs"));
    expect(typeof esm.stream).toBe("function");
    expect(typeof esm.default.stream).toBe("function");

    const cjsPath = path.join(distDir, "index.cjs");
    delete require.cache[cjsPath];
    const cjs = require(cjsPath);
    expect(typeof cjs.stream).toBe("function");
  });
});
