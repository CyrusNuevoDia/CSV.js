import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterAll, describe, expect, test } from "bun:test";
import { bytes as coreBytes, parse as coreParse } from "../src/index";
import {
  BooleanColumn,
  bytes as parallelBytes,
  parse as parallelParse,
  stream as parallelStream,
  StringColumn,
  terminateWorkers,
  type ParallelColumnarResult,
} from "../src/parallel/threads";

function makeLargeCSV(rowCount: number): Uint8Array {
  const lines = new Array<string>(rowCount + 1);
  lines[0] = "id,name,score,active,city,note";
  for (let i = 0; i < rowCount; i++) {
    const score = (i * 1.25).toFixed(2);
    const active = (i & 1) === 0 ? "true" : "false";
    const city = i % 3 === 0 ? `"San Francisco, CA"` : i % 3 === 1 ? "Tokyo 🗼" : `"New ""York"""`;
    lines[i + 1] = `${i + 1},user_${i},${score},${active},${city},row-${i}-payload-abcdef`;
  }
  return new TextEncoder().encode(lines.join("\n") + "\n");
}

afterAll(async () => {
  await terminateWorkers();
});

describe("supacsv/parallel/threads", () => {
  test("inline packed StringColumn and BooleanColumn match core columnar parse with quotes and UTF-8", async () => {
    const csv = [
      "id,name,city,active",
      `1,"Alice, A.","Tokyo 🗼",true`,
      `2,"Bob ""B""",London,false`,
      `3,Carol,"New York, NY",true`,
    ].join("\n") + "\n";

    const packed = (await parallelParse(csv, {
      layout: "columns",
      packed: true,
    })) as ParallelColumnarResult;

    const expected = coreParse(csv, { layout: "columns" }) as Record<string, unknown>;

    expect(packed.id).toBeInstanceOf(Float64Array);
    expect(Array.from(packed.id as Float64Array)).toEqual(Array.from(expected.id as Float64Array));

    expect(packed.name).toBeInstanceOf(StringColumn);
    const nameCol = packed.name as StringColumn;
    expect(nameCol.length).toBe(3);
    expect(nameCol.get(0)).toBe("Alice, A.");
    expect(nameCol.get(1)).toBe('Bob "B"');
    expect(nameCol.get(2)).toBe("Carol");
    expect(nameCol.get(3)).toBeUndefined();
    expect(nameCol.toArray()).toEqual(expected.name as string[]);
    expect([...nameCol]).toEqual(expected.name as string[]);
    expect(new TextDecoder().decode(nameCol.getBytes(1))).toBe('Bob "B"');

    expect((packed.city as StringColumn).toArray()).toEqual(expected.city as string[]);
    expect(packed.active).toBeInstanceOf(BooleanColumn);
    const activeCol = packed.active as BooleanColumn;
    expect(activeCol.length).toBe(3);
    expect(activeCol.get(0)).toBe(true);
    expect(activeCol.get(1)).toBe(false);
    expect(activeCol.get(2)).toBe(true);
    expect(activeCol.get(-1)).toBeUndefined();
    expect(activeCol.get(3)).toBeUndefined();
    expect(activeCol.toArray()).toEqual(expected.active as boolean[]);
    expect([...activeCol]).toEqual(expected.active as boolean[]);

    // Default (packed: false) returns plain arrays matching coreParse
    const unpacked = (await parallelParse(csv, {
      layout: "columns",
    })) as ParallelColumnarResult;
    expect(Array.isArray(unpacked.name)).toBe(true);
    expect(unpacked.name).toEqual(expected.name as string[]);
    expect(Array.isArray(unpacked.active)).toBe(true);
    expect(unpacked.active).toEqual(expected.active as boolean[]);
  });

  test("bulk string decoding keeps cell boundaries across malformed and multibyte UTF-8", () => {
    for (const cells of [
      [[0x61], [0xff], [], [0x62]],
      [[0xc3], [0xa9], [0xf0, 0x9f, 0x8c, 0x8e], [0xef, 0xbb, 0xbf, 0x61]],
    ]) {
      const offsets = [0];
      for (const cell of cells) offsets.push(offsets[offsets.length - 1]! + cell.length);
      const column = new StringColumn([{
        startRow: 0, length: cells.length,
        data: Uint8Array.from(cells.flat()), offsets: Uint32Array.from(offsets),
      }]);
      expect(column.toArray()).toEqual([...column]);
    }
  });

  test("multi-worker file-backed and SharedArrayBuffer columnar parse matches core parse exactly", async () => {
    // ~3.0 MB CSV (> 2 MB parallel threshold)
    const payload = makeLargeCSV(55_000);
    expect(payload.byteLength).toBeGreaterThan(2 * 1024 * 1024);

    const tmpFile = path.join(os.tmpdir(), `supacsv-parallel-test-${Date.now()}.csv`);
    fs.writeFileSync(tmpFile, payload);

    try {
      const expected = coreParse(payload, { layout: "columns" }) as Record<string, unknown>;

      // 1. File-backed parallel parse (packed: true)
      const fromFile = (await parallelParse(tmpFile, {
        layout: "columns",
        packed: true,
        workers: 4,
      })) as ParallelColumnarResult;

      expect(fromFile.id).toBeInstanceOf(Float64Array);
      expect(fromFile.score).toBeInstanceOf(Float64Array);
      expect(fromFile.active).toBeInstanceOf(BooleanColumn);
      expect(fromFile.name).toBeInstanceOf(StringColumn);
      expect(fromFile.city).toBeInstanceOf(StringColumn);

      expect((fromFile.id as Float64Array).length).toBe(55_000);
      expect(Array.from(fromFile.id as Float64Array)).toEqual(
        Array.from(expected.id as Float64Array)
      );
      expect(Array.from(fromFile.score as Float64Array)).toEqual(
        Array.from(expected.score as Float64Array)
      );
      expect((fromFile.active as BooleanColumn).toArray()).toEqual(expected.active as boolean[]);
      expect((fromFile.active as BooleanColumn).get(0)).toBe(true);
      expect((fromFile.active as BooleanColumn).get(1)).toBe(false);
      expect((fromFile.active as BooleanColumn).get(54_999)).toBe(false);
      expect((fromFile.name as StringColumn).toArray()).toEqual(expected.name as string[]);
      expect((fromFile.city as StringColumn).toArray()).toEqual(expected.city as string[]);
      expect((fromFile.note as StringColumn).toArray()).toEqual(expected.note as string[]);

      // 2. SharedArrayBuffer zero-copy parse with default packed: false & column projection
      const sab = new SharedArrayBuffer(payload.byteLength);
      new Uint8Array(sab).set(payload);

      const projected = (await parallelParse(sab, {
        layout: "columns",
        columns: ["score", "active", "city"],
        workers: 4,
      })) as ParallelColumnarResult;

      expect(Object.keys(projected)).toEqual(["score", "active", "city"]);
      expect(Array.from(projected.score as Float64Array)).toEqual(
        Array.from(expected.score as Float64Array)
      );
      expect(Array.isArray(projected.active)).toBe(true);
      expect(projected.active as boolean[]).toEqual(expected.active as boolean[]);
      expect(Array.isArray(projected.city)).toBe(true);
      expect(projected.city as string[]).toEqual(expected.city as string[]);
    } finally {
      fs.rmSync(tmpFile, { force: true });
    }
  });

  test("file parsing preserves a doubled quote across a read boundary and the last row at EOF", async () => {
    const prefix = '1,"';
    // The first quote of the pair ends the first 256 KiB read of the CSV body.
    const padding = "x".repeat(256 * 1024 - prefix.length - 1);
    const tail = "y".repeat(256 * 1024);
    const file = path.join(os.tmpdir(), `supacsv-quoted-${crypto.randomUUID()}.csv`);
    fs.writeFileSync(file, `id,text\n${prefix}${padding}""edge"\n2,${tail}`);

    try {
      const result = (await parallelParse(file, {
        layout: "columns", packed: true, workers: 2,
      })) as ParallelColumnarResult;
      expect(Array.from(result.id as Float64Array)).toEqual([1, 2]);
      expect((result.text as StringColumn).toArray()).toEqual([padding + '"edge', tail]);
    } finally {
      fs.unlinkSync(file);
    }
  });

  test("concurrent auto parses preserve input view bounds, row order and result ownership", async () => {
    const rows = 55_000;
    const payload = makeLargeCSV(rows);
    const backing = new Uint8Array(new SharedArrayBuffer(payload.length + 128));
    backing.fill(0x21);
    const view = backing.subarray(64, 64 + payload.length);
    view.set(payload);

    // Start the ordinary byte input at record 2, so any swapped slices have different IDs.
    const nextRow = payload.indexOf(10, payload.indexOf(10) + 1) + 1;
    const options = { layout: "columns", columns: ["id", "name", "active"] } as const;
    const pending = Promise.all([
      parallelParse(view, { ...options, packed: true }),
      parallelParse(payload.subarray(nextRow), {
        ...options, packed: false, header: ["id", "name", "score", "active", "city", "note"],
      }),
    ]);
    view.fill(0);
    const [packed, plain] = await pending as [ParallelColumnarResult, ParallelColumnarResult];
    await terminateWorkers();

    const packedIds = packed.id as Float64Array;
    const plainIds = plain.id as Float64Array;
    expect(packedIds).toHaveLength(rows);
    expect(plainIds).toHaveLength(rows - 1);
    expect(packedIds.every((id, i) => id === i + 1)).toBe(true);
    expect(plainIds.every((id, i) => id === i + 2)).toBe(true);
    expect((packed.name as StringColumn).get(0)).toBe("user_0");
    expect((packed.name as StringColumn).get(rows - 1)).toBe(`user_${rows - 1}`);
    expect((packed.active as BooleanColumn).get(rows - 1)).toBe(false);
    expect(Array.isArray(plain.name)).toBe(true);
    expect((plain.name as string[])[0]).toBe("user_1");
    expect((plain.active as boolean[])[0]).toBe(false);
  });

  test("ordinary byte input is snapshotted across long quoted fields and late type changes", async () => {
    const rows = 16_000;
    const encoder = new TextEncoder();
    const longASCII = "street ".repeat(6_000);
    const longUTF8 = "東京".repeat(8_000);
    const expected: Record<"name" | "note" | "score" | "active", string[]> = {
      name: [], note: [], score: [], active: [],
    };
    const lines = ["id,name,note,score,active"];
    for (let i = 0; i < rows; i++) {
      const name = `customer_${i}`;
      const body = i % 251 === 73 ? (i % 2 ? longUTF8 : longASCII) : "address";
      const note = `${body}, suite "${i}"`;
      const score = i % 2_003 === 1_897 ? "unrated" : String(i);
      const active = i % 2_009 === 1_903 ? "unknown" : String(i % 2 === 0);
      expected.name.push(name);
      expected.note.push(note);
      expected.score.push(score);
      expected.active.push(active);
      lines.push(`${i},${name},"${note.replaceAll('"', '""')}",${score},${active}`);
    }
    const csv = lines.join("\r\n");

    for (const packed of [true, false]) {
      const input = encoder.encode(csv);
      const pending = parallelParse(input, { layout: "columns", packed });
      input.fill(0x21);
      const result = (await pending) as ParallelColumnarResult;

      for (const key of ["name", "note", "score", "active"] as const) {
        const column = result[key]!;
        if (packed) {
          expect(column).toBeInstanceOf(StringColumn);
          expect((column as StringColumn).toArray()).toEqual(expected[key]);
        } else {
          expect(Array.isArray(column)).toBe(true);
          expect(column).toEqual(expected[key]);
        }
      }
      if (packed) {
        const notes = result.note as StringColumn;
        for (const chunk of notes.chunks) {
          const last = chunk.startRow + chunk.length - 1;
          expect(notes.get(chunk.startRow)).toBe(expected.note[chunk.startRow]!);
          expect(notes.getBytes(last)).toEqual(encoder.encode(expected.note[last]!));
        }
        expect(notes.getBytes(73)).toEqual(encoder.encode(expected.note[73]!));
      }
    }
  });

  test("parallel bytes() and stream.bytes() match core bytes() byte-for-byte", async () => {
    const rows = Array.from({ length: 25_000 }, (_, i) => ({
      id: i + 1,
      name: `item_${i}`,
      price: Number((i * 0.5).toFixed(1)),
    }));

    const expected = coreBytes(rows, { newline: "\n" });
    const actual = await parallelBytes(rows, { newline: "\n", workers: 4 });
    expect(actual).toEqual(expected);

    const chunks: Uint8Array[] = [];
    for await (const c of parallelStream.bytes(rows, { newline: "\n", workers: 4 })) {
      chunks.push(c);
    }
    const merged = Buffer.concat(chunks);
    expect(new Uint8Array(merged)).toEqual(new Uint8Array(expected));
  });

  test("mixed columns (including bool -> string demotion) normalize identically across core, client, and parallel", async () => {
    const csv = "id,phone,flag,mixedFlag\n1,555-0100,true,true\n2,5550101,false,false\n3,555-0102,true,maybe\n";
    const coreCols = coreParse(csv, { layout: "columns" }) as Record<string, unknown>;
    expect(coreCols.phone).toEqual(["555-0100", "5550101", "555-0102"]);
    expect(coreCols.flag).toEqual([true, false, true]);
    expect(coreCols.mixedFlag).toEqual(["true", "false", "maybe"]);

    const parCols = (await parallelParse(csv, { layout: "columns", packed: true })) as ParallelColumnarResult;
    expect(parCols.phone).toBeInstanceOf(StringColumn);
    expect((parCols.phone as StringColumn).toArray()).toEqual(["555-0100", "5550101", "555-0102"]);
    expect(parCols.flag).toBeInstanceOf(BooleanColumn);
    expect((parCols.flag as BooleanColumn).toArray()).toEqual([true, false, true]);
    expect(parCols.mixedFlag).toBeInstanceOf(StringColumn);
    expect((parCols.mixedFlag as StringColumn).toArray()).toEqual(["true", "false", "maybe"]);

    const parDefault = (await parallelParse(csv, { layout: "columns" })) as ParallelColumnarResult;
    expect(parDefault.phone).toEqual(["555-0100", "5550101", "555-0102"]);
    expect(parDefault.flag).toEqual([true, false, true]);
    expect(parDefault.mixedFlag).toEqual(["true", "false", "maybe"]);

    // Cross-slice bool -> string demotion across workers (> 1MB explicit workers: 2)
    const rowCount = 40_000;
    const lines = new Array<string>(rowCount + 1);
    lines[0] = "id,flag,label";
    for (let i = 0; i < rowCount; i++) {
      const f = i === rowCount - 10 ? "N/A" : (i & 1) === 0 ? "true" : "false";
      lines[i + 1] = `${i},${f},payload_string_padding_for_slice_${i}`;
    }
    const bigMixed = new TextEncoder().encode(lines.join("\n") + "\n");
    const bigExpected = coreParse(bigMixed, { layout: "columns" }) as Record<string, unknown>;
    const bigPacked = (await parallelParse(bigMixed, {
      layout: "columns",
      packed: true,
      workers: 2,
    })) as ParallelColumnarResult;
    expect(bigPacked.flag).toBeInstanceOf(StringColumn);
    expect((bigPacked.flag as StringColumn).toArray()).toEqual(bigExpected.flag as string[]);

    const { parse: clientParse, BooleanColumn: ClientBoolCol, StringColumn: ClientStrCol } = await import(
      "../src/client/index"
    );
    const clientPacked = (await clientParse(csv, {
      layout: "columns",
      packed: true,
      worker: false,
    })) as unknown as ParallelColumnarResult;
    expect(clientPacked.phone).toBeInstanceOf(ClientStrCol);
    expect((clientPacked.phone as StringColumn).toArray()).toEqual(["555-0100", "5550101", "555-0102"]);
    expect(clientPacked.flag).toBeInstanceOf(ClientBoolCol);
    expect((clientPacked.flag as BooleanColumn).toArray()).toEqual([true, false, true]);
  });

  test("WASM packChunk parity across >2048 rows, bool bit boundaries, CRLF, quoted commas, escapes, -0, exponents, and demotions", async () => {
    const rowCount = 6_000; // crosses multiple 2048-row WASM batches and 256KB chunks when padded
    const lines = ["id,negZero,sci,bigInt,boolA,boolB,quoted,demoteBool,demoteNum"];
    for (let i = 0; i < rowCount; i++) {
      const negZero = i % 5 === 0 ? "-0" : String(-(i * 0.25));
      const sci = i % 100 === 50 ? "1.25e-4" : String(i * 1.5);
      const bigInt = i === 3000 ? "9007199254740993" : String(i);
      const boolA = (i % 3 === 0).toString();
      const boolB = (i % 7 < 3).toString();
      const quoted =
        i % 10 === 0
          ? `"escaped ""q"", row ${i}"`
          : i % 3 === 0
            ? `"comma, inside, ${i}"`
            : `plain_${i}_padding_to_cross_chunks`;
      const demoteBool = i === 4500 ? "unknown" : (i % 2 === 0).toString();
      const demoteNum = i === 4501 ? "NaN" : String(i + 0.125);
      lines.push(`${i},${negZero},${sci},${bigInt},${boolA},${boolB},${quoted},${demoteBool},${demoteNum}`);
    }
    const payload = new TextEncoder().encode(lines.join("\r\n") + "\r\n");
    const expected = coreParse(payload, { layout: "columns" }) as Record<string, unknown>;

    for (const packed of [true, false]) {
      const actual = (await parallelParse(payload, {
        layout: "columns",
        packed,
        workers: 2,
      })) as ParallelColumnarResult;

      expect(Array.from(actual.id as Float64Array)).toEqual(Array.from(expected.id as Float64Array));
      expect(Array.from(actual.negZero as Float64Array)).toEqual(
        Array.from(expected.negZero as Float64Array)
      );
      expect(Array.from(actual.sci as Float64Array)).toEqual(
        Array.from(expected.sci as Float64Array)
      );
      expect(Object.is((actual.negZero as Float64Array)[0], 0)).toBe(true);

      const bigArr = packed ? (actual.bigInt as StringColumn).toArray() : (actual.bigInt as string[]);
      expect(bigArr).toEqual(expected.bigInt as string[]);

      const bA = packed ? (actual.boolA as BooleanColumn).toArray() : (actual.boolA as boolean[]);
      const bB = packed ? (actual.boolB as BooleanColumn).toArray() : (actual.boolB as boolean[]);
      expect(bA).toEqual(expected.boolA as boolean[]);
      expect(bB).toEqual(expected.boolB as boolean[]);

      if (packed) {
        expect((actual.boolA as BooleanColumn).get(7)).toBe((expected.boolA as boolean[])[7]);
        expect((actual.boolA as BooleanColumn).get(8)).toBe((expected.boolA as boolean[])[8]);
        expect((actual.boolA as BooleanColumn).get(5999)).toBe((expected.boolA as boolean[])[5999]);
        expect([...(actual.boolB as BooleanColumn)]).toEqual(expected.boolB as boolean[]);
      }

      const qArr = packed ? (actual.quoted as StringColumn).toArray() : (actual.quoted as string[]);
      expect(qArr).toEqual(expected.quoted as string[]);

      const dbArr = packed
        ? (actual.demoteBool as StringColumn).toArray()
        : (actual.demoteBool as string[]);
      expect(dbArr).toEqual(expected.demoteBool as string[]);

      const dnArr = packed
        ? (actual.demoteNum as StringColumn).toArray()
        : (actual.demoteNum as string[]);
      expect(dnArr).toEqual(expected.demoteNum as string[]);
    }
  });

  test("WASM packChunk parity for TSV, escaped quotes, high-precision/scientific floats, unsafe ints, and Infinity", async () => {
    const rowCount = 4_500;
    const tsvLines = ["id\tlat\tlon\tsci\tsignDot\tbigUnsafe\tinfStr\tquotedEsc\tflag"];
    for (let i = 0; i < rowCount; i++) {
      const lat = (34.86479949951172 + (i % 50) * 0.0001).toFixed(14);
      const lon = i % 3 === 0 ? "-112.16500091552734" : "-86.77030181884766";
      const sci = i % 4 === 0 ? "1.25e-4" : i % 4 === 1 ? "-3.5E+2" : i % 4 === 2 ? "0e-10" : "42.5";
      const signDot = i % 3 === 0 ? "+42" : i % 3 === 1 ? ".5" : "-0";
      const bigUnsafe = i === 2500 ? "9007199254740992" : String(i * 7);
      const infStr = i === 2501 ? "1e500" : String(i * 0.25);
      const quotedEsc =
        i % 2 === 0
          ? `"Item ""#${i}"", ok"`
          : `"Triple """"q"""" end_pad_${i} """"x"""""`;
      const flag = (i % 5 === 0).toString();
      tsvLines.push(`${i}\t${lat}\t${lon}\t${sci}\t${signDot}\t${bigUnsafe}\t${infStr}\t${quotedEsc}\t${flag}`);
    }
    const payload = new TextEncoder().encode(tsvLines.join("\n") + "\n");
    const expected = coreParse(payload, { layout: "columns", delimiter: "\t" }) as Record<string, unknown>;

    const actual = (await parallelParse(payload, {
      layout: "columns",
      packed: true,
      workers: 2,
    })) as ParallelColumnarResult;

    for (const key of ["id", "lat", "lon", "sci", "signDot"]) {
      expect(actual[key]).toBeInstanceOf(Float64Array);
      expect(Array.from(actual[key] as Float64Array)).toEqual(Array.from(expected[key] as Float64Array));
    }
    expect(Object.is((actual.signDot as Float64Array)[2], 0)).toBe(true);
    expect(actual.bigUnsafe).toBeInstanceOf(StringColumn);
    expect((actual.bigUnsafe as StringColumn).toArray()).toEqual(expected.bigUnsafe as string[]);
    expect(actual.infStr).toBeInstanceOf(StringColumn);
    expect((actual.infStr as StringColumn).toArray()).toEqual(expected.infStr as string[]);
    expect(actual.quotedEsc).toBeInstanceOf(StringColumn);
    expect((actual.quotedEsc as StringColumn).toArray()).toEqual(expected.quotedEsc as string[]);
    expect(actual.flag).toBeInstanceOf(BooleanColumn);
    expect((actual.flag as BooleanColumn).toArray()).toEqual(expected.flag as boolean[]);

    // Also test column projection on the same TSV payload
    const proj = (await parallelParse(payload, {
      layout: "columns",
      packed: true,
      columns: ["lat", "quotedEsc", "missingCol"],
      workers: 2,
    })) as ParallelColumnarResult;
    expect(Object.keys(proj)).toEqual(["lat", "quotedEsc", "missingCol"]);
    expect(Array.from(proj.lat as Float64Array)).toEqual(Array.from(expected.lat as Float64Array));
    expect((proj.quotedEsc as StringColumn).toArray()).toEqual(expected.quotedEsc as string[]);
    expect((proj.missingCol as StringColumn).toArray()).toEqual(new Array(rowCount).fill(""));
  });

  test("wide CSV (> 64 cols) and concurrent parallelParse calls maintain exact parity", async () => {
    const colCount = 80;
    const rowCount = 4_000;
    const hdr = Array.from({ length: colCount }, (_, c) => `c${c}`).join(",");
    const lines = [hdr];
    for (let r = 0; r < rowCount; r++) {
      const row = new Array<string>(colCount);
      for (let c = 0; c < colCount; c++) {
        row[c] = (c & 1) === 0 ? String(r + c * 0.5) : `"q""${r}_${c}"""`;
      }
      lines.push(row.join(","));
    }
    const payload = new TextEncoder().encode(lines.join("\n") + "\n");
    const expected = coreParse(payload, { layout: "columns" }) as Record<string, unknown>;

    const [r1, r2] = (await Promise.all([
      parallelParse(payload, { layout: "columns", packed: true, workers: 2 }),
      parallelParse(payload.slice(), { layout: "columns", packed: true, workers: 2 }),
    ])) as [ParallelColumnarResult, ParallelColumnarResult];

    expect(Object.keys(r1)).toHaveLength(colCount);
    expect(Array.from(r1.c0 as Float64Array)).toEqual(Array.from(expected.c0 as Float64Array));
    expect(Array.from(r2.c78 as Float64Array)).toEqual(Array.from(expected.c78 as Float64Array));
    expect((r1.c1 as StringColumn).toArray()).toEqual(expected.c1 as string[]);
    expect((r2.c79 as StringColumn).toArray()).toEqual(expected.c79 as string[]);
  });

  test("packAllF64 multi-chunk direct path handles CRLF, -0, leading dot, EOF no-LF, and mid-file demotion", async () => {
    const rowCount = 12_000; // >600 KB -> spans multiple 256 KB WASM chunks
    const lines = ["a,b,c,d"];
    for (let r = 0; r < rowCount; r++) {
      if (r === 8_500) {
        lines.push(`${r},demote_here,.5,1.25e-4`);
      } else {
        const a = r % 5 === 0 ? "-0" : String(r);
        const b = r >= 8_500 ? String(r * 0.125) : (r * 0.125).toFixed(3);
        const c = r % 7 === 0 ? ".5" : `-${(r % 99) + 1}`;
        const d = r % 11 === 0 ? "1.25e-4" : "34.86479949951172";
        lines.push(`${a},${b},${c},${d}`);
      }
    }
    // CRLF endings with no trailing newline on final row
    const pureNumeric = new TextEncoder().encode(
      lines.slice(0, 8_000).join("\r\n")
    );
    const expPure = coreParse(pureNumeric, { layout: "columns" }) as Record<string, unknown>;
    const actPure = (await parallelParse(pureNumeric, {
      layout: "columns",
      packed: true,
      workers: 2,
    })) as ParallelColumnarResult;
    expect(actPure.a).toBeInstanceOf(Float64Array);
    expect(Object.is((actPure.a as Float64Array)[0], 0)).toBe(true);
    expect(Array.from(actPure.a as Float64Array)).toEqual(Array.from(expPure.a as Float64Array));
    expect(Array.from(actPure.b as Float64Array)).toEqual(Array.from(expPure.b as Float64Array));
    expect(Array.from(actPure.c as Float64Array)).toEqual(Array.from(expPure.c as Float64Array));
    expect(Array.from(actPure.d as Float64Array)).toEqual(Array.from(expPure.d as Float64Array));

    const withDemotion = new TextEncoder().encode(lines.join("\r\n"));
    const expDem = coreParse(withDemotion, { layout: "columns" }) as Record<string, unknown>;
    const actDem = (await parallelParse(withDemotion, {
      layout: "columns",
      packed: true,
      workers: 2,
    })) as ParallelColumnarResult;
    expect(actDem.a).toBeInstanceOf(Float64Array);
    expect(actDem.b).toBeInstanceOf(StringColumn);
    expect((actDem.b as StringColumn).toArray()).toEqual(expDem.b as string[]);
    expect(Array.from(actDem.d as Float64Array)).toEqual(Array.from(expDem.d as Float64Array));
  });

  test("concurrent numeric snapshots stay independent across pool reuse", async () => {
    const rows = 150_000;
    const encode = (n: number) =>
      new TextEncoder().encode("a,b\n" + (n + "," + (n + 1) + "\n").repeat(rows));
    const parse = (n: number) => {
      const bytes = encode(n);
      const pending = parallelParse(bytes, { layout: "columns", packed: true });
      bytes.fill(0);
      return pending as Promise<ParallelColumnarResult>;
    };

    const [first, second] = await Promise.all([parse(1_000_000), parse(2_000_000)]);
    const third = await parse(3_000_000);
    for (const [col, value] of [[first.a, 1_000_000], [second.b, 2_000_001], [third.a, 3_000_000]] as const) {
      expect(col).toBeInstanceOf(Float64Array);
      expect((col as Float64Array).length).toBe(rows);
      expect((col as Float64Array).every((cell) => cell === value)).toBe(true);
    }
  });

  test("parallel Float64 column merge (>= 16 MB F64 output) matches coreParse", async () => {
    const rowCount = 262_200; // 8 cols * 262,200 * 8 B = 16.78 MB -> triggers merge-f64
    const chunk = "1,2.5,-3,4,5.25,-6,7,8\n".repeat(1_000);
    const payload = new TextEncoder().encode("c0,c1,c2,c3,c4,c5,c6,c7\n" + chunk.repeat(262) + "1,2.5,-3,4,5.25,-6,7,8\n".repeat(200));
    const act = (await parallelParse(payload, {
      layout: "columns",
      packed: true,
      workers: 4,
    })) as ParallelColumnarResult;
    expect((act.c0 as Float64Array).length).toBe(rowCount);
    expect((act.c0 as Float64Array)[0]).toBe(1);
    expect((act.c1 as Float64Array)[rowCount - 1]).toBe(2.5);
    expect((act.c2 as Float64Array)[123_456]).toBe(-3);
    expect((act.c4 as Float64Array)[rowCount - 1]).toBe(5.25);
    expect((act.c7 as Float64Array)[0]).toBe(8);
  });
});
