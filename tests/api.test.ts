import { describe, expect, test } from "bun:test";
import fs from "node:fs";
import path from "node:path";
import { createColumnarEncodeSession, createEncodeSession } from "../src/encoder";
import CSV from "../src/index";

const fixturesDir = path.join(import.meta.dir, "fixtures", "historical");

function loadHistorical(name: string): { csv: string; json: unknown } {
  return {
    csv: fs.readFileSync(path.join(fixturesDir, `${name}.csv`), "utf8"),
    json: JSON.parse(fs.readFileSync(path.join(fixturesDir, `${name}.json`), "utf8")),
  };
}

const marriageCensus = loadHistorical("marriage_census");
const worldbank = loadHistorical("worldbank");

describe("CSV v3.6.4 API contract", () => {
  test("constructor mode detection and invalid input", () => {
    const parser = new CSV("a,b\n1,2");
    expect(parser.isParser()).toBe(true);
    expect(parser.isEncoder()).toBe(false);

    const encoder = new CSV([[1, 2]]);
    expect(encoder.isParser()).toBe(false);
    expect(encoder.isEncoder()).toBe(true);

    const byteParser = new CSV(new TextEncoder().encode("a,b\n1,2"));
    expect(byteParser.isParser()).toBe(true);
    expect(byteParser.isEncoder()).toBe(false);

    expect(() => new CSV(123 as unknown as string)).toThrow("Incompatible format!");
    expect(() => new CSV(null as unknown as string)).toThrow("Incompatible format!");
    expect(() => new CSV({} as unknown as string)).toThrow("Incompatible format!");
  });

  test("wrong mode methods return undefined silently", () => {
    const parser = new CSV("1,2");
    expect(parser.encode()).toBeUndefined();

    const encoder = new CSV([[1, 2]]);
    expect(encoder.parse()).toBeUndefined();
  });

  test("set() updates options dynamically including aliases", () => {
    const csv = new CSV("1;2\n3;4", { cast: false });
    csv.set("delimiter", ";");
    csv.set("line", "\n");
    csv.set("cast", true);
    expect(csv.parse()).toEqual([
      [1, 2],
      [3, 4],
    ]);

    const enc = new CSV([[1, 2], [3, 4]]);
    enc.set("cellDelimiter", "|");
    enc.set("lineDelimiter", "\n");
    expect(enc.encode()).toBe("1|2\n3|4");
  });

  test("parse() returns empty array for empty or whitespace-only input", () => {
    expect(new CSV("").parse()).toEqual([]);
    expect(new CSV("   \r\n  ").parse()).toEqual([]);
    expect(CSV.parse("")).toEqual([]);
    expect(CSV.parse(new Uint8Array(0))).toEqual([]);
  });

  test("parse() edge cases with default autocasting", () => {
    expect(new CSV('1,2,"3,4"').parse()).toEqual([[1, 2, "3,4"]]);
    expect(new CSV('1,2,"""3,4"""').parse()).toEqual([[1, 2, '"3,4"']]);
    expect(new CSV('1,2,"3\n4"').parse()).toEqual([[1, 2, "3\n4"]]);
    expect(new CSV("1,2,3,4\r\n5,6,7,8\r\n").parse()).toEqual([
      [1, 2, 3, 4],
      [5, 6, 7, 8],
    ]);
  });

  test("parse() with header: true and header: string[]", () => {
    expect(new CSV("name,age\r\nWill,32\r\n", { header: true }).parse()).toEqual([
      { name: "Will", age: 32 },
    ]);

    const customHeaderData = "1850,20,0\r\n1850,25,1\r\n";
    expect(
      CSV.parse(customHeaderData, { header: ["year", "age", "status"] })
    ).toEqual([
      { year: 1850, age: 20, status: 0 },
      { year: 1850, age: 25, status: 1 },
    ]);
  });

  test("parse() with cast arrays and custom cast functions without mutating options", () => {
    const castOpts = ["String", "Number", "String"] as const;
    const castCopy = [...castOpts];
    const parsed = CSV.parse("name,age,tel\r\nWill,32,001009999\r\n", {
      header: true,
      cast: castCopy,
    });
    expect(parsed).toEqual([{ name: "Will", age: 32, tel: "001009999" }]);
    // Must not mutate caller's cast array
    expect(castCopy).toEqual(["String", "Number", "String"]);

    const customFn = (val: string) => (val === "" ? null : String(val));
    expect(
      CSV.parse("123,456\r\n,\r\n", { cast: [customFn, "String"] })
    ).toEqual([
      ["123", "456"],
      [null, ""],
    ]);

    // Explicitly check empty cell with Number cast
    expect(CSV.parse("123,456\r\n,\r\n", { cast: ["String", "Number"] })).toEqual([
      ["123", 456],
      ["", 0],
    ]);
  });

  test("parse() streaming via .parse(cb), .forEach(cb), and CSV.forEach()", () => {
    const input = "a,b\n1,2\n3,4";
    const rows1: unknown[] = [];
    const instance = new CSV(input, { header: true });
    const ret1 = instance.parse((row) => rows1.push(row));
    expect(ret1).toBe(instance);
    expect(rows1).toEqual([
      { a: 1, b: 2 },
      { a: 3, b: 4 },
    ]);

    const rows2: unknown[] = [];
    const ret2 = new CSV(input).forEach((row) => rows2.push(row));
    expect(rows2).toEqual([
      ["a", "b"],
      [1, 2],
      [3, 4],
    ]);
    expect(ret2).toBeInstanceOf(CSV);

    // 2-argument and 3-argument static CSV.forEach
    const rows3: unknown[] = [];
    CSV.forEach(input, (row) => rows3.push(row));
    expect(rows3).toEqual([
      ["a", "b"],
      [1, 2],
      [3, 4],
    ]);

    const rows4: unknown[] = [];
    CSV.forEach(input, { header: true, cast: false }, (row) => rows4.push(row));
    expect(rows4).toEqual([
      { a: "1", b: "2" },
      { a: "3", b: "4" },
    ]);
  });

  test("encode() basics, headers, options, and streaming", () => {
    expect(new CSV([]).encode()).toBe("");
    expect(CSV.encode([])).toBe("");

    expect(new CSV([[1, 2, "3,4"]], { line: "\n" }).encode()).toBe('1,2,"3,4"');
    expect(new CSV([[1, 2, '"3,4"']], { line: "\n" }).encode()).toBe('1,2,"""3,4"""');
    expect(new CSV([[1, 2, "3\n4"]], { line: "\n" }).encode()).toBe('1,2,"3\n4"');

    expect(new CSV([[1, 2, 3, 4], [5, 6, 7, 8]]).encode()).toBe("1,2,3,4\r\n5,6,7,8");
    expect(new CSV([{ name: "Will", age: 32 }], { header: true }).encode()).toBe(
      '"name","age"\r\n"Will",32'
    );
    expect(
      CSV.encode([[1, 2]], { header: ["colA", "colB"], delimiter: "|", lineDelimiter: "\n" })
    ).toBe('"colA"|"colB"\n1|2');

    // Mixed column types across rows (fixes v3.6.4 row-0 type lock bug)
    expect(
      CSV.encode([
        [null, 1, true],
        ["a,b", null, "yes"],
      ])
    ).toBe(',1,true\r\n"a,b",,"yes"');

    // Streaming encode with index
    const lines: Array<[string, number]> = [];
    const enc = new CSV([[1, "a"], [2, "b"]]);
    const ret = enc.forEach((line, idx) => lines.push([line as string, idx]));
    expect(ret).toBe(enc);
    expect(lines).toEqual([
      ['1,"a"', 0],
      ['2,"b"', 1],
    ]);

    const staticLines: unknown[] = [];
    CSV.forEach([{ x: 1 }, { x: 2 }], { header: true }, (line) => staticLines.push(line));
    expect(staticLines).toEqual(['"x"', "1", "2"]);
  });

  test("range encoders preserve exact numeric spellings after the data changes", () => {
    const numeric = new Float64Array(80).fill(1.25);
    const arrays = Array.from(numeric, (value) => [value]);
    const objects = Array.from(numeric, (value) => ({ value }));
    const options = { header: false, cast: true, lineDelimiter: "\n", cellDelimiter: "," };
    const sessions = [
      createEncodeSession(arrays, options),
      createEncodeSession(objects, options),
      createColumnarEncodeSession([numeric], ["value"], numeric.length, options),
    ];

    // 1.25 and 11.49 collide in the decimal cache. The neighboring float has
    // the same rounded cents as 1.25 but needs a different CSV spelling.
    const values = [1.25, 11.49, 1.25, 1.2500000000000002, -0, NaN, -Infinity, Number.MIN_VALUE];
    for (const [i, value] of values.entries()) {
      numeric[i + 1] = value;
      arrays[i + 1]![0] = value;
      objects[i + 1]!.value = value;
    }
    for (const session of sessions) {
      expect(session.encodeRange(1, 9, false)).toBe(
        "1.25\n11.49\n1.25\n1.2500000000000002\n0\nNaN\n-Infinity\n5e-324"
      );
    }
  });

  test("sampled quoted strings preserve adjacent quotes, Unicode, and late type changes", () => {
    const values: unknown[] = Array(80).fill('a"b');
    values.splice(1, 7, '"', 'a""b', '"""', '💎"\nend', null, 3, '');
    const options = { header: ['a"b'], cellDelimiter: "\t", lineDelimiter: "\n" };
    const rows = values.map((value) => [value]);
    const expected = [
      '"a""b"', '"a""b"', '""""', '"a""""b"', '"'.repeat(8), '"💎""\nend"', '', '3', '""',
      ...Array<string>(72).fill('"a""b"'),
    ];
    expect(CSV.encode(rows, options)).toBe(expected.join("\n"));
    const lines: string[] = [];
    new CSV(rows, options).encode((line) => lines.push(line));
    expect(lines).toEqual(expected);
  });

  test("flag columns preserve unsampled values and custom delimiters", () => {
    for (const sep of [",", "$`"]) {
      const rows: unknown[][] = Array.from({ length: 80 }, () => [true, 0, false]);
      rows[19]![1] = 1;
      const session = createEncodeSession(rows, {
        header: false, cast: true, cellDelimiter: sep, lineDelimiter: "\n",
      });
      rows[1] = [false, 1, true];
      rows[2] = [true, 2, false];
      rows[3] = [null, "0", true];
      expect(session.encodeRange(1, 4, false)).toBe(
        [`false${sep}1${sep}true`, `true${sep}2${sep}false`, `${sep}"0"${sep}true`].join("\n")
      );
    }
  });

  test("large ranges preserve empty lines and ragged rows across batches", () => {
    const rows: unknown[][] = Array.from({ length: 1026 }, () => [null]);
    rows[513] = ['"'];
    rows[1024] = [];
    rows[1025] = [1, 2];
    const lines = Array<string>(1025).fill("");
    lines[512] = '""""';
    lines[1024] = "1,2";
    for (const cast of [true, []] as const) {
      const session = createEncodeSession(rows, {
        header: [], cast, cellDelimiter: ",", lineDelimiter: "\r\n",
      });
      expect(session.encodeRange(1, 1026, false)).toBe(lines.join("\r\n"));
      expect(session.encodeRange(1, 1026, true)).toBe(["", ...lines].join("\r\n"));
    }
  });


  test("encode() with cast array and custom cast bound to serialize", () => {
    expect(
      new CSV(
        [
          ["123", null],
          [null, "456"],
        ],
        { cast: ["String", "Primitive"] }
      ).encode()
    ).toBe('"123",\r\n"null",456');

    const customFunc = function (this: { string: (v: unknown) => string }, val: unknown) {
      return val === null ? "" : this.string(val);
    };
    expect(
      new CSV(
        [
          ["123", null],
          [null, "456"],
        ],
        { cast: [customFunc, customFunc] }
      ).encode()
    ).toBe('"123",\r\n,"456"');
  });

  test("historical datasets: marriage_census & worldbank parse and encode match exactly", () => {
    expect(CSV.parse(marriageCensus.csv, { header: true })).toEqual(
      marriageCensus.json as Record<string, unknown>[]
    );
    expect(
      CSV.encode(marriageCensus.json as Record<string, unknown>[], {
        header: true,
        lineDelimiter: "\n",
      })
    ).toBe(marriageCensus.csv);

    expect(CSV.parse(worldbank.csv, { header: true })).toEqual(
      worldbank.json as Record<string, unknown>[]
    );
    expect(
      CSV.encode(worldbank.json as Record<string, unknown>[], {
        header: true,
        lineDelimiter: "\n",
      })
    ).toBe(worldbank.csv);
  });

  test("encode() with explicit header array respects key list and order across heterogeneous objects (#40)", () => {
    expect(
      new CSV([{ a: 1, b: 2 }, { a: 1, b: 2, c: 3 }], {
        header: ["a", "b", "c"],
      }).encode()
    ).toBe('"a","b","c"\r\n1,2,\r\n1,2,3');

    expect(
      new CSV([{ b: 2, a: 1 }, { c: 3, a: 4, b: 5 }], {
        header: ["a", "b", "c"],
        lineDelimiter: "\n",
      }).encode()
    ).toBe('"a","b","c"\n1,2,\n4,5,3');
  });

  test("parse() preserves integers outside Number.MAX_SAFE_INTEGER as strings (#45)", () => {
    const line =
      "id,maxSafe,unsafePos,unsafeNeg,floatVal\r\n" +
      "110101199001011234,9007199254740991,9007199254740992,-9007199254740992,1.5e20\r\n";
    const expected = [
      {
        id: "110101199001011234",
        maxSafe: 9007199254740991,
        unsafePos: "9007199254740992",
        unsafeNeg: "-9007199254740992",
        floatVal: 1.5e20,
      },
    ];

    expect(CSV.parse(line, { header: true })).toEqual(expected);
    expect(CSV.parse(new TextEncoder().encode(line), { header: true })).toEqual(expected);

    // Also test >= 8 KB WASM SIMD path
    const big = "id,maxSafe,unsafePos,unsafeNeg,floatVal\r\n" +
      "110101199001011234,9007199254740991,9007199254740992,-9007199254740992,1.5e20\r\n".repeat(200);
    const bigRows = CSV.parse(new TextEncoder().encode(big), { header: true }) as Record<string, unknown>[];
    expect(bigRows.length).toBe(200);
    expect(bigRows[0]).toEqual(expected[0]);
    expect(bigRows[199]).toEqual(expected[0]);
  });

  test("skip and limit work identically across string, Uint8Array, WASM, columnar, and stream (#15)", async () => {
    const preamble =
      "Report: Q4 2026\r\n" +
      "\"Multiline\r\npreamble note\"\r\n" +
      "id,name,val\r\n" +
      "1,alice,10\r\n" +
      "2,bob,20\r\n" +
      "3,carol,30\r\n" +
      "4,dave,40\r\n";
    const bytes = new TextEncoder().encode(preamble);

    const expectedAll = [
      { id: 1, name: "alice", val: 10 },
      { id: 2, name: "bob", val: 20 },
      { id: 3, name: "carol", val: 30 },
      { id: 4, name: "dave", val: 40 },
    ];
    const expectedTwo = expectedAll.slice(0, 2);

    // String & Uint8Array parse
    expect(CSV.parse(preamble, { header: true, skip: 2 })).toEqual(expectedAll);
    expect(CSV.parse(bytes, { header: true, skip: 2 })).toEqual(expectedAll);
    expect(CSV.parse(preamble, { header: true, skip: 2, limit: 2 })).toEqual(expectedTwo);
    expect(CSV.parse(bytes, { header: true, skip: 2, limit: 2 })).toEqual(expectedTwo);

    // limit: 0 and skip past EOF
    expect(CSV.parse(preamble, { header: true, skip: 2, limit: 0 })).toEqual([]);
    expect(CSV.parse(preamble, { header: true, skip: 99 })).toEqual([]);
    expect(CSV.parse(bytes, { header: true, skip: 99 })).toEqual([]);

    // Columnar layout with skip + limit
    const cols = CSV.parse(preamble, {
      header: true,
      skip: 2,
      limit: 2,
      layout: "columns",
    }) as Record<string, Float64Array | string[]>;
    expect(Array.from(cols.id as Float64Array)).toEqual([1, 2]);
    expect(cols.name).toEqual(["alice", "bob"]);

    // Sync stream (split into tiny 5-byte chunks across CRLF & multiline quotes)
    const tinyByteChunks: Uint8Array[] = [];
    for (let i = 0; i < bytes.length; i += 5) tinyByteChunks.push(bytes.subarray(i, i + 5));
    expect(Array.from(CSV.stream(tinyByteChunks, { header: true, skip: 2, limit: 2 }))).toEqual(
      expectedTwo
    );

    // Async ReadableStream cancels early when limit is reached
    let pulls = 0;
    let cancelled = false;
    const rs = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (pulls === 0) {
          controller.enqueue(bytes);
        } else {
          controller.enqueue(new TextEncoder().encode("5,eve,50\r\n".repeat(100)));
        }
        pulls++;
      },
      cancel() {
        cancelled = true;
      },
    });
    const asyncOut: unknown[] = [];
    for await (const row of CSV.stream(rs, { header: true, skip: 2, limit: 2 })) {
      asyncOut.push(row);
    }
    expect(asyncOut).toEqual(expectedTwo);
    expect(cancelled).toBe(true);
    expect(pulls).toBeLessThan(10);
  });
});
