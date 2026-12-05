import { describe, expect, test } from "bun:test";
import fs from "node:fs";
import path from "node:path";
import * as CSV from "../src/index";
import { bytes, parse, stream, stringify } from "../src/index";
import { detectDelimiter, detectNewline, parseBytes, parseString } from "../src/parse/index";
import { createColumnarEncodeSession, createEncodeSession } from "../src/stringify";

const fixturesDir = path.join(import.meta.dir, "fixtures", "historical");

function loadHistorical(name: string): { csv: string; json: unknown } {
  return {
    csv: fs.readFileSync(path.join(fixturesDir, `${name}.csv`), "utf8"),
    json: JSON.parse(fs.readFileSync(path.join(fixturesDir, `${name}.json`), "utf8")),
  };
}

const marriageCensus = loadHistorical("marriage_census");
const worldbank = loadHistorical("worldbank");

describe("supacsv v1.0 API contract", () => {
  test("root and subpath exports, default header: true / cast: true, and delimiter/newline options", async () => {
    expect("CSV" in CSV).toBe(false);
    expect("forEach" in CSV).toBe(false);
    expect("encode" in CSV).toBe(false);

    // parse defaults to header: true, cast: true
    expect(parse("a,b\n1,true\n2,false")).toEqual([
      { a: 1, b: true },
      { a: 2, b: false },
    ]);
    expect(parseString("a,b\n1,2")).toEqual([{ a: 1, b: 2 }]);
    expect(parseBytes(new TextEncoder().encode("a,b\n1,2"))).toEqual([{ a: 1, b: 2 }]);
    expect(detectDelimiter("a;b\n1;2")).toBe(";");
    expect(detectNewline("a,b\r\n1,2")).toBe("\r\n");

    // delimiter and newline options
    expect(parse("a|b;;1|2;;3|4", { delimiter: "|", newline: ";;" })).toEqual([
      { a: 1, b: 2 },
      { a: 3, b: 4 },
    ]);
    expect(parse("1;2\n3;4", { header: false, delimiter: ";", newline: "\n" })).toEqual([
      [1, 2],
      [3, 4],
    ]);

    // stringify & bytes defaults: header: true for objects/columnar, header: false for arrays
    expect(stringify([{ a: 1, b: "x" }])).toBe('"a","b"\r\n1,"x"');
    expect(stringify([{ a: 1, b: "x" }], { header: false })).toBe('1,"x"');
    expect(stringify([[1, "x"], [2, "y"]])).toBe('1,"x"\r\n2,"y"');
    expect(stringify({ a: new Float64Array([1, 2]), b: ["x", "y"] })).toBe(
      '"a","b"\r\n1,"x"\r\n2,"y"'
    );
    expect(
      stringify([[1, 2], [3, 4]], { delimiter: "|", newline: "\n" })
    ).toBe("1|2\n3|4");

    expect(bytes([{ a: 1, b: "x" }])).toEqual(new TextEncoder().encode('"a","b"\r\n1,"x"'));
    expect(bytes([[1, 2], [3, 4]], { delimiter: "|", newline: "\n" })).toEqual(
      new TextEncoder().encode("1|2\n3|4")
    );

    // stream.parse, stream.stringify, stream.bytes
    expect([...stream.parse("a,b\n1,2\n3,4")]).toEqual([
      { a: 1, b: 2 },
      { a: 3, b: 4 },
    ]);
    expect([...stream.stringify([{ a: 1, b: "x" }])].join("")).toBe('"a","b"\r\n1,"x"');
    expect(Buffer.concat([...stream.bytes([{ a: 1, b: "x" }])]).toString("utf8")).toBe(
      '"a","b"\r\n1,"x"'
    );

    async function* asyncObjects() {
      yield { a: 1, b: "x" };
      yield { a: 2, b: "y" };
    }
    const asyncStrChunks: string[] = [];
    for await (const chunk of stream.stringify(asyncObjects(), { newline: "\n" })) {
      asyncStrChunks.push(chunk);
    }
    expect(asyncStrChunks.join("")).toBe('"a","b"\n1,"x"\n2,"y"');

    const asyncByteChunks: Uint8Array[] = [];
    for await (const chunk of stream.bytes(asyncObjects(), { newline: "\n" })) {
      asyncByteChunks.push(chunk);
    }
    expect(Buffer.concat(asyncByteChunks).toString("utf8")).toBe('"a","b"\n1,"x"\n2,"y"');
  });

  test("invalid inputs throw Incompatible format!", () => {
    expect(() => parse(123 as unknown as string)).toThrow("Incompatible format!");
    expect(() => parse(null as unknown as string)).toThrow("Incompatible format!");
    expect(() => parse({} as unknown as string)).toThrow("Incompatible format!");

    expect(() => stringify(123 as unknown as never)).toThrow("Incompatible format!");
    expect(() => stringify(null as unknown as never)).toThrow("Incompatible format!");
    expect(() => stringify({} as unknown as never)).toThrow("Incompatible format!");
    expect(() => stringify({ a: 123 } as unknown as never)).toThrow("Incompatible format!");

    expect(() => bytes("not-an-array" as unknown as never)).toThrow("Incompatible format!");
    expect(() => bytes({} as unknown as never)).toThrow("Incompatible format!");

    expect(() => [...stream.parse(123 as unknown as string)]).toThrow("Incompatible format!");
    expect(() => [...stream.stringify(123 as unknown as never)]).toThrow("Incompatible format!");
    expect(() => [...stream.bytes({} as unknown as never)]).toThrow("Incompatible format!");
  });

  test("parse() returns empty array for empty or whitespace-only input", () => {
    expect(parse("")).toEqual([]);
    expect(parse("   \r\n  ")).toEqual([]);
    expect(parse("", { header: false })).toEqual([]);
    expect(parse("   \r\n  ", { header: false })).toEqual([]);
    expect(parse(new Uint8Array(0))).toEqual([]);
  });

  test("parse() edge cases with default autocasting", () => {
    expect(parse('1,2,"3,4"', { header: false })).toEqual([[1, 2, "3,4"]]);
    expect(parse('1,2,"""3,4"""', { header: false })).toEqual([[1, 2, '"3,4"']]);
    expect(parse('1,2,"3\n4"', { header: false })).toEqual([[1, 2, "3\n4"]]);
    expect(parse("1,2,3,4\r\n5,6,7,8\r\n", { header: false })).toEqual([
      [1, 2, 3, 4],
      [5, 6, 7, 8],
    ]);
  });

  test("parse() with header: true and header: string[]", () => {
    expect(parse("name,age\r\nWill,32\r\n", { header: true })).toEqual([
      { name: "Will", age: 32 },
    ]);

    const customHeaderData = "1850,20,0\r\n1850,25,1\r\n";
    expect(
      parse(customHeaderData, { header: ["year", "age", "status"] })
    ).toEqual([
      { year: 1850, age: 20, status: 0 },
      { year: 1850, age: 25, status: 1 },
    ]);
  });

  test("parse() with cast arrays and custom cast functions without mutating options", () => {
    const castOpts = ["String", "Number", "String"] as const;
    const castCopy = [...castOpts];
    const parsed = parse("name,age,tel\r\nWill,32,001009999\r\n", {
      header: true,
      cast: castCopy,
    });
    expect(parsed).toEqual([{ name: "Will", age: 32, tel: "001009999" }]);
    // Must not mutate caller's cast array
    expect(castCopy).toEqual(["String", "Number", "String"]);

    const customFn = (val: string) => (val === "" ? null : String(val));
    expect(
      parse("123,456\r\n,\r\n", { header: false, cast: [customFn, "String"] })
    ).toEqual([
      ["123", "456"],
      [null, ""],
    ]);

    // Explicitly check empty cell with Number cast
    expect(parse("123,456\r\n,\r\n", { header: false, cast: ["String", "Number"] })).toEqual([
      ["123", 456],
      ["", 0],
    ]);
  });

  test("stream.parse() supports iterator and callback modes with header: true default and header: false", () => {
    const input = "a,b\n1,2\n3,4";

    const rows1: unknown[] = [];
    const ret1 = stream.parse(input, (row) => rows1.push(row));
    expect(ret1).toBeUndefined();
    expect(rows1).toEqual([
      { a: 1, b: 2 },
      { a: 3, b: 4 },
    ]);

    const rows2: unknown[] = [];
    stream.parse(input, { header: false }, (row) => rows2.push(row));
    expect(rows2).toEqual([
      ["a", "b"],
      [1, 2],
      [3, 4],
    ]);

    const rows3: unknown[] = [];
    stream.parse(input, { header: true, cast: false }, (row) => rows3.push(row));
    expect(rows3).toEqual([
      { a: "1", b: "2" },
      { a: "3", b: "4" },
    ]);

    expect([...stream.parse(input)]).toEqual([
      { a: 1, b: 2 },
      { a: 3, b: 4 },
    ]);
  });

  test("stringify(), bytes(), stream.stringify(), and stream.bytes() basics, headers, and options", () => {
    expect(stringify([])).toBe("");
    expect(bytes([])).toEqual(new Uint8Array(0));

    expect(stringify([[1, 2, "3,4"]], { newline: "\n" })).toBe('1,2,"3,4"');
    expect(stringify([[1, 2, '"3,4"']], { newline: "\n" })).toBe('1,2,"""3,4"""');
    expect(stringify([[1, 2, "3\n4"]], { newline: "\n" })).toBe('1,2,"3\n4"');

    expect(stringify([[1, 2, 3, 4], [5, 6, 7, 8]])).toBe("1,2,3,4\r\n5,6,7,8");
    expect(stringify([{ name: "Will", age: 32 }])).toBe('"name","age"\r\n"Will",32');
    expect(
      stringify([[1, 2]], { header: ["colA", "colB"], delimiter: "|", newline: "\n" })
    ).toBe('"colA"|"colB"\n1|2');

    // Mixed column types across rows (fixes v3.6.4 row-0 type lock bug)
    expect(
      stringify([
        [null, 1, true],
        ["a,b", null, "yes"],
      ])
    ).toBe(',1,true\r\n"a,b",,"yes"');

    // Streaming stringify and bytes
    expect([...stream.stringify([[1, "a"], [2, "b"]])].join("")).toBe('1,"a"\r\n2,"b"');
    expect(Buffer.concat([...stream.bytes([{ x: 1 }, { x: 2 }])]).toString("utf8")).toBe(
      '"x"\r\n1\r\n2'
    );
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
    const options = { header: ['a"b'], delimiter: "\t", newline: "\n" };
    const rows = values.map((value) => [value]);
    const expected = [
      '"a""b"', '"a""b"', '""""', '"a""""b"', '"'.repeat(8), '"💎""\nend"', '', '3', '""',
      ...Array<string>(72).fill('"a""b"'),
    ];
    expect(stringify(rows, options)).toBe(expected.join("\n"));
    expect([...stream.stringify(rows, options)].join("")).toBe(expected.join("\n"));
  });

  test("large numeric and text tables retain each cell's spelling when a later page needs escaping", () => {
    const options = { header: false, delimiter: "\t", newline: "\n" };
    const ids = [0, 9, 10, 99, 10000, 2147483647, 2147483648, -1];
    const numbers = Array.from({ length: 3200 }, (_, i) => ({
      x: 1.25 + (i % 8), y: 1.125, z: i % 10, label: "short",
    }));
    const late = [1.2500000000000002, -0, NaN, Infinity, -Infinity, 1e21, Number.MIN_VALUE];
    late.forEach((v, i) => { numbers[1101 + i]!.x = v; });
    numbers[2150]!.label = 'a"💎\ud800';
    const text = numbers.map((_, i): Record<string, unknown> => ({
      index: ids[i % ids.length], name: "a,b", "date/time": "x\r\ny", label: "short",
    }));
    text[1555]!.label = { toString: () => '💎"\t\ufeff\ud800' };
    delete text[1801]!.name;
    for (const rows of [numbers, text]) {
      const keys = Object.keys(rows[0]!);
      const expected = rows.map(row => stringify([keys.map(k => (row as Record<string, unknown>)[k])], options)).join("\n");
      expect(stringify(rows, options)).toBe(expected);
      expect([...stream.stringify(rows, options)].join("")).toBe(expected);
      expect(Buffer.compare(bytes(rows, options), Buffer.from(expected))).toBe(0);
      expect(Buffer.compare(Buffer.concat([...stream.bytes(rows, options)]), Buffer.from(expected))).toBe(0);
    }
  });

  test("reentrant encoding preserves the current page and reads each getter once", () => {
    const inner = Array(2048).fill({ a: "inner", b: 12, c: "inside", d: "ascii" });
    const outer = Array.from({ length: 2200 }, () => ({ a: "outer", b: 34, c: "outside", d: "ascii" }));
    outer[905]!.c = 'inner"quote';
    const options = { header: false, newline: "\n" };
    const expected = outer.map(row => stringify([row], options)).join("\n");
    const referenceInner = stringify(inner, options);
    let reads = 0;
    Object.defineProperty(outer[905], "c", { get() {
      reads++;
      expect(stringify(inner, options)).toBe(referenceInner);
      return 'inner"quote';
    } });
    expect(stringify(outer, options)).toBe(expected);
    expect(reads).toBe(1);
  });

  test("wide pages expand integer markers without overwriting subsequent cells", () => {
    const keys = Array.from({ length: 64 }, (_, i) => "field" + i);
    const row = Object.fromEntries(keys.map((key, c) => [key, c % 2 ? 2147483615 : "a".repeat(30)]));
    const rows = Array<typeof row>(2048).fill(row);
    const line = stringify([row], { header: false });
    expect(stringify(rows, { header: false })).toBe(Array<string>(rows.length).fill(line).join("\r\n"));
  });

  test("iterable batches keep the first row's keys and the separator before a final empty row", async () => {
    const rows: Record<string, unknown>[] = Array.from({ length: 2000 }, (_, i) => ({ x: i, y: "a" }));
    rows.push({ extra: "unused", y: "last" }, {});
    for (const data of [rows, [...rows.slice(0, 2000), ["array"]], [...Array<unknown[]>(2000).fill(["a"]), []]]) {
      const expected = stringify(data);
      expect([...stream.stringify(data.values())].join("")).toBe(expected);
      const chunks = await Array.fromAsync(stream.stringify((async function* () { yield* data; })()));
      expect(chunks.join("")).toBe(expected);
    }
  });

  test("stream bytes preserve a surrogate pair split between a row and a custom separator", async () => {
    const rows = Array<readonly string[]>(4001).fill(["\udc00x\ud800"]);
    const options = { cast: ["primitive"] as const, newline: "\udc00\ud800" };
    const expected = Buffer.from(stringify(rows, options));
    expect(Buffer.compare(Buffer.concat([...stream.bytes(rows, options)]), expected)).toBe(0);
    expect(Buffer.compare(Buffer.concat([...stream.bytes(rows.values(), options)]), expected)).toBe(0);
    const chunks = await Array.fromAsync(stream.bytes((async function* () { yield* rows; })(), options));
    expect(Buffer.compare(Buffer.concat(chunks), expected)).toBe(0);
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

  test("stringify() with cast array and custom cast bound to serialize", () => {
    expect(
      stringify(
        [
          ["123", null],
          [null, "456"],
        ],
        { cast: ["String", "Primitive"] }
      )
    ).toBe('"123",\r\n"null",456');

    const customFunc = function (this: { string: (v: unknown) => string }, val: unknown) {
      return val === null ? "" : this.string(val);
    };
    expect(
      stringify(
        [
          ["123", null],
          [null, "456"],
        ],
        { cast: [customFunc, customFunc] }
      )
    ).toBe('"123",\r\n,"456"');
  });

  test("historical datasets: marriage_census & worldbank parse and stringify match exactly", () => {
    expect(parse(marriageCensus.csv, { header: true })).toEqual(
      marriageCensus.json as Record<string, unknown>[]
    );
    expect(
      stringify(marriageCensus.json as Record<string, unknown>[], {
        header: true,
        newline: "\n",
      })
    ).toBe(marriageCensus.csv);

    expect(parse(worldbank.csv, { header: true })).toEqual(
      worldbank.json as Record<string, unknown>[]
    );
    expect(
      stringify(worldbank.json as Record<string, unknown>[], {
        header: true,
        newline: "\n",
      })
    ).toBe(worldbank.csv);
  });

  test("stringify() with explicit header array respects key list and order across heterogeneous objects (#40)", () => {
    expect(
      stringify([{ a: 1, b: 2 }, { a: 1, b: 2, c: 3 }], {
        header: ["a", "b", "c"],
      })
    ).toBe('"a","b","c"\r\n1,2,\r\n1,2,3');

    expect(
      stringify([{ b: 2, a: 1 }, { c: 3, a: 4, b: 5 }], {
        header: ["a", "b", "c"],
        newline: "\n",
      })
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

    expect(parse(line, { header: true })).toEqual(expected);
    expect(parse(new TextEncoder().encode(line), { header: true })).toEqual(expected);

    // Also test >= 8 KB WASM SIMD path
    const big = "id,maxSafe,unsafePos,unsafeNeg,floatVal\r\n" +
      "110101199001011234,9007199254740991,9007199254740992,-9007199254740992,1.5e20\r\n".repeat(200);
    const bigRows = parse(new TextEncoder().encode(big), { header: true }) as Record<string, unknown>[];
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
    const inputBytes = new TextEncoder().encode(preamble);

    const expectedAll = [
      { id: 1, name: "alice", val: 10 },
      { id: 2, name: "bob", val: 20 },
      { id: 3, name: "carol", val: 30 },
      { id: 4, name: "dave", val: 40 },
    ];
    const expectedTwo = expectedAll.slice(0, 2);

    // String & Uint8Array parse
    expect(parse(preamble, { header: true, skip: 2 })).toEqual(expectedAll);
    expect(parse(inputBytes, { header: true, skip: 2 })).toEqual(expectedAll);
    expect(parse(preamble, { header: true, skip: 2, limit: 2 })).toEqual(expectedTwo);
    expect(parse(inputBytes, { header: true, skip: 2, limit: 2 })).toEqual(expectedTwo);

    // limit: 0 and skip past EOF
    expect(parse(preamble, { header: true, skip: 2, limit: 0 })).toEqual([]);
    expect(parse(preamble, { header: true, skip: 99 })).toEqual([]);
    expect(parse(inputBytes, { header: true, skip: 99 })).toEqual([]);

    // Columnar layout with skip + limit
    const cols = parse(preamble, {
      header: true,
      skip: 2,
      limit: 2,
      layout: "columns",
    }) as Record<string, Float64Array | string[]>;
    expect(Array.from(cols.id as Float64Array)).toEqual([1, 2]);
    expect(cols.name).toEqual(["alice", "bob"]);

    // Sync stream (split into tiny 5-byte chunks across CRLF & multiline quotes)
    const tinyByteChunks: Uint8Array[] = [];
    for (let i = 0; i < inputBytes.length; i += 5) tinyByteChunks.push(inputBytes.subarray(i, i + 5));
    expect(Array.from(stream.parse(tinyByteChunks, { header: true, skip: 2, limit: 2 }))).toEqual(
      expectedTwo
    );

    // Async ReadableStream cancels early when limit is reached
    let pulls = 0;
    let cancelled = false;
    const rs = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (pulls === 0) {
          controller.enqueue(inputBytes);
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
    for await (const row of stream.parse(rs, { header: true, skip: 2, limit: 2 })) {
      asyncOut.push(row);
    }
    expect(asyncOut).toEqual(expectedTwo);
    expect(cancelled).toBe(true);
    expect(pulls).toBeLessThan(10);
  });
});
