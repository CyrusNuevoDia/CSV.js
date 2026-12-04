import { describe, expect, test } from "bun:test";
import fs from "node:fs";
import path from "node:path";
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
});
