import { describe, expect, test } from "bun:test";
import CSV from "../src/index";

const enc = new TextEncoder();

function parseBoth(input: string, opts?: Parameters<typeof CSV.parse>[1]) {
  return {
    str: CSV.parse(input, opts),
    bytes: CSV.parse(enc.encode(input), opts),
  };
}

describe("red-team RFC 4180, adversarial, security, and SIMD boundary tests", () => {
  test("UTF-8 BOM stripping for string and Uint8Array", () => {
    const expected = [
      { a: 1, b: "two" },
      { a: 3, b: "four" },
    ];
    expect(CSV.parse("\uFEFFa,b\n1,two\n3,four\n", { header: true })).toEqual(expected);

    const raw = enc.encode("a,b\n1,two\n3,four\n");
    const withBOM = new Uint8Array(3 + raw.length);
    withBOM.set([0xef, 0xbb, 0xbf], 0);
    withBOM.set(raw, 3);
    expect(CSV.parse(withBOM, { header: true })).toEqual(expected);

    // BOM-only input
    expect(CSV.parse("\uFEFF")).toEqual([]);
    expect(CSV.parse(new Uint8Array([0xef, 0xbb, 0xbf]))).toEqual([]);
  });

  test("single-cell, single-column, header-only, and blank lines", () => {
    expect(parseBoth("hello")).toEqual({ str: [["hello"]], bytes: [["hello"]] });
    expect(parseBoth("42")).toEqual({ str: [[42]], bytes: [[42]] });
    expect(parseBoth("a\nb\nc", { cast: false })).toEqual({
      str: [["a"], ["b"], ["c"]],
      bytes: [["a"], ["b"], ["c"]],
    });
    expect(parseBoth("a,b,c\n", { header: true })).toEqual({ str: [], bytes: [] });
    expect(parseBoth("a,b\r\n\r\n1,2\r\n\r\n3,4\r\n")).toEqual({
      str: [
        ["a", "b"],
        [1, 2],
        [3, 4],
      ],
      bytes: [
        ["a", "b"],
        [1, 2],
        [3, 4],
      ],
    });
    // Empty multi-cell row (,,) must be preserved
    expect(parseBoth("a,b,c\n,,\n1,2,3", { cast: false })).toEqual({
      str: [
        ["a", "b", "c"],
        ["", "", ""],
        ["1", "2", "3"],
      ],
      bytes: [
        ["a", "b", "c"],
        ["", "", ""],
        ["1", "2", "3"],
      ],
    });
  });

  test("mixed line endings (CRLF, LF, CR) in the same file", () => {
    const mixed = "a,b\r\n1,2\n3,4\r5,6\r\n";
    const expected = [
      { a: 1, b: 2 },
      { a: 3, b: 4 },
      { a: 5, b: 6 },
    ];
    expect(CSV.parse(mixed, { header: true })).toEqual(expected);
    expect(CSV.parse(enc.encode(mixed), { header: true })).toEqual(expected);
  });

  test("quote torture: consecutive quotes, embedded delimiters/newlines, multiline headers", () => {
    expect(parseBoth('"", """", """"""', { cast: false })).toEqual({
      str: [["", ' """"', ' """"""']],
      bytes: [["", ' """"', ' """"""']],
    });
    expect(parseBoth('"","""",""""""""', { cast: false })).toEqual({
      str: [["", '"', '"""']],
      bytes: [["", '"', '"""']],
    });

    const multilineHeader = '"col\n1","col""2"\r\n"val\r\n1","a,b;c"\r\n';
    expect(parseBoth(multilineHeader, { header: true })).toEqual({
      str: [{ "col\n1": "val\r\n1", 'col"2': "a,b;c" }],
      bytes: [{ "col\n1": "val\r\n1", 'col"2': "a,b;c" }],
    });
  });

  test("malformed quotes: unclosed EOF quote, stray mid-field quote, trailing chars after close", () => {
    // Unclosed quote at EOF
    expect(parseBoth('a,b\n1,"unclosed field', { cast: false })).toEqual({
      str: [
        ["a", "b"],
        ["1", "unclosed field"],
      ],
      bytes: [
        ["a", "b"],
        ["1", "unclosed field"],
      ],
    });

    // Stray mid-field quote in unquoted cell
    expect(parseBoth('foo"bar,baz\n1,2', { cast: false })).toEqual({
      str: [
        ['foo"bar', "baz"],
        ["1", "2"],
      ],
      bytes: [
        ['foo"bar', "baz"],
        ["1", "2"],
      ],
    });

    // Trailing chars after closing quote before delimiter/newline
    expect(parseBoth('"foo"bar,baz\n"x"y\n1,2', { cast: false })).toEqual({
      str: [
        ["foobar", "baz"],
        ["xy"],
        ["1", "2"],
      ],
      bytes: [
        ["foobar", "baz"],
        ["xy"],
        ["1", "2"],
      ],
    });
  });

  test("jagged rows and duplicate headers", () => {
    const jagged = "a,b,c\n1,2\n4,5,6,7\n8";
    expect(parseBoth(jagged, { header: true })).toEqual({
      str: [
        { a: 1, b: 2, c: undefined },
        { a: 4, b: 5, c: 6 },
        { a: 8, b: undefined, c: undefined },
      ],
      bytes: [
        { a: 1, b: 2, c: undefined },
        { a: 4, b: 5, c: 6 },
        { a: 8, b: undefined, c: undefined },
      ],
    });

    expect(parseBoth("x,x\n1,2", { header: true })).toEqual({
      str: [{ x: 2 }],
      bytes: [{ x: 2 }],
    });
  });

  test("security: prototype pollution and code-injection headers", () => {
    const protoCSV = "__proto__,constructor,prototype,toString,valueOf,hasOwnProperty\n1,2,3,4,5,6\n";
    for (const rows of [
      CSV.parse(protoCSV, { header: true }) as Record<string, unknown>[],
      CSV.parse(enc.encode(protoCSV), { header: true }) as Record<string, unknown>[],
    ]) {
      expect(rows.length).toBe(1);
      const row = rows[0]!;
      expect(({} as Record<string, unknown>).polluted).toBeUndefined();
      expect(Object.getPrototypeOf(row)).toBe(Object.prototype);
      expect(Object.prototype.hasOwnProperty.call(row, "__proto__")).toBe(true);
      expect(row["__proto__"]).toBe(1);
      expect(row["constructor"]).toBe(2);
      expect(row["prototype"]).toBe(3);
      expect(row["toString"]).toBe(4);
      expect(row["valueOf"]).toBe(5);
      expect(row["hasOwnProperty"]).toBe(6);
    }

    // Code injection header payload
    (globalThis as Record<string, unknown>).__CSV_PWNED__ = false;
    const evilHeader = '"a"":((globalThis.__CSV_PWNED__=true),0),""b",c\n1,2\n';
    const res = CSV.parse(evilHeader, { header: true }) as Record<string, unknown>[];
    expect((globalThis as Record<string, unknown>).__CSV_PWNED__).toBe(false);
    expect(Object.keys(res[0]!).length).toBe(2);
    delete (globalThis as Record<string, unknown>).__CSV_PWNED__;

    // Special JS line terminators U+2028 / U+2029 and backslashes in headers
    const weirdHeader = '"a\u2028b\\c",d\n1,2\n';
    expect(parseBoth(weirdHeader, { header: true })).toEqual({
      str: [{ "a\u2028b\\c": 1, d: 2 }],
      bytes: [{ "a\u2028b\\c": 1, d: 2 }],
    });
  });

  test("autocasting edge cases and mixed columns never emit NaN", () => {
    const csv = [
      "i,neg,flt,sci,qs,b1,b2,qb,emp,ws,inf,nan,mix",
      '42,-7,3.14,1.5e2,"1.38E+03",true,false,"true",,   ,Infinity,NaN,10',
      '0,-0.5,.25,-2E-1,"02138",false,true,"false",, ,-Infinity,nan,hello',
    ].join("\n");

    const expected = [
      {
        i: 42,
        neg: -7,
        flt: 3.14,
        sci: 150,
        qs: "1.38E+03",
        b1: true,
        b2: false,
        qb: "true",
        emp: "",
        ws: "   ",
        inf: "Infinity",
        nan: "NaN",
        mix: 10,
      },
      {
        i: 0,
        neg: -0.5,
        flt: 0.25,
        sci: -0.2,
        qs: "02138",
        b1: false,
        b2: true,
        qb: "false",
        emp: "",
        ws: " ",
        inf: "-Infinity",
        nan: "nan",
        mix: "hello",
      },
    ];

    expect(CSV.parse(csv, { header: true })).toEqual(expected);
    expect(CSV.parse(enc.encode(csv), { header: true })).toEqual(expected);
  });

  test("delimiter autodetection traps", () => {
    // Semicolon CSV with many commas inside quoted values
    const semi = 'name;desc\n"a";"1,2,3,4,5,6,7,8,9,10"\n"b";"1,2,3,4,5,6,7,8,9,10"\n';
    expect(parseBoth(semi, { header: true })).toEqual({
      str: [
        { name: "a", desc: "1,2,3,4,5,6,7,8,9,10" },
        { name: "b", desc: "1,2,3,4,5,6,7,8,9,10" },
      ],
      bytes: [
        { name: "a", desc: "1,2,3,4,5,6,7,8,9,10" },
        { name: "b", desc: "1,2,3,4,5,6,7,8,9,10" },
      ],
    });

    // TSV with commas inside cells
    const tsv = "k\tv\nx\t1,2,3,4\ny\t5,6,7,8\n";
    expect(parseBoth(tsv, { header: true })).toEqual({
      str: [
        { k: "x", v: "1,2,3,4" },
        { k: "y", v: "5,6,7,8" },
      ],
      bytes: [
        { k: "x", v: "1,2,3,4" },
        { k: "y", v: "5,6,7,8" },
      ],
    });

    // Pipe and caret
    expect(parseBoth("a|b\n1|2", { header: true })).toEqual({
      str: [{ a: 1, b: 2 }],
      bytes: [{ a: 1, b: 2 }],
    });
    expect(parseBoth("a^b\n1^2", { header: true })).toEqual({
      str: [{ a: 1, b: 2 }],
      bytes: [{ a: 1, b: 2 }],
    });
  });

  test("Unicode, NUL bytes, and SIMD 16/32/64-byte + 256KB chunk boundaries", () => {
    // Place quotes, delimiters, CRLF, and multi-byte UTF-8 across 16/32/64 byte offsets
    const lines: string[] = [];
    for (let i = 0; i < 40; i++) {
      const pad = "x".repeat(i % 20);
      lines.push(`${pad},"a""b${pad}日本語🚀\0",${i},${i % 2 === 0}`);
    }
    const medium = lines.join("\r\n") + "\r\n";
    expect(CSV.parse(enc.encode(medium))).toEqual(CSV.parse(medium));

    // Large >300KB buffer with multi-byte UTF-8 spanning the 256KB chunk boundary
    const chunkLine = '12345,"héllo 世界 🌍 ""test""",true,99.5\n';
    const repeats = Math.ceil(320_000 / chunkLine.length);
    const large = chunkLine.repeat(repeats);
    const largeBytes = enc.encode(large);
    expect(largeBytes.byteLength).toBeGreaterThan(300_000);

    const resStr = CSV.parse(large);
    const resBytes = CSV.parse(largeBytes);
    expect(resBytes).toEqual(resStr);
    expect(resBytes!.length).toBe(repeats);
  });
});
