import { describe, expect, test } from "bun:test";
import CSV from "../src/index";
import { parseBytesJS } from "../src/parser-bytes";

function makePRNG(seed: number) {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

const enc = new TextEncoder();

describe("cross-engine parity and seeded fuzzing", () => {
  test("200 seeded random CSVs match across string, Uint8Array (WASM/SIMD), JS byte fallback, and forEach", () => {
    const rand = makePRNG(0x5eed2026);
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
      "Infinity",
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

    for (let i = 0; i < 200; i++) {
      const delim = delims[i % delims.length]!;
      const nl = newlines[i % newlines.length]!;
      const cols = 1 + Math.floor(rand() * 8);
      const rows = 1 + Math.floor(rand() * 25);
      const useHeader = rand() < 0.5;
      const cast = rand() < 0.5;

      const lines: string[] = [];
      if (useHeader) {
        const headerCells = Array.from({ length: cols }, (_, c) => `h_${c}_${i}`);
        lines.push(headerCells.map((h) => quoteCell(h, delim)).join(delim));
      }
      for (let r = 0; r < rows; r++) {
        const rowCols = Math.max(1, cols + (rand() < 0.15 ? (rand() < 0.5 ? -1 : 1) : 0));
        const cells: string[] = [];
        for (let c = 0; c < rowCols; c++) {
          const tok = tokens[Math.floor(rand() * tokens.length)]!;
          cells.push(quoteCell(tok, delim));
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

      const strRes = CSV.parse(csvText, opts);
      const bytesRes = CSV.parse(csvBytes, opts);
      const jsBytesRes = parseBytesJS(
        csvBytes,
        {
          header: useHeader,
          cast,
          cellDelimiter: delim,
          lineDelimiter: nl,
        },
        CSV.prototype.deserialize
      );

      expect(bytesRes).toEqual(strRes);
      expect(jsBytesRes).toEqual(strRes);

      const streamStr: unknown[] = [];
      const streamBytes: unknown[] = [];
      CSV.forEach(csvText, opts, (row) => streamStr.push(row));
      CSV.forEach(csvBytes, opts, (row) => streamBytes.push(row));
      expect(streamStr).toEqual(strRes as unknown[]);
      expect(streamBytes).toEqual(strRes as unknown[]);
    }
  });

  test("large >300KB quoted & unquoted multi-chunk parity between WASM SIMD128 and JS fallback", () => {
    const unquotedRow = "1001,2002,3003.5,true,false,alpha,beta,gamma\n";
    const unquotedLarge = unquotedRow.repeat(7500); // ~350KB
    const unquotedBytes = enc.encode(unquotedLarge);

    const opts = { cellDelimiter: ",", lineDelimiter: "\n", header: false, cast: true } as const;
    const strRes = CSV.parse(unquotedLarge, opts);
    const bytesRes = CSV.parse(unquotedBytes, opts);
    const jsBytesRes = parseBytesJS(unquotedBytes, opts, CSV.prototype.deserialize);
    expect(bytesRes).toEqual(strRes);
    expect(jsBytesRes).toEqual(strRes);

    const quotedRow = '"alpha, ""one""",42,"multi\nline",true,"🚀 UTF-8"\r\n';
    const quotedLarge = quotedRow.repeat(7000); // ~330KB
    const quotedBytes = enc.encode(quotedLarge);
    const qOpts = { cellDelimiter: ",", lineDelimiter: "\r\n", header: false, cast: true } as const;
    expect(CSV.parse(quotedBytes, qOpts)).toEqual(CSV.parse(quotedLarge, qOpts));
    expect(parseBytesJS(quotedBytes, qOpts, CSV.prototype.deserialize)).toEqual(
      CSV.parse(quotedLarge, qOpts)
    );
  });

  test("lossless round-trip CSV.parse(CSV.encode(rows)) for typed arrays and objects", () => {
    const arrayData = [
      ["Alice", 30, true, "", -12.5],
      ["Bob, Jr.", 0, false, 'he said "yo"', 1e6],
      ["Line\nBreak", 42, true, "007", 3.14159],
    ];
    const encodedArr = CSV.encode(arrayData) as string;
    expect(CSV.parse(encodedArr)).toEqual(arrayData);
    expect(CSV.parse(enc.encode(encodedArr))).toEqual(arrayData);

    const objData = [
      { name: "Alice", age: 30, active: true, zip: "02138", note: "" },
      { name: 'Bob "B"', age: 0, active: false, zip: "1.38E+03", note: "a,b\nc" },
    ];
    const encodedObj = CSV.encode(objData, { header: true }) as string;
    expect(CSV.parse(encodedObj, { header: true })).toEqual(objData);
    expect(CSV.parse(enc.encode(encodedObj), { header: true })).toEqual(objData);
  });
});
