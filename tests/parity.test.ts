import { describe, expect, test } from "bun:test";
import * as CSV from "../src/index";
import { parseBytesJS } from "../src/parse/bytes";
import { DEFAULT_DESERIALIZE } from "../src/parse/cast";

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
        delimiter: delim,
        newline: nl,
        header: useHeader,
        cast,
      };
      const resolvedOpts = {
        header: useHeader,
        cast,
        cellDelimiter: delim,
        lineDelimiter: nl,
      };

      const strRes = CSV.parse(csvText, opts);
      const bytesRes = CSV.parse(csvBytes, opts);
      const jsBytesRes = parseBytesJS(csvBytes, resolvedOpts, DEFAULT_DESERIALIZE);

      expect(bytesRes).toEqual(strRes);
      expect(jsBytesRes).toEqual(strRes);

      const streamStr: unknown[] = [];
      const streamBytes: unknown[] = [];
      CSV.stream.parse(csvText, opts, (row) => streamStr.push(row));
      CSV.stream.parse(csvBytes, opts, (row) => streamBytes.push(row));
      expect(streamStr).toEqual(strRes as unknown[]);
      expect(streamBytes).toEqual(strRes as unknown[]);
    }
  });

  test("large >300KB quoted & unquoted multi-chunk parity between WASM SIMD128 and JS fallback", () => {
    const unquotedRow = "1001,2002,3003.5,true,false,alpha,beta,gamma\n";
    const unquotedLarge = unquotedRow.repeat(7500); // ~350KB
    const unquotedBytes = enc.encode(unquotedLarge);

    const opts = { delimiter: ",", newline: "\n", header: false, cast: true } as const;
    const resolvedOpts = { cellDelimiter: ",", lineDelimiter: "\n", header: false, cast: true } as const;
    const strRes = CSV.parse(unquotedLarge, opts);
    const bytesRes = CSV.parse(unquotedBytes, opts);
    const jsBytesRes = parseBytesJS(unquotedBytes, resolvedOpts, DEFAULT_DESERIALIZE);
    expect(bytesRes).toEqual(strRes);
    expect(jsBytesRes).toEqual(strRes);

    const quotedRow = '"alpha, ""one""",42,"multi\nline",true,"🚀 UTF-8"\r\n';
    const quotedLarge = quotedRow.repeat(7000); // ~330KB
    const quotedBytes = enc.encode(quotedLarge);
    const qOpts = { delimiter: ",", newline: "\r\n", header: false, cast: true } as const;
    const qResolvedOpts = { cellDelimiter: ",", lineDelimiter: "\r\n", header: false, cast: true } as const;
    expect(CSV.parse(quotedBytes, qOpts)).toEqual(CSV.parse(quotedLarge, qOpts));
    expect(parseBytesJS(quotedBytes, qResolvedOpts, DEFAULT_DESERIALIZE)).toEqual(
      CSV.parse(quotedLarge, qOpts)
    );
  });

  test("lossless round-trip CSV.parse(CSV.stringify(rows)) for typed arrays and objects", () => {
    const arrayData = [
      ["Alice", 30, true, "", -12.5],
      ["Bob, Jr.", 0, false, 'he said "yo"', 1e6],
      ["Line\nBreak", 42, true, "007", 3.14159],
    ];
    const encodedArr = CSV.stringify(arrayData);
    expect(CSV.parse(encodedArr, { header: false })).toEqual(arrayData);
    expect(CSV.parse(enc.encode(encodedArr), { header: false })).toEqual(arrayData);

    const objData = [
      { name: "Alice", age: 30, active: true, zip: "02138", note: "" },
      { name: 'Bob "B"', age: 0, active: false, zip: "1.38E+03", note: "a,b\nc" },
    ];
    const encodedObj = CSV.stringify(objData, { header: true });
    expect(CSV.parse(encodedObj, { header: true })).toEqual(objData);
    expect(CSV.parse(enc.encode(encodedObj), { header: true })).toEqual(objData);
  });

  test("numeric edge cases and malformed lookalikes match across string, WASM, and JS fallback", () => {
    const samples = [
      "-0,-0.0,-000,+0,5.,.5,-.,-,+,5..2",
      "1e,1E,1Ef7b82A4CAAD10,846-790-4623x4715,+1-223-666-5313x4530,2021-11-11,1e-5,1.25e+4,1e5",
      "123456789012345,1234567890123456,9007199254740992,40.07080078125,-74.933689,34.86479949951172",
      "true,false,true1,false0,tru,fals,00123,-0.001,999999999999999.9",
    ];
    // Repeat past 8KB crossover so WASM chunk readers execute across COL_NUM, COL_BOOL, COL_STR, and COL_MIXED
    const header = "c0,c1,c2,c3,c4,c5,c6,c7,c8,c9";
    const padded = [
      header,
      "1,2,3,true,false,10.5,-2.5,0,42,ok",
      ...Array.from({ length: 240 }, (_, i) => samples[i % samples.length]!),
    ].join("\n");
    const bytes = enc.encode(padded);

    for (const hasHeader of [true, false]) {
      const opts = { header: hasHeader, cast: true, delimiter: ",", newline: "\n" } as const;
      const resolvedOpts = { header: hasHeader, cast: true, cellDelimiter: ",", lineDelimiter: "\n" } as const;
      const strRows = CSV.parse(padded, opts);
      const wasmRows = CSV.parse(bytes, opts);
      const jsRows = parseBytesJS(bytes, resolvedOpts, DEFAULT_DESERIALIZE);
      expect(wasmRows).toEqual(strRows);
      expect(jsRows).toEqual(strRows);
      // Specifically verify -0 / -0.0 / -000 never produce Object.is(x, -0)
      const checkRow = hasHeader ? (wasmRows[1] as Record<string, unknown>).c0 : (wasmRows[2] as unknown[])[0];
      expect(Object.is(checkRow, 0)).toBe(true);
      const checkMinus00 = hasHeader ? (wasmRows[1] as Record<string, unknown>).c1 : (wasmRows[2] as unknown[])[1];
      expect(Object.is(checkMinus00, 0)).toBe(true);
    }
  });

  test("headerless array mode skips row 0 when profiling numeric columns (>10KB)", () => {
    for (const [delim, nl, quoted] of [
      [",", "\n", false],
      ["\t", "\n", false],
      [",", "\r\n", true],
    ] as const) {
      const header = quoted ? `"id"${delim}"score"${delim}"ratio"${delim}"tag"` : `id${delim}score${delim}ratio${delim}tag`;
      const dataRow = (i: number) =>
        quoted
          ? `${i}${delim}${(i * 1.5).toFixed(2)}${delim}${-i}${delim}"k,${i % 5}"`
          : `${i}${delim}${(i * 1.5).toFixed(2)}${delim}${-i}${delim}k${i % 5}`;
      const text = [header, ...Array.from({ length: 450 }, (_, i) => dataRow(i + 1))].join(nl);
      const bytes = enc.encode(text);
      const opts = { header: false, cast: true, delimiter: delim, newline: nl } as const;
      const resolvedOpts = { header: false, cast: true, cellDelimiter: delim, lineDelimiter: nl } as const;

      const strRows = CSV.parse(text, opts);
      const wasmRows = CSV.parse(bytes, opts);
      const jsRows = parseBytesJS(bytes, resolvedOpts, DEFAULT_DESERIALIZE);
      expect(wasmRows).toEqual(strRows);
      expect(jsRows).toEqual(strRows);
      expect(strRows[0]).toEqual(["id", "score", "ratio", "tag"]);
      expect(typeof (strRows[25] as unknown[])[0]).toBe("number");
      expect(typeof (strRows[25] as unknown[])[1]).toBe("number");

      // Single-column headerless numeric input (exercises len === 1 reader checks)
      const singleText = ["count", ...Array.from({ length: 2200 }, (_, i) => String(i))].join(nl);
      const singleBytes = enc.encode(singleText);
      const singleStr = CSV.parse(singleText, opts);
      expect(CSV.parse(singleBytes, opts)).toEqual(singleStr);
      expect(parseBytesJS(singleBytes, resolvedOpts, DEFAULT_DESERIALIZE)).toEqual(singleStr);
    }
  });

  test("string chunk readers and quoted LF line fast path recover identically from jagged rows, blank lines, and stray quotes", () => {
    const header = "a,b,c,d";
    const lines: string[] = [header];
    for (let i = 0; i < 400; i++) {
      if (i % 41 === 0) lines.push(""); // blank line
      if (i % 53 === 0) lines.push(`${i},short`); // jagged short row
      else if (i % 61 === 0) lines.push(`${i},w1,w2,w3,extra1,extra2`); // jagged wide row
      else if (i % 71 === 0) lines.push(`${i},mid"quote,${i * 0.25},end`); // stray unquoted quote
      else lines.push(`${i},${i % 2 === 0 ? "alpha" : "true"},${(i * 0.5).toFixed(1)},text`);
    }
    const text = lines.join("\n");
    const bytes = enc.encode(text);
    for (const hasHeader of [true, false]) {
      for (const cast of [false, true]) {
        const opts = { header: hasHeader, cast, delimiter: ",", newline: "\n" } as const;
        const resolvedOpts = { header: hasHeader, cast, cellDelimiter: ",", lineDelimiter: "\n" } as const;
        const sRes = CSV.parse(text, opts);
        const wRes = CSV.parse(bytes, opts);
        const jRes = parseBytesJS(bytes, resolvedOpts, DEFAULT_DESERIALIZE);
        expect(wRes).toEqual(sRes);
        expect(jRes).toEqual(sRes);
      }
    }

    // Quoted LF object fast path (trailing empty cells + escaped quote fallback recovery)
    const qLines = ["id,name,city,zip"];
    for (let i = 0; i < 200; i++) {
      if (i === 50) qLines.push(`${i},"escaped ""q""","Paris",`);
      else if (i === 120) qLines.push(`${i},unquoted`); // jagged short line disables readRawQuotedLine cleanly
      else qLines.push(`${i},"Name ${i}",,`);
    }
    const qText = qLines.join("\n");
    const qOpts = { header: true, cast: false, delimiter: ",", newline: "\n" } as const;
    expect(CSV.parse(enc.encode(qText), qOpts)).toEqual(CSV.parse(qText, qOpts));

    // Explicit short-field charScan edges (<=8 chars/cell): EOF without \n, trailing empty cell, EOF jagged short/wide, blank lines, 1-col
    const shortFixtures = [
      "a,b,c\n1,2,3\n\n4,5,\n6,7\n8,9,10,11\n12,13,",
      "a,b,c\n1,2,3\n4,5,6\n7,8",
      "h\n1\n\n2\n3,extra\n4",
      "k,v\ntrue,1\nfalse,0\nna,\nok,2.5\nx,",
    ];
    for (const fixture of shortFixtures) {
      const fBytes = enc.encode(fixture);
      for (const hasHeader of [true, false]) {
        for (const cast of [false, true]) {
          const fOpts = { header: hasHeader, cast, delimiter: ",", newline: "\n" } as const;
          const fResolvedOpts = { header: hasHeader, cast, cellDelimiter: ",", lineDelimiter: "\n" } as const;
          const strRows = CSV.parse(fixture, fOpts);
          expect(CSV.parse(fBytes, fOpts)).toEqual(strRows);
          expect(parseBytesJS(fBytes, fResolvedOpts, DEFAULT_DESERIALIZE)).toEqual(strRows);
          const cbStr: unknown[] = [];
          const cbBytes: unknown[] = [];
          CSV.stream.parse(fixture, fOpts, (r) => cbStr.push(r));
          CSV.stream.parse(fBytes, fOpts, (r) => cbBytes.push(r));
          expect(cbStr).toEqual(strRows as unknown[]);
          expect(cbBytes).toEqual(strRows as unknown[]);
        }
      }
    }
  });

  test("mixed ASCII and sparse UTF-8 multi-chunk inputs match across WASM UTF-8 JIT reader, string, JS fallback, and streaming", () => {
    const longAscii = "A".repeat(72); // >64B ASCII range check boundary
    const rows: string[] = ["id,name,city,flag,code,note"];
    for (let i = 0; i < 4800; i++) {
      const city = i % 97 === 0 ? "São Paulo, café 🚀" : i % 43 === 0 ? "München" : "Austin";
      const note = i % 101 === 0 ? 'quoted ""utf8"" café' : i % 67 === 0 ? "123é" : i % 73 === 0 ? longAscii : "ok";
      rows.push(`${i},"User ${i}","${city}",${i % 2 === 0},${i % 3 === 0 ? "00A" : "+1-555"},"${note}"`);
    }
    const text = "\uFEFF" + rows.join("\r\n");
    const bytes = enc.encode(text);
    for (const cast of [false, true]) {
      const opts = { header: true, cast, delimiter: ",", newline: "\r\n" } as const;
      const resolvedOpts = { header: true, cast, cellDelimiter: ",", lineDelimiter: "\r\n" } as const;
      const expected = CSV.parse(text, opts);
      expect(CSV.parse(bytes, opts)).toEqual(expected);
      expect(parseBytesJS(bytes, resolvedOpts, DEFAULT_DESERIALIZE)).toEqual(expected);
      const streamed: unknown[] = [];
      CSV.stream.parse(bytes, opts, (r) => streamed.push(r));
      expect(streamed).toEqual(expected);
    }

    // Also test a small <64B UTF-8 tail chunk streamed right after an ASCII chunk (nonAsciiMap tail-bit parity)
    const asciiChunk = enc.encode("h1,h2\n" + "1,ok\n".repeat(2500));
    const utf8Tail = enc.encode("99,café\n");
    const combined = new Uint8Array(asciiChunk.length + utf8Tail.length);
    combined.set(asciiChunk);
    combined.set(utf8Tail, asciiChunk.length);
    const streamOut = [...CSV.stream.parse([asciiChunk, utf8Tail], { header: true, cast: true, delimiter: ",", newline: "\n" })];
    expect(streamOut).toEqual(CSV.parse(combined, { header: true, cast: true }));
    expect(streamOut[streamOut.length - 1]).toEqual({ h1: 99, h2: "café" });
  });

  test("encoder schema probe handles narrow-then-wide decimals and late ragged rows (>300 rows)", () => {
    const objRows = Array.from({ length: 320 }, (_, i) => ({
      id: i,
      price: i < 20 ? Number((i * 0.25 + 0.1).toFixed(2)) : 123456.789123,
      tag: i % 30 === 0 ? 'say "hi"' : `t${i}`,
    }));
    const encodedObj = CSV.stringify(objRows, { header: true });
    expect(CSV.parse(encodedObj, { header: true })).toEqual(objRows);
    const streamedChunks = [...CSV.stream.stringify(objRows, { header: true })];
    expect(streamedChunks.join("")).toEqual(encodedObj);

    const arrRows: unknown[][] = [
      ["id", "amt"],
      ...Array.from({ length: 300 }, (_, i) =>
        i === 5 || i === 275 ? [i, 1.25, "extra"] : [i, i < 20 ? 1.25 : 42.123456]
      ),
    ];
    const encodedArr = CSV.stringify(arrRows, { header: false });
    expect(CSV.parse(encodedArr, { header: false })).toEqual(arrRows);

    const colInput = {
      id: new Float64Array(Array.from({ length: 300 }, (_, i) => i)),
      amt: new Float64Array(Array.from({ length: 300 }, (_, i) => (i < 20 ? 0.5 : 9999.12345))),
      note: Array.from({ length: 300 }, (_, i) => (i % 40 === 0 ? '"q"' : `n${i}`)),
    };
    const encodedCol = CSV.stringify(colInput, { header: true });
    const roundCol = CSV.parse(encodedCol, { header: true, layout: "columns" });
    expect(Array.from(roundCol.amt as Float64Array)).toEqual(Array.from(colInput.amt));
    expect(roundCol.note).toEqual(colInput.note);
  });
});
