import { describe, expect, test } from "bun:test";
import * as CSV from "../src/index";

const enc = new TextEncoder();

describe("columns projection and layout: 'columns' analytics modes", () => {
  const sampleCSV = [
    "id,name,score,active,notes",
    '1,"Alice, A.",98.5,true,"hello ""world"""',
    '2,"Bob\nB.",42,false,"multi,comma,note"',
    "3,Charlie,77.25,true,plain",
  ].join("\r\n");

  test("columns projection matches across string, Uint8Array (JS), Uint8Array (WASM), and CSV.stream", async () => {
    const expected = [
      { active: true, name: "Alice, A." },
      { active: false, name: "Bob\nB." },
      { active: true, name: "Charlie" },
    ];

    const opts = { header: true as const, cast: true, columns: ["active", "name"] };
    expect(CSV.parse(sampleCSV, opts)).toEqual(expected);
    expect(CSV.parse(enc.encode(sampleCSV), opts)).toEqual(expected);

    // Stream sync (string & Uint8Array)
    expect(Array.from(CSV.stream.parse(sampleCSV, opts))).toEqual(expected);
    expect(Array.from(CSV.stream.parse(enc.encode(sampleCSV), opts))).toEqual(expected);

    // Stream async (tiny chunks)
    const bytes = enc.encode(sampleCSV);
    async function* chunkedBytes() {
      for (let i = 0; i < bytes.length; i += 7) {
        yield bytes.subarray(i, i + 7);
      }
    }
    const asyncOut: unknown[] = [];
    for await (const row of CSV.stream.parse(chunkedBytes(), opts)) {
      asyncOut.push(row);
    }
    expect(asyncOut).toEqual(expected);

    // Large >10KB input to exercise WASM SIMD128 chunk path
    const header = "id,name,score,active,notes\r\n";
    const bigRows: string[] = [];
    for (let i = 0; i < 400; i++) {
      bigRows.push(
        i % 5 === 0
          ? `${i},"User, #${i}",${i * 1.5},${i % 2 === 0},"quoted ""note"" ${i}"`
          : `${i},User_${i},${i * 1.5},${i % 2 === 0},plain_${i}`
      );
    }
    const bigCSV = header + bigRows.join("\r\n");
    const bigStr = CSV.parse(bigCSV, opts);
    const bigWasm = CSV.parse(enc.encode(bigCSV), opts);
    const bigStreamStr = Array.from(CSV.stream.parse(bigCSV, opts));
    const bigStreamWasm = Array.from(CSV.stream.parse(enc.encode(bigCSV), opts));
    expect(bigWasm).toEqual(bigStr);
    expect(bigStreamStr).toEqual(bigStr);
    expect(bigStreamWasm).toEqual(bigStr);
    expect(bigStr.length).toBe(400);
    expect(Object.keys(bigStr[0]!)).toEqual(["active", "name"]);
  });

  test("columns projection handles missing columns, empty columns, cast: false, and header: string[]", () => {
    const csv = "a,b,c\n1,2,3\n4,5,6\n";
    const opts = { header: true as const, columns: ["c", "missing", "a"] };
    const expected = [
      { c: 3, missing: undefined, a: 1 },
      { c: 6, missing: undefined, a: 4 },
    ];
    expect(CSV.parse(csv, opts)).toEqual(expected);
    expect(CSV.parse(enc.encode(csv), opts)).toEqual(expected);

    // cast: false
    const expectedRaw = [
      { c: "3", missing: undefined, a: "1" },
      { c: "6", missing: undefined, a: "4" },
    ];
    expect(CSV.parse(csv, { ...opts, cast: false })).toEqual(expectedRaw);
    expect(CSV.parse(enc.encode(csv), { ...opts, cast: false })).toEqual(expectedRaw);

    // empty columns array
    expect(CSV.parse(csv, { header: true, columns: [] })).toEqual([{}, {}]);
    expect(CSV.parse(enc.encode(csv), { header: true, columns: [] })).toEqual([{}, {}]);

    // custom header: string[]
    const noHdr = "10,20,30\n40,50,60\n";
    const expectedCustom = [
      { z: 30, x: 10 },
      { z: 60, x: 40 },
    ];
    expect(CSV.parse(noHdr, { header: ["x", "y", "z"], columns: ["z", "x"] })).toEqual(expectedCustom);
    expect(CSV.parse(enc.encode(noHdr), { header: ["x", "y", "z"], columns: ["z", "x"] })).toEqual(expectedCustom);
  });

  test("layout: 'columns' produces Float64Array for pure numeric columns and plain arrays for string/bool/mixed", () => {
    const csv = [
      "id,price,mixed,flag,label",
      "1,10.5,100,true,alpha",
      "2,20.25,200,false,beta",
      "3,-3.5,N/A,true,gamma",
    ].join("\n");

    for (const input of [csv, enc.encode(csv)]) {
      const cols = CSV.parse(input, { header: true, cast: true, layout: "columns" });
      expect(cols.id).toBeInstanceOf(Float64Array);
      expect(Array.from(cols.id as Float64Array)).toEqual([1, 2, 3]);

      expect(cols.price).toBeInstanceOf(Float64Array);
      expect(Array.from(cols.price as Float64Array)).toEqual([10.5, 20.25, -3.5]);

      // mixed column started numeric (100, 200) then normalized to string[] on "N/A"
      expect(Array.isArray(cols.mixed)).toBe(true);
      expect(cols.mixed).toEqual(["100", "200", "N/A"]);

      expect(Array.isArray(cols.flag)).toBe(true);
      expect(cols.flag).toEqual([true, false, true]);

      expect(Array.isArray(cols.label)).toBe(true);
      expect(cols.label).toEqual(["alpha", "beta", "gamma"]);
    }
  });

  test("layout: 'columns' with cast: false returns plain string arrays for all columns", () => {
    const csv = "a,b\n1,2\n3,4\n";
    for (const input of [csv, enc.encode(csv)]) {
      const cols = CSV.parse(input, { header: true, cast: false, layout: "columns" });
      expect(Array.isArray(cols.a)).toBe(true);
      expect(Array.isArray(cols.b)).toBe(true);
      expect(cols).toEqual({ a: ["1", "3"], b: ["2", "4"] });
    }
  });

  test("layout: 'columns' combined with columns projection matches across string and WASM (>10KB)", () => {
    const rows: string[] = ["id,cut,price,x,y,z"];
    for (let i = 0; i < 1200; i++) {
      rows.push(`${i},"Ideal",${300 + i},${(i * 0.1).toFixed(2)},${(i * 0.2).toFixed(2)},${i % 3 === 0 ? "bad" : i}`);
    }
    const bigCSV = rows.join("\n");
    const opts = {
      header: true as const,
      cast: true,
      layout: "columns" as const,
      columns: ["price", "cut", "z", "missing"],
    };

    const strCols = CSV.parse(bigCSV, opts);
    const wasmCols = CSV.parse(enc.encode(bigCSV), opts);

    expect(Object.keys(strCols)).toEqual(["price", "cut", "z", "missing"]);
    expect(Object.keys(wasmCols)).toEqual(["price", "cut", "z", "missing"]);

    // price is pure numeric -> Float64Array of length 1200 (tests Float64Array growth past 1024!)
    expect(strCols.price).toBeInstanceOf(Float64Array);
    expect(wasmCols.price).toBeInstanceOf(Float64Array);
    expect((strCols.price as Float64Array).length).toBe(1200);
    expect(Array.from(wasmCols.price as Float64Array)).toEqual(Array.from(strCols.price as Float64Array));

    // cut is string[]
    expect(wasmCols.cut).toEqual(strCols.cut);
    // z is mixed -> normalized to uniform string[]
    expect(Array.isArray(strCols.z)).toBe(true);
    expect((strCols.z as string[])[0]).toBe("bad");
    expect((strCols.z as string[])[1]).toBe("1");
    expect(wasmCols.z).toEqual(strCols.z);
    // missing -> array of undefined
    expect((strCols.missing as unknown[]).length).toBe(1200);
    expect((strCols.missing as unknown[])[0]).toBeUndefined();
    expect(wasmCols.missing).toEqual(strCols.missing);
  });

  test("layout: 'columns' handles header: false and empty/header-only inputs", () => {
    const csv = "1,a\n2,b\n";
    for (const input of [csv, enc.encode(csv)]) {
      const cols = CSV.parse(input, { header: false, cast: true, layout: "columns" });
      expect(Array.isArray(cols)).toBe(true);
      expect(cols[0]).toBeInstanceOf(Float64Array);
      expect(Array.from(cols[0] as Float64Array)).toEqual([1, 2]);
      expect(cols[1]).toEqual(["a", "b"]);
    }

    // Empty input
    expect(CSV.parse("", { header: true, layout: "columns" })).toEqual({});
    expect(CSV.parse(new Uint8Array(0), { header: true, layout: "columns" })).toEqual({});
    expect(CSV.parse("", { header: false, layout: "columns" })).toEqual([]);

    // Header-only input
    expect(CSV.parse("a,b\n", { header: true, layout: "columns" })).toEqual({ a: [], b: [] });
    expect(CSV.parse(enc.encode("a,b\n"), { header: true, layout: "columns" })).toEqual({ a: [], b: [] });
  });

  test("columnar quoted batch reader handles multi-comma quotes, CRLF boundaries, and late F64 promotion (>12KB)", () => {
    const lines = ["id,company,score,amount,flag"];
    for (let i = 0; i < 600; i++) {
      const company = i % 3 === 0 ? '"Acme, Foo, Bar, Baz LLC"' : '"Plain"';
      const score = i === 150 ? "N/A" : String(i * 0.5);
      const amount = String((i % 7 === 0 ? -1 : 1) * (i + 0.25));
      lines.push(`${i},${company},${score},${amount},${i % 2 === 0}`);
    }
    const crlf = lines.join("\r\n") + "\r\n";
    const opts = { header: true, cast: true, layout: "columns" } as const;
    const strCols = CSV.parse(crlf, opts);
    const wasmCols = CSV.parse(enc.encode(crlf), opts);

    expect(strCols.id).toBeInstanceOf(Float64Array);
    expect(wasmCols.id).toBeInstanceOf(Float64Array);
    expect(Array.from(wasmCols.id as Float64Array)).toEqual(Array.from(strCols.id as Float64Array));
    expect(wasmCols.amount).toBeInstanceOf(Float64Array);
    expect(Array.from(wasmCols.amount as Float64Array)).toEqual(Array.from(strCols.amount as Float64Array));
    expect(Array.isArray(wasmCols.score)).toBe(true);
    expect(wasmCols.score).toEqual(strCols.score);
    expect(wasmCols.company).toEqual(strCols.company);
    expect(wasmCols.flag).toEqual(strCols.flag);
  });
});
