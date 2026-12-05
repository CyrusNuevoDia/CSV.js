import { expect, test } from "bun:test";
import { unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parse as parseRows, stream } from "../src/index";
import { parse, type ParallelColumnarResult } from "../src/parallel/threads";

test("dense UTF-8 row parsing preserves embedded quotes, CRLF and byte-level BOM handling", () => {
  const description = '東京 👩🏽‍🔧 العربية 商品説明 ""青色""\r\n'.repeat(30);
  for (const marker of ["", "\uFEFF"]) {
    const csv = '\uFEFFid,description\r\n' + `42,"${marker}${description}"\r\n`.repeat(300);
    const bytes = new TextEncoder().encode(csv);
    expect(parseRows(bytes)).toEqual([...stream.parse(bytes)]);
    if (!marker) expect(parseRows(bytes)).toEqual(parseRows(csv));
  }
});

test("parallel columnar preserves missing trailing fields, explicit empties, and nullable booleans", async () => {
  const csv = "event;detail;ok\nA;delivered;true\nB\nC;;false\nD;queued\n";
  for (const packed of [false, true]) {
    const cols = await parse(csv, { layout: "columns", packed, delimiter: ";" }) as ParallelColumnarResult;
    expect(Array.from(cols.detail!)).toEqual(["delivered", undefined, "", "queued"]);
    expect(Array.from(cols.ok!)).toEqual([true, undefined, false, undefined]);
  }
});

test("a late multiline log entry can span a worker's planned split", async () => {
  const ordinary = '0;request completed\r\n'.repeat(4096);
  const left = "a".repeat(256 * 1024 + 5000);
  const right = "b".repeat(256 * 1024);
  const bytes = Buffer.from(`id;log\r\n${ordinary}1;"${left}""\r\n${right}"\r\n${ordinary}`);
  const file = join(tmpdir(), `supacsv-log-${crypto.randomUUID()}.csv`);
  writeFileSync(file, bytes);
  try {
    for (const input of [bytes, file]) {
      for (const packed of [false, true]) {
        const cols = await parse(input, { layout: "columns", workers: 2, packed, delimiter: ";" }) as ParallelColumnarResult;
        expect(cols.id!.length).toBe(8193);
        expect(Array.from(cols.log!)[4096]).toBe(`${left}"\r\n${right}`);
      }
    }
  } finally {
    unlinkSync(file);
  }
});

test("packed columnar advances past rows with surplus fields", async () => {
  const csv = "id,name\n1,one\n2,two,extra\n3,three\n4,four,surplus,last\n5,five\n";
  for (const cast of [true, false]) {
    const cols = await parse(csv, { layout: "columns", packed: true, cast }) as ParallelColumnarResult;
    expect(Array.from(cols.id!)).toEqual(cast ? [1, 2, 3, 4, 5] : ["1", "2", "3", "4", "5"]);
    expect(Array.from(cols.name!)).toEqual(["one", "two", "three", "four", "five"]);
  }
});
