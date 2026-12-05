import { expect, test } from "bun:test";
import { stringify } from "../src/stringify";

test("wide objects keep CSV escaping and property access order across blocks", () => {
  const keys = Array.from({ length: 120 }, (_, i) => `sensor_${i}`);
  const values = Array.from({ length: 75 }, (_, row) =>
    keys.map((_, col) => [row + col / 10, false, 'quoted "水"\r\n', null, ""][(row + col) % 5])
  );
  const reads: number[] = [];
  const rows = values.map((cells, row) => {
    const obj = Object.fromEntries(keys.map((key, col) => [key, cells[col]]));
    for (const col of [0, 119]) {
      Object.defineProperty(obj, keys[col]!, {
        enumerable: true,
        get() {
          reads.push(120 * row + col);
          return cells[col];
        },
      });
    }
    return obj;
  });
  const options = { header: keys, delimiter: "||", newline: "\r\n" };
  expect(stringify(rows, options)).toBe(stringify(values, options));
  expect(reads).toEqual(rows.flatMap((_, row) => [120 * row, 120 * row + 119]));
});

test("sampled high-precision numeric tables retain later string values", () => {
  const rows = Array.from({ length: 3000 }, (_, i) => ({
    position: i / 1e7 as number | string,
    gain: i % 2 ? 1.25 : -0,
  }));
  rows[2051]!.position = 'sensor "offline"';
  const options = { header: ["position", "gain"], newline: "\n" };
  expect(stringify(rows, options)).toBe(stringify(rows.map(row => [row.position, row.gain]), options));
});
