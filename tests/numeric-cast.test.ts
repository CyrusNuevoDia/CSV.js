import { expect, test } from "bun:test";
import { parse } from "../src/index";

test("byte autocast rounds decimal exponents once and keeps unsafe integer IDs", () => {
  const numeric = [
    "-1.23e-7", "+.125E+2", "1.e-20", ".0000000000000000000001",
    "9007199254740991e-22", "9007199254740991e22", "9007199254740991",
    "-9007199254740991", "+00000009007199254740991", "9007199254740993.0",
    "1.234567890123456789e-12", "1e-23", "5e-324", "-1e-500", "-0e999",
  ];
  const text = ["9007199254740992", "-9007199254740993", "+9999999999999999999",
    "1e309", "1e", "1e+", "-.e1", "1.e2.2", "1e2e3", "1e0x10"];
  const fields = [...numeric, ...text];
  const expected = [...numeric.map(token => Number(token) || 0), ...text];
  // Cross the WASM threshold and the column-kind sampling window.
  const csv = "value\n" + (fields.join("\n") + "\n").repeat(64);
  const rows = parse<{ value: number | string }>(new TextEncoder().encode(csv));
  expect(rows.slice(-fields.length).map(row => row.value)).toEqual(expected);
});
