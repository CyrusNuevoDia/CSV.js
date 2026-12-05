import { stringify } from "./stringify";
import type { CSVEncodeInput, CSVOptions } from "./types";

const USE_BUN_BUFFER = typeof Bun !== "undefined" && typeof Buffer !== "undefined";
const UTF8_ENCODER = new TextEncoder();

export function encodeUTF8String(str: string): Uint8Array {
  if (str.length === 0) return new Uint8Array(0);
  if (USE_BUN_BUFFER) {
    const buf = Buffer.from(str, "utf8");
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  }
  return UTF8_ENCODER.encode(str);
}

export function bytes(data: CSVEncodeInput, options?: CSVOptions): Uint8Array {
  return encodeUTF8String(stringify(data, options));
}
