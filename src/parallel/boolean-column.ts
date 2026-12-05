import type { BooleanColumnChunk } from "./types";

/**
 * Zero-copy bit-packed boolean column (1 bit per row, LSB-first) backed by one or
 * more `Uint8Array` bitset chunks transferred zero-copy from workers.
 */
export class BooleanColumn implements Iterable<boolean> {
  readonly chunks: readonly BooleanColumnChunk[];
  readonly length: number;
  readonly byteLength: number;

  constructor(chunks: readonly BooleanColumnChunk[]) {
    this.chunks = chunks;
    let totalRows = 0;
    let totalBytes = 0;
    for (let i = 0; i < chunks.length; i++) {
      const c = chunks[i]!;
      totalRows += c.length;
      totalBytes += c.bits.byteLength;
    }
    this.length = totalRows;
    this.byteLength = totalBytes;
  }

  private locate(index: number): { chunk: BooleanColumnChunk; local: number } | null {
    if (index < 0 || index >= this.length) return null;
    const chunks = this.chunks;
    const n = chunks.length;
    if (n === 1) return { chunk: chunks[0]!, local: index };
    let lo = 0;
    let hi = n - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      const c = chunks[mid]!;
      if (index < c.startRow) {
        hi = mid - 1;
      } else if (index >= c.startRow + c.length) {
        lo = mid + 1;
      } else {
        return { chunk: c, local: index - c.startRow };
      }
    }
    return null;
  }

  /** Returns the boolean at `index`, or `undefined` if out of bounds. */
  get(index: number): boolean | undefined {
    const loc = this.locate(index);
    if (!loc) return undefined;
    const { chunk, local } = loc;
    return ((chunk.bits[local >>> 3]! >>> (local & 7)) & 1) !== 0;
  }

  /** Materializes all cells into a standard `boolean[]`. */
  toArray(): boolean[] {
    const out = new Array<boolean>(this.length);
    const chunks = this.chunks;
    let writeIdx = 0;
    for (let ci = 0; ci < chunks.length; ci++) {
      const { bits, length } = chunks[ci]!;
      const fullBytes = length >>> 3;
      for (let b = 0; b < fullBytes; b++) {
        const byte = bits[b]!;
        out[writeIdx++] = (byte & 1) !== 0;
        out[writeIdx++] = (byte & 2) !== 0;
        out[writeIdx++] = (byte & 4) !== 0;
        out[writeIdx++] = (byte & 8) !== 0;
        out[writeIdx++] = (byte & 16) !== 0;
        out[writeIdx++] = (byte & 32) !== 0;
        out[writeIdx++] = (byte & 64) !== 0;
        out[writeIdx++] = (byte & 128) !== 0;
      }
      const rem = length & 7;
      if (rem > 0) {
        const byte = bits[fullBytes]!;
        for (let bit = 0; bit < rem; bit++) {
          out[writeIdx++] = ((byte >>> bit) & 1) !== 0;
        }
      }
    }
    return out;
  }

  *[Symbol.iterator](): IterableIterator<boolean> {
    const chunks = this.chunks;
    for (let ci = 0; ci < chunks.length; ci++) {
      const { bits, length } = chunks[ci]!;
      const fullBytes = length >>> 3;
      for (let b = 0; b < fullBytes; b++) {
        const byte = bits[b]!;
        yield (byte & 1) !== 0;
        yield (byte & 2) !== 0;
        yield (byte & 4) !== 0;
        yield (byte & 8) !== 0;
        yield (byte & 16) !== 0;
        yield (byte & 32) !== 0;
        yield (byte & 64) !== 0;
        yield (byte & 128) !== 0;
      }
      const rem = length & 7;
      if (rem > 0) {
        const byte = bits[fullBytes]!;
        for (let bit = 0; bit < rem; bit++) {
          yield ((byte >>> bit) & 1) !== 0;
        }
      }
    }
  }
}
