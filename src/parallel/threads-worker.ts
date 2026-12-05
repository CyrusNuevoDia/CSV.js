import fs from "node:fs";
import { parentPort } from "node:worker_threads";
import {
  createColumnarEncodeSession,
  createEncodeSession,
  DEFAULT_SERIALIZE,
  resolveEncodeOptions,
} from "../stringify";
import type { CSVOptions } from "../types";
import { parseBytesPackedColumnar } from "./string-column";

const UTF8_ENCODER = new TextEncoder();
const HAS_NODE_BUFFER = typeof Buffer !== "undefined";
const MAX_CACHED_READ_BYTES = 12 * 1024 * 1024;
const MAX_CACHED_F64_SAB_BYTES = 12 * 1024 * 1024;
let reusableReadBuf: Buffer | null = null;
let reusableF64Sab: SharedArrayBuffer | null = null;

export interface ParseSliceRequest {
  id: number;
  kind: "parse-slice";
  filePath?: string;
  sab?: SharedArrayBuffer;
  buffer?: ArrayBuffer;
  start: number;
  end: number;
  delimCode: number;
  colCount: number;
  cast: boolean;
  sourceIndices: Int32Array | null;
  estimatedRows: number;
  allowF64Sab?: boolean;
}

export interface EncodeSliceRequest {
  id: number;
  kind: "encode-slice";
  rows?: readonly unknown[];
  columns?: readonly (Float64Array | readonly unknown[])[];
  keys?: readonly string[];
  rowCount?: number;
  includeHeader: boolean;
  options: CSVOptions;
}

export interface MergeF64Request {
  id: number;
  kind: "merge-f64";
  colIdx: number;
  totalRows: number;
  sabs: SharedArrayBuffer[];
  offs: number[];
  lens: number[];
}

export type ThreadWorkerRequest = ParseSliceRequest | EncodeSliceRequest | MergeF64Request;

export interface SerializedColumn {
  kind: "f64" | "str" | "bool";
  f64Sab?: SharedArrayBuffer;
  f64Buffer?: ArrayBuffer;
  f64ByteOffset?: number;
  f64Length?: number;
  dataBuffer?: ArrayBuffer;
  dataByteOffset?: number;
  dataLength?: number;
  offsetsBuffer?: ArrayBuffer;
  offsetsByteOffset?: number;
  offsetsLength?: number;
  bitsBuffer?: ArrayBuffer;
  bitsByteOffset?: number;
  bitsLength?: number;
}

export interface ParseSliceResponse {
  id: number;
  kind: "parse-ok";
  rowCount: number;
  columns: SerializedColumn[];
}

export interface EncodeSliceResponse {
  id: number;
  kind: "encode-ok";
  buffer: ArrayBuffer;
  byteOffset: number;
  byteLength: number;
}

export interface MergeF64Response {
  id: number;
  kind: "merge-f64-ok";
  colIdx: number;
  buffer: ArrayBuffer;
  byteOffset: number;
  length: number;
}

export interface WorkerErrorResponse {
  id: number;
  kind: "error";
  message: string;
}

export type ThreadWorkerResponse =
  | ParseSliceResponse
  | EncodeSliceResponse
  | MergeF64Response
  | WorkerErrorResponse;

if (parentPort) {
  parentPort.on("message", (msg: ThreadWorkerRequest) => {
    try {
      if (msg.kind === "parse-slice") {
        let slice: Uint8Array;
        if (msg.filePath !== undefined) {
          const len = msg.end - msg.start;
          let buf: Buffer;
          if (len <= MAX_CACHED_READ_BYTES) {
            if (reusableReadBuf === null || reusableReadBuf.length < len) {
              reusableReadBuf = Buffer.allocUnsafe(len);
            }
            buf = reusableReadBuf;
          } else {
            buf = Buffer.allocUnsafe(len);
          }
          const fd = fs.openSync(msg.filePath, "r");
          try {
            let totalRead = 0;
            while (totalRead < len) {
              const n = fs.readSync(fd, buf, totalRead, len - totalRead, msg.start + totalRead);
              if (n <= 0) break;
              totalRead += n;
            }
            slice = totalRead === len && buf.length === len ? buf : buf.subarray(0, totalRead);
          } finally {
            fs.closeSync(fd);
          }
        } else if (msg.sab !== undefined) {
          slice = HAS_NODE_BUFFER
            ? Buffer.from(msg.sab, msg.start, msg.end - msg.start)
            : new Uint8Array(msg.sab, msg.start, msg.end - msg.start);
        } else if (msg.buffer !== undefined) {
          slice = new Uint8Array(msg.buffer);
        } else {
          throw new Error("Missing slice input");
        }

        const result = parseBytesPackedColumnar(
          slice,
          msg.delimCode,
          msg.colCount,
          msg.cast,
          msg.sourceIndices,
          msg.estimatedRows
        );

        const useF64SabHint = msg.allowF64Sab === true && typeof SharedArrayBuffer !== "undefined";
        const colsLen = result.columns.length;
        // When allowF64Sab is true (1-to-1 worker pass), keep F64 columns in reusableF64Sab (up to cap)
        // so parallel multi-column merge-f64 can read all slices directly from SharedArrayBuffer.
        // When allowF64Sab is false (work-stealing), transfer large tightly-sized Float64Array buffers directly.
        const canDirectTransferF64 = !useF64SabHint && colsLen <= 16;
        const directF64 = canDirectTransferF64 ? new Uint8Array(colsLen) : null;
        let f64Bytes = 0;
        let slabBytes = 0;
        for (let i = 0; i < colsLen; i++) {
          const col = result.columns[i]!;
          if (col.kind === "f64" && col.f64) {
            const f64 = col.f64;
            const bLen = f64.byteLength;
            if (
              directF64 !== null &&
              bLen >= 64 * 1024 &&
              f64.byteOffset === 0 &&
              f64.buffer.byteLength <= bLen * 1.5
            ) {
              directF64[i] = 1;
            } else if (useF64SabHint) {
              f64Bytes += bLen;
            } else {
              slabBytes = ((slabBytes + 7) & ~7) + bLen;
            }
          } else if (col.kind === "str" && col.data && col.offsets) {
            slabBytes = ((slabBytes + 3) & ~3) + col.offsets.byteLength + col.data.byteLength;
          } else if (col.kind === "bool" && col.bits) {
            slabBytes += col.bits.byteLength;
          }
        }

        const canCacheF64Sab =
          useF64SabHint && f64Bytes > 0 && f64Bytes <= MAX_CACHED_F64_SAB_BYTES;
        if (!canCacheF64Sab && f64Bytes > 0) {
          // Move F64 bytes into transferable slab when exceeding cached SAB cap or SAB unavailable
          f64Bytes = 0;
          slabBytes = 0;
          for (let i = 0; i < colsLen; i++) {
            const col = result.columns[i]!;
            if (col.kind === "f64" && col.f64) {
              if (directF64 === null || directF64[i] === 0) {
                slabBytes = ((slabBytes + 7) & ~7) + col.f64.byteLength;
              }
            } else if (col.kind === "str" && col.data && col.offsets) {
              slabBytes = ((slabBytes + 3) & ~3) + col.offsets.byteLength + col.data.byteLength;
            } else if (col.kind === "bool" && col.bits) {
              slabBytes += col.bits.byteLength;
            }
          }
        }
        const useF64Sab = canCacheF64Sab;

        if (useF64Sab && f64Bytes > 0) {
          if (reusableF64Sab === null || reusableF64Sab.byteLength < f64Bytes) {
            reusableF64Sab = new SharedArrayBuffer(f64Bytes);
          }
        }

        let slab: ArrayBuffer | null = null;
        if (slabBytes > 0) {
          if (HAS_NODE_BUFFER && slabBytes >= 8192) {
            const slow = Buffer.allocUnsafeSlow(slabBytes);
            if (slow.byteOffset === 0 && slow.buffer.byteLength === slabBytes) {
              slab = slow.buffer as ArrayBuffer;
            }
          }
          if (slab === null) {
            slab = new ArrayBuffer(slabBytes);
          }
        }
        const slabU8 = slab !== null ? new Uint8Array(slab) : null;
        const transfer: ArrayBuffer[] = slab !== null ? [slab] : [];
        const columns: SerializedColumn[] = new Array(colsLen);
        let f64Off = 0;
        let slabOff = 0;

        for (let i = 0; i < colsLen; i++) {
          const col = result.columns[i]!;
          if (col.kind === "f64" && col.f64) {
            const bLen = col.f64.byteLength;
            if (directF64 !== null && directF64[i] === 1) {
              const ab = col.f64.buffer as ArrayBuffer;
              transfer.push(ab);
              columns[i] = {
                kind: "f64",
                f64Buffer: ab,
                f64ByteOffset: 0,
                f64Length: col.f64.length,
              };
            } else if (useF64Sab && reusableF64Sab !== null) {
              new Float64Array(reusableF64Sab, f64Off, col.f64.length).set(col.f64);
              columns[i] = {
                kind: "f64",
                f64Sab: reusableF64Sab,
                f64ByteOffset: f64Off,
                f64Length: col.f64.length,
              };
              f64Off += bLen;
            } else {
              const alignedOff = (slabOff + 7) & ~7;
              while (slabOff < alignedOff) slabU8![slabOff++] = 0;
              new Float64Array(slab!, slabOff, col.f64.length).set(col.f64);
              columns[i] = {
                kind: "f64",
                f64Buffer: slab!,
                f64ByteOffset: slabOff,
                f64Length: col.f64.length,
              };
              slabOff += bLen;
            }
          } else if (col.kind === "str" && col.data && col.offsets) {
            const alignedOff = (slabOff + 3) & ~3;
            while (slabOff < alignedOff) slabU8![slabOff++] = 0;
            const oLen = col.offsets.byteLength;
            const dLen = col.data.byteLength;
            if (oLen > 0) {
              new Uint32Array(slab!, slabOff, col.offsets.length).set(col.offsets);
            }
            const oOff = slabOff;
            slabOff += oLen;
            if (dLen > 0) {
              slabU8!.set(col.data, slabOff);
            }
            const dOff = slabOff;
            slabOff += dLen;
            columns[i] = {
              kind: "str",
              dataBuffer: slab!,
              dataByteOffset: dOff,
              dataLength: dLen,
              offsetsBuffer: slab!,
              offsetsByteOffset: oOff,
              offsetsLength: col.offsets.length,
            };
          } else if (col.kind === "bool" && col.bits) {
            const bLen = col.bits.byteLength;
            if (bLen > 0) {
              slabU8!.set(col.bits, slabOff);
            }
            columns[i] = {
              kind: "bool",
              bitsBuffer: slab!,
              bitsByteOffset: slabOff,
              bitsLength: bLen,
            };
            slabOff += bLen;
          } else {
            columns[i] = {
              kind: "str",
              dataBuffer: new ArrayBuffer(0),
              dataByteOffset: 0,
              dataLength: 0,
              offsetsBuffer: new ArrayBuffer(0),
              offsetsByteOffset: 0,
              offsetsLength: 0,
            };
          }
        }
        if (slabU8 !== null && slabOff < slabBytes) {
          slabU8.fill(0, slabOff, slabBytes);
        }

        const response: ParseSliceResponse = {
          id: msg.id,
          kind: "parse-ok",
          rowCount: result.rowCount,
          columns,
        };
        parentPort!.postMessage(response, transfer);
        return;
      }

      if (msg.kind === "encode-slice") {
        let text = "";
        if (msg.columns && msg.keys && msg.rowCount !== undefined) {
          const resolved = resolveEncodeOptions(msg.columns, msg.options);
          const session = createColumnarEncodeSession(
            msg.columns,
            msg.keys,
            msg.rowCount,
            resolved,
            DEFAULT_SERIALIZE
          );
          text = session.encodeRange(0, msg.rowCount, msg.includeHeader);
        } else if (msg.rows) {
          const resolved = resolveEncodeOptions(msg.rows, msg.options);
          const session = createEncodeSession(msg.rows, resolved, DEFAULT_SERIALIZE);
          text = session.encodeRange(0, msg.rows.length, msg.includeHeader);
        }

        const encoded = UTF8_ENCODER.encode(text);
        const buf = encoded.buffer as ArrayBuffer;
        const response: EncodeSliceResponse = {
          id: msg.id,
          kind: "encode-ok",
          buffer: buf,
          byteOffset: encoded.byteOffset,
          byteLength: encoded.byteLength,
        };
        parentPort!.postMessage(response, [buf]);
        return;
      }

      if (msg.kind === "merge-f64") {
        const bLen = msg.totalRows * 8;
        const dst = HAS_NODE_BUFFER && bLen >= 8192 ? Buffer.allocUnsafeSlow(bLen) : null;
        const useSlow =
          dst !== null && (dst.byteOffset & 7) === 0 && dst.buffer.byteLength === bLen;
        const outBuf = useSlow ? (dst.buffer as ArrayBuffer) : new ArrayBuffer(bLen);
        const dstView = useSlow ? dst : new Uint8Array(outBuf);
        let byteOff = 0;
        for (let s = 0; s < msg.sabs.length; s++) {
          const cBytes = msg.lens[s]! * 8;
          if (cBytes === 0) continue;
          if (HAS_NODE_BUFFER) {
            Buffer.from(msg.sabs[s]!, msg.offs[s]!, cBytes).copy(dstView as Buffer, byteOff);
          } else {
            dstView.set(new Uint8Array(msg.sabs[s]!, msg.offs[s]!, cBytes), byteOff);
          }
          byteOff += cBytes;
        }
        if (useSlow && byteOff < bLen) dst!.fill(0, byteOff, bLen);
        const response: MergeF64Response = {
          id: msg.id,
          kind: "merge-f64-ok",
          colIdx: msg.colIdx,
          buffer: outBuf,
          byteOffset: 0,
          length: msg.totalRows,
        };
        parentPort!.postMessage(response, [outBuf]);
      }
    } catch (err) {
      const response: WorkerErrorResponse = {
        id: msg.id,
        kind: "error",
        message: err instanceof Error ? err.message : String(err),
      };
      parentPort!.postMessage(response);
    }
  });
}
