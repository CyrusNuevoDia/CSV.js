import fs from "node:fs";
import { parentPort, workerData } from "node:worker_threads";
import {
  createColumnarEncodeSession,
  createEncodeSession,
  DEFAULT_SERIALIZE,
  resolveEncodeOptions,
} from "../stringify";
import { getWASMSIMDScanner } from "../parse/wasm-simd";
import type { CSVOptions } from "../types";
import { createFileSlice, parseBytesPackedColumnar, type PackedGroups, type PackedInputReader, type PackedSliceResult } from "./string-column";
import { getCompiledPackerModule } from "./wasm-packer";

const UTF8_ENCODER = new TextEncoder();
const HAS_NODE_BUFFER = typeof Buffer !== "undefined";
const MAX_CACHED_F64_SAB_BYTES = 12 * 1024 * 1024;
let reusableF64Sab: SharedArrayBuffer | null = null;

export interface ParseSliceRequest {
  id: number;
  kind: "parse-slice";
  filePath?: string;
  sab?: SharedArrayBuffer;
  buffer?: ArrayBuffer;
  blocks?: ArrayBuffer[];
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

export interface ParseSliceResponse extends PackedSliceResult {
  id: number;
  kind: "parse-ok";
  groupData?: ArrayBuffer[];
  groupSlabs?: ArrayBuffer[];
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

function readOwnedBlocks(buffers: ArrayBuffer[], length: number): PackedInputReader {
  const blocks = buffers.map(buffer => new Uint8Array(buffer));
  const stride = blocks[0]!.length;
  return {
    blocks,
    length,
    readInto(target, targetOffset, size, position) {
      let i = Math.floor(position / stride);
      let from = position % stride;
      let copied = 0;
      while (copied < size) {
        const block = blocks[i++]!;
        const count = Math.min(size - copied, block.length - from);
        const bytes = count === block.length ? block : block.subarray(from, from + count);
        target.set(bytes, targetOffset + copied);
        copied += count;
        from = 0;
      }
      return copied;
    },
  };
}

function transferColumns(
  result: PackedSliceResult,
  shared: SharedArrayBuffer | null,
  transfer: ArrayBuffer[]
): void {
  let sharedOffset = 0;
  for (const col of result.columns) {
    if (col.kind === "str") {
      transfer.push(col.data!.buffer as ArrayBuffer, col.offsets!.buffer as ArrayBuffer);
    } else if (col.kind === "bool") {
      transfer.push(col.bits!.buffer as ArrayBuffer);
    } else if (shared) {
      const values = col.f64!;
      col.f64 = new Float64Array(shared, sharedOffset, values.length);
      col.f64.set(values);
      sharedOffset += values.byteLength;
    } else {
      transfer.push(col.f64!.buffer as ArrayBuffer);
    }
  }
}

if (parentPort) {
  if (workerData?.scannerModule) getWASMSIMDScanner(workerData.scannerModule);
  if (workerData?.packerModule) getCompiledPackerModule(workerData.packerModule);
  parentPort.on("message", (msg: ThreadWorkerRequest) => {
    try {
      if (msg.kind === "parse-slice") {
        const fd = msg.filePath === undefined ? null : fs.openSync(msg.filePath, "r");
        let result;
        let groups: PackedGroups | undefined;
        try {
          let slice: Uint8Array | PackedInputReader;
          if (fd !== null) {
            slice = createFileSlice(fd, msg.start, msg.end, fs.readSync);
          } else if (msg.sab !== undefined) {
            slice = HAS_NODE_BUFFER
              ? Buffer.from(msg.sab, msg.start, msg.end - msg.start)
              : new Uint8Array(msg.sab, msg.start, msg.end - msg.start);
          } else if (msg.buffer !== undefined) {
            slice = new Uint8Array(msg.buffer);
            groups = { slabs: [], data: [] };
          } else if (msg.blocks) {
            slice = readOwnedBlocks(msg.blocks, msg.end - msg.start);
            groups = { slabs: [], data: [] };
          } else {
            throw new Error("Missing slice input");
          }
          result = parseBytesPackedColumnar(
            slice,
            msg.delimCode,
            msg.colCount,
            msg.cast,
            msg.sourceIndices,
            msg.estimatedRows,
            groups
          );
        } finally {
          if (fd !== null) fs.closeSync(fd);
        }

        // Only a multi-column numeric merge benefits from shared storage. String and
        // boolean builders already own transferable, zero-initialized backing buffers.
        const numeric = msg.allowF64Sab && !groups?.slabs.length
          ? result.columns.filter(col => col.kind === "f64")
          : [];
        const sharedBytes = numeric.length > 1
          ? numeric.reduce((n, col) => n + col.f64!.byteLength, 0)
          : 0;
        let shared: SharedArrayBuffer | null = null;
        if (sharedBytes > 0 && sharedBytes <= MAX_CACHED_F64_SAB_BYTES) {
          if (!reusableF64Sab || reusableF64Sab.byteLength < sharedBytes) {
            reusableF64Sab = new SharedArrayBuffer(sharedBytes);
          }
          shared = reusableF64Sab;
        }

        const transfer: ArrayBuffer[] = [];
        transferColumns(result, shared, transfer);
        const response: ParseSliceResponse = {
          id: msg.id,
          kind: "parse-ok",
          rowCount: result.rowCount,
          columns: result.columns,
        };
        if (groups?.slabs.length) {
          response.groupData = groups.data;
          response.groupSlabs = groups.slabs;
          for (const buffer of groups.data) transfer.push(buffer);
          for (const slab of groups.slabs) {
            transfer.push(slab);
            response.rowCount += new Int32Array(slab, 0, 1)[0]!;
          }
        }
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
