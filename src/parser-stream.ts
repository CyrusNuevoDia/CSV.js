import { compileParseCasts } from "./cast";
import {
  detectCellDelimiter,
  detectCellDelimiterBytes,
  detectLineDelimiter,
  detectLineDelimiterBytes,
} from "./detect";
import { createWASMStreamParser, parseBytes, type WASMStreamParser } from "./parser-bytes";
import { createStringStreamState, parseStringChunk } from "./parser-string";
import { skipRowsBytes, skipRowsString } from "./skip";
import type {
  CSVDeserializeMap,
  CSVOptions,
  CSVStreamInput,
  ResolvedParseOptions,
} from "./types";
import { getWASMSIMDScanner } from "./wasm-simd";

const DETECT_SAMPLE_LIMIT = 4096;
const SLICE_CHUNK_SIZE = 262144;

function* iterateStringSlices(text: string): IterableIterator<string> {
  for (let i = 0; i < text.length; i += SLICE_CHUNK_SIZE) {
    yield text.slice(i, i + SLICE_CHUNK_SIZE);
  }
}

function* iterateByteSlices(bytes: Uint8Array): IterableIterator<Uint8Array> {
  for (let i = 0; i < bytes.length; i += SLICE_CHUNK_SIZE) {
    yield bytes.subarray(i, i + SLICE_CHUNK_SIZE);
  }
}

async function* iterateReadableStream(
  stream: ReadableStream<Uint8Array | string>
): AsyncIterableIterator<Uint8Array | string> {
  const reader = stream.getReader();
  let streamDone = false;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        streamDone = true;
        break;
      }
      if (value !== undefined) yield value;
    }
  } finally {
    if (!streamDone) {
      try {
        await reader.cancel();
      } catch {
        // ignore cancel failures on closed/errored streams
      }
    }
    reader.releaseLock();
  }
}

function concatChunks(chunks: Uint8Array[], totalLen: number): Uint8Array {
  if (chunks.length === 1) return chunks[0]!;
  const out = new Uint8Array(totalLen);
  let offset = 0;
  for (let i = 0; i < chunks.length; i++) {
    const c = chunks[i]!;
    out.set(c, offset);
    offset += c.length;
  }
  return out;
}

function stripLeadingBOMBytes(bytes: Uint8Array): Uint8Array {
  if (
    bytes.length >= 3 &&
    bytes[0] === 0xef &&
    bytes[1] === 0xbb &&
    bytes[2] === 0xbf
  ) {
    return bytes.subarray(3);
  }
  return bytes;
}

function hasNonBlankByte(bytes: Uint8Array): boolean {
  for (let i = 0, len = bytes.length; i < len; i++) {
    if (bytes[i]! > 32) return true;
  }
  return false;
}

function hasNonBlankChar(text: string): boolean {
  for (let i = 0, len = text.length; i < len; i++) {
    if (text.charCodeAt(i) > 32) return true;
  }
  return false;
}

function resolveOptionsFromBytes(
  sample: Uint8Array,
  options: CSVOptions
): ResolvedParseOptions {
  const header = options.header != null ? options.header : false;
  const cast = options.cast != null ? options.cast : true;
  const rawLine = options.lineDelimiter ?? options.line;
  const rawCell = options.cellDelimiter ?? options.delimiter;
  const lineDelimiter = rawLine || detectLineDelimiterBytes(sample);
  const cellDelimiter = rawCell || detectCellDelimiterBytes(sample, lineDelimiter);
  return { header, cast, lineDelimiter, cellDelimiter, columns: options.columns };
}

function resolveOptionsFromString(
  sample: string,
  options: CSVOptions
): ResolvedParseOptions {
  const header = options.header != null ? options.header : false;
  const cast = options.cast != null ? options.cast : true;
  const rawLine = options.lineDelimiter ?? options.line;
  const rawCell = options.cellDelimiter ?? options.delimiter;
  const lineDelimiter = rawLine || detectLineDelimiter(sample);
  const cellDelimiter = rawCell || detectCellDelimiter(sample, lineDelimiter);
  return { header, cast, lineDelimiter, cellDelimiter, columns: options.columns };
}

class StringStreamSplitter {
  private carry = "";
  private scanIdx = 0;
  private inQuote = false;
  private atCellStart = true;
  private seenContent = false;
  private readonly state;
  private readonly delim: string;
  private readonly delimLen: number;
  private readonly delim0: number;
  private readonly nl: string;
  private readonly nlLen: number;
  private readonly nl0: number;
  private readonly standardNewline: boolean;

  constructor(
    private readonly opts: ResolvedParseOptions,
    private readonly deserialize: CSVDeserializeMap,
    callback: (row: unknown, index: number) => void
  ) {
    this.state = createStringStreamState(opts, callback);
    this.delim = opts.cellDelimiter;
    this.delimLen = this.delim.length;
    this.delim0 = this.delim.charCodeAt(0);
    this.nl = opts.lineDelimiter;
    this.nlLen = this.nl.length;
    this.nl0 = this.nl.charCodeAt(0);
    this.standardNewline =
      this.nl === "\r\n" || this.nl === "\n" || this.nl === "\r";
  }

  push(chunk: string): void {
    if (chunk.length === 0) return;

    const text = this.carry.length === 0 ? chunk : this.carry + chunk;
    if (!this.seenContent) {
      if (!hasNonBlankChar(text)) {
        this.carry = text;
        return;
      }
      this.seenContent = true;
    }

    const len = text.length;
    const { standardNewline, delimLen, delim0, nlLen, nl0, delim, nl } = this;

    // Fast path when no quotes appear in the newly appended region
    if (!this.inQuote && standardNewline && delimLen === 1) {
      if (text.indexOf('"', this.scanIdx) === -1) {
        const endLimit = text.charCodeAt(len - 1) === 13 ? len - 1 : len;
        if (endLimit > 0) {
          const lastLF = text.lastIndexOf("\n", endLimit - 1);
          const lastCR = text.lastIndexOf("\r", endLimit - 1);
          const maxNL = lastLF > lastCR ? lastLF : lastCR;
          if (maxNL >= this.scanIdx) {
            const splitPos = maxNL + 1;
            parseStringChunk(
              text.slice(0, splitPos),
              this.opts,
              this.deserialize,
              this.state
            );
            this.carry = text.slice(splitPos);
            this.scanIdx = 0;
            this.inQuote = false;
            this.atCellStart = true;
            return;
          }
        }
        const lastChar = text.charCodeAt(len - 1);
        this.atCellStart = lastChar === delim0 || lastChar === 13 || lastChar === 10;
        this.scanIdx = endLimit;
        this.carry = text;
        return;
      }
    }

    let i = this.scanIdx;
    let inQuote = this.inQuote;
    let atCellStart = this.atCellStart;
    let lastSafeSplit = 0;

    if (standardNewline && delimLen === 1) {
      while (i < len) {
        if (inQuote) {
          const nextQ = text.indexOf('"', i);
          if (nextQ === -1) {
            i = len;
            break;
          }
          if (nextQ + 1 === len) {
            // Wait for next character to distinguish escaped "" from closing "
            i = nextQ;
            break;
          }
          if (text.charCodeAt(nextQ + 1) === 34) {
            i = nextQ + 2;
            continue;
          }
          inQuote = false;
          atCellStart = false;
          i = nextQ + 1;
          continue;
        }

        const nextQ = text.indexOf('"', i);
        const segEnd = nextQ === -1 ? len : nextQ;
        const searchEnd =
          segEnd === len && len > 0 && text.charCodeAt(len - 1) === 13
            ? len - 1
            : segEnd;

        if (searchEnd > i) {
          const lastLF = text.lastIndexOf("\n", searchEnd - 1);
          const lastCR = text.lastIndexOf("\r", searchEnd - 1);
          const maxNL = lastLF > lastCR ? lastLF : lastCR;
          if (maxNL >= i) {
            lastSafeSplit = maxNL + 1;
          }
        }

        if (nextQ === -1) {
          if (searchEnd > i) {
            const prevCh = text.charCodeAt(searchEnd - 1);
            atCellStart = prevCh === delim0 || prevCh === 10 || prevCh === 13;
          }
          i = searchEnd;
          break;
        }

        let quoteAtStart: boolean;
        if (nextQ === i) {
          quoteAtStart = atCellStart;
        } else {
          const prevCh = text.charCodeAt(nextQ - 1);
          quoteAtStart = prevCh === delim0 || prevCh === 10 || prevCh === 13;
        }
        if (quoteAtStart) {
          inQuote = true;
        }
        atCellStart = false;
        i = nextQ + 1;
      }
    } else {
      while (i < len) {
        if (inQuote) {
          const nextQ = text.indexOf('"', i);
          if (nextQ === -1) {
            i = len;
            break;
          }
          if (nextQ + 1 === len) {
            // Wait for next character to distinguish escaped "" from closing "
            i = nextQ;
            break;
          }
          if (text.charCodeAt(nextQ + 1) === 34) {
            i = nextQ + 2;
            continue;
          }
          inQuote = false;
          atCellStart = false;
          i = nextQ + 1;
          continue;
        }

        const ch = text.charCodeAt(i);
        if (ch === 34) {
          if (atCellStart) {
            inQuote = true;
            atCellStart = false;
          }
          i++;
          continue;
        }

        if (standardNewline) {
          if (ch === 10) {
            i++;
            lastSafeSplit = i;
            atCellStart = true;
            continue;
          }
          if (ch === 13) {
            if (i + 1 === len) {
              break;
            }
            i += text.charCodeAt(i + 1) === 10 ? 2 : 1;
            lastSafeSplit = i;
            atCellStart = true;
            continue;
          }
        } else if (ch === nl0) {
          if (len - i < nlLen) break;
          if (text.startsWith(nl, i)) {
            i += nlLen;
            lastSafeSplit = i;
            atCellStart = true;
            continue;
          }
        }

        if (delimLen === 1) {
          if (ch === delim0) {
            atCellStart = true;
            i++;
            continue;
          }
        } else if (ch === delim0) {
          if (len - i < delimLen) break;
          if (text.startsWith(delim, i)) {
            atCellStart = true;
            i += delimLen;
            continue;
          }
        }

        atCellStart = false;
        i++;
      }
    }

    if (lastSafeSplit > 0) {
      parseStringChunk(
        text.slice(0, lastSafeSplit),
        this.opts,
        this.deserialize,
        this.state
      );
      this.carry = text.slice(lastSafeSplit);
      this.scanIdx = Math.max(0, i - lastSafeSplit);
    } else {
      this.carry = text;
      this.scanIdx = i;
    }
    this.inQuote = inQuote;
    this.atCellStart = atCellStart;
  }

  finish(): void {
    if (this.seenContent && this.carry.length > 0) {
      parseStringChunk(this.carry, this.opts, this.deserialize, this.state);
    }
    this.carry = "";
  }
}

/**
 * Unified push state machine shared identically by sync and async stream runners.
 */
class ChunkStreamMachine {
  private mode: "unset" | "bytes-init" | "bytes-wasm" | "bytes-decode" | "string-init" | "string" = "unset";
  private readonly needDetect: boolean;
  private byteInitChunks: Uint8Array[] = [];
  private byteInitLen = 0;
  private bomStripped = false;
  private seenNonBlank = false;
  private wasmParser: WASMStreamParser | null = null;
  private textDecoder: TextDecoder | null = null;
  private stringSample = "";
  private stringSplitter: StringStreamSplitter | null = null;
  private finished = false;
  private skipRemaining: number;
  private skipInQuote = false;
  private skipPendingCR = false;
  private readonly skipLineDelim: string | undefined;
  private readonly limit: number | undefined;
  private emittedCount = 0;
  private readonly emitRow: (row: unknown, index: number) => void;
  public limitReached = false;

  constructor(
    private readonly options: CSVOptions,
    private readonly deserialize: CSVDeserializeMap,
    onRow: (row: unknown, index: number) => void
  ) {
    this.needDetect =
      !(options.lineDelimiter ?? options.line) ||
      !(options.cellDelimiter ?? options.delimiter);
    this.skipRemaining =
      options.skip !== undefined && options.skip > 0 ? Math.floor(options.skip) : 0;
    this.skipLineDelim = options.lineDelimiter ?? options.line;
    this.limit =
      options.limit !== undefined ? Math.max(0, Math.floor(options.limit)) : undefined;
    if (this.limit === 0) {
      this.limitReached = true;
    }
    if (this.limit !== undefined) {
      const lim = this.limit;
      this.emitRow = (row: unknown, index: number) => {
        if (this.emittedCount >= lim) {
          this.limitReached = true;
          return;
        }
        this.emittedCount++;
        onRow(row, index);
        if (this.emittedCount >= lim) {
          this.limitReached = true;
        }
      };
    } else {
      this.emitRow = onRow;
    }
  }

  push(chunk: unknown): void {
    if (this.limitReached) return;
    if (chunk instanceof Uint8Array) {
      if (chunk.length === 0) return;
      if (this.mode === "unset") {
        this.mode = "bytes-init";
      } else if (this.mode === "string-init" || this.mode === "string") {
        throw new Error("Incompatible format!");
      }
      this.pushBytes(chunk);
      return;
    }

    if (typeof chunk === "string") {
      if (chunk.length === 0) return;
      if (this.mode === "unset") {
        this.mode = "string-init";
      } else if (
        this.mode === "bytes-init" ||
        this.mode === "bytes-wasm" ||
        this.mode === "bytes-decode"
      ) {
        throw new Error("Incompatible format!");
      }
      this.pushString(chunk);
      return;
    }

    throw new Error("Incompatible format!");
  }

  private pushBytes(chunk: Uint8Array): void {
    if (this.mode === "bytes-wasm") {
      this.wasmParser!.push(chunk);
      return;
    }
    if (this.mode === "bytes-decode") {
      const piece = this.textDecoder!.decode(chunk, { stream: true });
      if (piece.length > 0) this.stringSplitter!.push(piece);
      return;
    }

    // bytes-init
    if (this.skipRemaining > 0 || this.skipPendingCR) {
      let skipBuf = chunk;
      if (!this.bomStripped) {
        // Buffer up to 3 bytes if BOM could be split across tiny chunks
        if (this.byteInitLen + chunk.length < 3) {
          this.byteInitChunks.push(chunk);
          this.byteInitLen += chunk.length;
          return;
        }
        if (this.byteInitLen > 0) {
          this.byteInitChunks.push(chunk);
          skipBuf = concatChunks(this.byteInitChunks, this.byteInitLen + chunk.length);
          this.byteInitChunks = [];
          this.byteInitLen = 0;
        }
        skipBuf = stripLeadingBOMBytes(skipBuf);
        this.bomStripped = true;
      }
      const res = skipRowsBytes(
        skipBuf,
        this.skipRemaining,
        this.skipInQuote,
        this.skipPendingCR,
        this.skipLineDelim
      );
      this.skipRemaining = res.remaining;
      this.skipInQuote = res.inQuote;
      this.skipPendingCR = res.pendingCR;
      if (res.offset >= skipBuf.length) return;
      chunk = skipBuf.subarray(res.offset);
    }

    this.byteInitChunks.push(chunk);
    this.byteInitLen += chunk.length;
    const minBootstrap = this.needDetect ? DETECT_SAMPLE_LIMIT : 3;
    if (this.byteInitLen < minBootstrap) return;

    let buf = concatChunks(this.byteInitChunks, this.byteInitLen);
    if (!this.bomStripped) {
      buf = stripLeadingBOMBytes(buf);
      this.bomStripped = true;
    }
    if (!hasNonBlankByte(buf)) {
      this.byteInitChunks = buf.length > 0 ? [buf] : [];
      this.byteInitLen = buf.length;
      return;
    }

    this.seenNonBlank = true;
    this.byteInitChunks = [];
    this.byteInitLen = 0;
    this.startBytesPipeline(buf, false);
  }

  private startBytesPipeline(bootstrap: Uint8Array, isEOF: boolean): void {
    const resolvedOpts = resolveOptionsFromBytes(bootstrap, this.options);
    if (isEOF) {
      parseBytes(bootstrap, resolvedOpts, this.deserialize, this.emitRow);
      this.finished = true;
      return;
    }

    const standardNewline =
      resolvedOpts.lineDelimiter === "\r\n" ||
      resolvedOpts.lineDelimiter === "\n" ||
      resolvedOpts.lineDelimiter === "\r";
    const delim = resolvedOpts.cellDelimiter;
    const scanner =
      standardNewline && delim.length === 1 && delim.charCodeAt(0) < 128
        ? getWASMSIMDScanner()
        : null;

    if (scanner !== null) {
      const hasHeader =
        resolvedOpts.header === true || Array.isArray(resolvedOpts.header);
      const initialHeaders = Array.isArray(resolvedOpts.header)
        ? resolvedOpts.header
        : null;
      const compiledCasts = compileParseCasts(resolvedOpts.cast, this.deserialize);
      const castBool = resolvedOpts.cast !== false && compiledCasts === null;
      this.wasmParser = createWASMStreamParser(
        scanner,
        delim.charCodeAt(0),
        hasHeader,
        initialHeaders,
        castBool,
        compiledCasts,
        this.emitRow,
        hasHeader && resolvedOpts.columns !== undefined ? resolvedOpts.columns : null
      );
      this.mode = "bytes-wasm";
      if (bootstrap.length > 0) {
        this.wasmParser.push(bootstrap);
      }
      return;
    }

    this.textDecoder = new TextDecoder("utf-8", { ignoreBOM: true });
    this.stringSplitter = new StringStreamSplitter(
      resolvedOpts,
      this.deserialize,
      this.emitRow
    );
    this.mode = "bytes-decode";
    const piece = this.textDecoder.decode(bootstrap, { stream: true });
    if (piece.length > 0) this.stringSplitter.push(piece);
  }

  private pushString(chunk: string): void {
    if (this.mode === "string") {
      this.stringSplitter!.push(chunk);
      return;
    }

    // string-init
    if (!this.bomStripped) {
      this.bomStripped = true;
      if (chunk.charCodeAt(0) === 0xfeff) {
        chunk = chunk.slice(1);
        if (chunk.length === 0) return;
      }
    }
    if (this.skipRemaining > 0 || this.skipPendingCR) {
      const res = skipRowsString(
        chunk,
        this.skipRemaining,
        this.skipInQuote,
        this.skipPendingCR,
        this.skipLineDelim
      );
      this.skipRemaining = res.remaining;
      this.skipInQuote = res.inQuote;
      this.skipPendingCR = res.pendingCR;
      if (res.offset >= chunk.length) return;
      chunk = chunk.slice(res.offset);
    }
    this.stringSample += chunk;
    if (!this.seenNonBlank && hasNonBlankChar(chunk)) {
      this.seenNonBlank = true;
    }

    const minChars = this.needDetect ? DETECT_SAMPLE_LIMIT : 1;
    if (!this.seenNonBlank || this.stringSample.length < minChars) {
      return;
    }

    this.startStringPipeline(this.stringSample);
    this.stringSample = "";
  }

  private startStringPipeline(bootstrap: string): void {
    const resolvedOpts = resolveOptionsFromString(bootstrap, this.options);
    this.stringSplitter = new StringStreamSplitter(
      resolvedOpts,
      this.deserialize,
      this.emitRow
    );
    this.mode = "string";
    if (bootstrap.length > 0) {
      this.stringSplitter.push(bootstrap);
    }
  }

  finish(): void {
    if (this.finished || this.limitReached) return;
    this.finished = true;

    if (this.mode === "unset" || this.skipRemaining > 0) return;

    if (this.mode === "bytes-init") {
      if (this.byteInitLen === 0) return;
      let buf = concatChunks(this.byteInitChunks, this.byteInitLen);
      this.byteInitChunks = [];
      this.byteInitLen = 0;
      if (!this.bomStripped) {
        buf = stripLeadingBOMBytes(buf);
        this.bomStripped = true;
      }
      if (!hasNonBlankByte(buf)) return;
      this.startBytesPipeline(buf, true);
      return;
    }

    if (this.mode === "bytes-wasm") {
      this.wasmParser!.finish();
      this.wasmParser = null;
      return;
    }

    if (this.mode === "bytes-decode") {
      const tail = this.textDecoder!.decode();
      if (tail.length > 0) this.stringSplitter!.push(tail);
      this.stringSplitter!.finish();
      this.stringSplitter = null;
      this.textDecoder = null;
      return;
    }

    if (this.mode === "string-init") {
      if (!this.seenNonBlank || this.stringSample.length === 0) return;
      const sample = this.stringSample;
      this.stringSample = "";
      this.startStringPipeline(sample);
      this.stringSplitter!.finish();
      this.stringSplitter = null;
      return;
    }

    if (this.mode === "string") {
      this.stringSplitter!.finish();
      this.stringSplitter = null;
    }
  }
}

type ClassifiedSource =
  | { isAsync: false; iter: Iterator<Uint8Array | string> }
  | { isAsync: true; iter: AsyncIterator<Uint8Array | string> };

function classifySource(source: CSVStreamInput): ClassifiedSource {
  if (typeof source === "string") {
    return { isAsync: false, iter: iterateStringSlices(source) };
  }
  if (source instanceof Uint8Array) {
    return { isAsync: false, iter: iterateByteSlices(source) };
  }
  if (
    source != null &&
    typeof (source as ReadableStream<Uint8Array | string>).getReader === "function"
  ) {
    return {
      isAsync: true,
      iter: iterateReadableStream(source as ReadableStream<Uint8Array | string>),
    };
  }
  if (
    source != null &&
    typeof (source as Iterable<Uint8Array | string>)[Symbol.iterator] === "function"
  ) {
    return {
      isAsync: false,
      iter: (source as Iterable<Uint8Array | string>)[Symbol.iterator](),
    };
  }
  if (
    source != null &&
    typeof (source as AsyncIterable<Uint8Array | string>)[Symbol.asyncIterator] ===
      "function"
  ) {
    return {
      isAsync: true,
      iter: (source as AsyncIterable<Uint8Array | string>)[Symbol.asyncIterator](),
    };
  }
  throw new Error("Incompatible format!");
}

function runSyncCallback(
  iter: Iterator<Uint8Array | string>,
  options: CSVOptions,
  deserialize: CSVDeserializeMap,
  callback: (row: unknown, index: number) => void
): void {
  const machine = new ChunkStreamMachine(options, deserialize, callback);
  let completed = false;
  try {
    if (!machine.limitReached) {
      while (true) {
        const next = iter.next();
        if (next.done) break;
        machine.push(next.value);
        if (machine.limitReached) break;
      }
      if (!machine.limitReached) {
        machine.finish();
        completed = true;
      }
    }
  } finally {
    if (!completed && typeof iter.return === "function") {
      iter.return();
    }
  }
}

function* generateSyncRows(
  iter: Iterator<Uint8Array | string>,
  options: CSVOptions,
  deserialize: CSVDeserializeMap
): IterableIterator<unknown> {
  const batch: unknown[] = [];
  const machine = new ChunkStreamMachine(options, deserialize, (row) => {
    batch.push(row);
  });
  let completed = false;
  try {
    if (!machine.limitReached) {
      while (true) {
        const next = iter.next();
        if (next.done) break;
        machine.push(next.value);
        for (let i = 0; i < batch.length; i++) {
          yield batch[i];
        }
        batch.length = 0;
        if (machine.limitReached) break;
      }
      if (!machine.limitReached) {
        machine.finish();
        completed = true;
        for (let i = 0; i < batch.length; i++) {
          yield batch[i];
        }
        batch.length = 0;
      }
    }
  } finally {
    if (!completed && typeof iter.return === "function") {
      iter.return();
    }
  }
}

async function runAsyncCallback(
  iter: AsyncIterator<Uint8Array | string>,
  options: CSVOptions,
  deserialize: CSVDeserializeMap,
  callback: (row: unknown, index: number) => void
): Promise<void> {
  const machine = new ChunkStreamMachine(options, deserialize, callback);
  let completed = false;
  try {
    if (!machine.limitReached) {
      while (true) {
        const next = await iter.next();
        if (next.done) break;
        machine.push(next.value);
        if (machine.limitReached) break;
      }
      if (!machine.limitReached) {
        machine.finish();
        completed = true;
      }
    }
  } finally {
    if (!completed && typeof iter.return === "function") {
      await iter.return();
    }
  }
}

async function* generateAsyncRows(
  iter: AsyncIterator<Uint8Array | string>,
  options: CSVOptions,
  deserialize: CSVDeserializeMap
): AsyncIterableIterator<unknown> {
  const batch: unknown[] = [];
  const machine = new ChunkStreamMachine(options, deserialize, (row) => {
    batch.push(row);
  });
  let completed = false;
  try {
    if (!machine.limitReached) {
      while (true) {
        const next = await iter.next();
        if (next.done) break;
        machine.push(next.value);
        for (let i = 0; i < batch.length; i++) {
          yield batch[i];
        }
        batch.length = 0;
        if (machine.limitReached) break;
      }
      if (!machine.limitReached) {
        machine.finish();
        completed = true;
        for (let i = 0; i < batch.length; i++) {
          yield batch[i];
        }
        batch.length = 0;
      }
    }
  } finally {
    if (!completed && typeof iter.return === "function") {
      await iter.return();
    }
  }
}

export function streamCSV(
  source: CSVStreamInput,
  options: CSVOptions,
  deserialize: CSVDeserializeMap,
  callback?: (row: unknown, index: number) => void
): IterableIterator<unknown> | AsyncIterableIterator<unknown> | void | Promise<void> {
  const classified = classifySource(source);
  if (classified.isAsync) {
    return callback
      ? runAsyncCallback(classified.iter, options, deserialize, callback)
      : generateAsyncRows(classified.iter, options, deserialize);
  }
  return callback
    ? runSyncCallback(classified.iter, options, deserialize, callback)
    : generateSyncRows(classified.iter, options, deserialize);
}
