import { extractObjectKeys, escapeQuotes, encodeHeaderRow, escapeTemplateText } from "./encode-fields";
import { createWASMEncodeBytes } from "./wasm-encode-bytes";
import { STATIC_ENCODE_MODULE, STATIC_WASM_ENCODE } from "./wasm-encode-module";
import type { CSVEncodeInput, CSVOptions, CSVSerializeMap, ResolvedEncodeOptions } from "./types";

export type CSVColumnarEncodeInput = Record<string, Float64Array | readonly unknown[]>;

/**
 * Returns true for non-empty columnar objects (`{ col: Float64Array | unknown[] }`),
 * while rejecting `{}` and arbitrary plain objects so `new CSV({})` still throws.
 */
export function isColumnarInput(data: unknown): data is CSVColumnarEncodeInput {
  if (data === null || typeof data !== "object") return false;
  if (Array.isArray(data) || ArrayBuffer.isView(data)) return false;
  if (
    typeof (data as Iterable<unknown>)[Symbol.iterator] === "function" ||
    typeof (data as AsyncIterable<unknown>)[Symbol.asyncIterator] === "function"
  ) {
    return false;
  }
  const keys = Object.keys(data);
  return keys.length > 0 && keys.every(key => {
    const column = (data as Record<string, unknown>)[key];
    return Array.isArray(column) || column instanceof Float64Array;
  });
}

const SAFE_IDENT = /^[A-Za-z_$][A-Za-z0-9_$]*$/;
const JIT_MAX_KEYS = 64;
const JIT_CACHE_MAX = 64;
const TREE_BATCH_SIZE = 256;
const V8_FLAT_BATCH_SIZE = 512;
const V8_FLATTEN_ROW_THRESHOLD = 1024;
const MIN_SCHEMA_SAMPLE_COUNT = 5;
const SCHEMA_SAMPLE_COUNT = 16;
const MIN_PROFILE_ROWS = 17;

// JSC (Bun) uses cheap lazy rope strings where batched `+=` is fastest, whereas V8
// (Node/Chrome) accumulates large ConsString trees under `+=` that inflate RSS and GC;
// flattening fixed-size batches via `Array.prototype.join` is both faster and leaner on V8.
const USE_ROPE_CONCAT =
  typeof (globalThis as Record<string, unknown>).Bun !== "undefined";

// For a narrow range of decimal measurements, the cent value usually identifies
// a reusable spelling. Compare the original number so collisions never round it.
const DECIMAL_SLOTS = 8192;
let decimalValues: Float64Array | undefined;
let decimalTexts: (string | undefined)[] | undefined;

function ensureDecimalCache(): void {
  if (decimalValues === undefined) {
    decimalValues = new Float64Array(DECIMAL_SLOTS);
    decimalTexts = new Array<string | undefined>(DECIMAL_SLOTS);
  }
}

function formatDecimal(value: number): string | number {
  if (value === (value | 0)) return value;
  const slot = (value * 100 + 0.5) & (DECIMAL_SLOTS - 1);
  if (decimalValues![slot] !== value) {
    decimalValues![slot] = value;
    // A first occurrence can use native interpolation without retaining a string.
    decimalTexts![slot] = undefined;
    return value;
  }
  return decimalTexts![slot] ??= String(value);
}

function escapeCSVString(str: string): string {
  return '"' + escapeQuotes(str) + '"';
}

export const DEFAULT_SERIALIZE: CSVSerializeMap = {
  object(object: Record<string, unknown>): unknown[] {
    const keys = Object.keys(object);
    const serialized = new Array<unknown>(keys.length);
    for (let i = 0; i < keys.length; i++) {
      serialized[i] = serializeAuto(this, object[keys[i]!]);
    }
    return serialized;
  },
  array(array: readonly unknown[]): unknown[] {
    const serialized = new Array<unknown>(array.length);
    for (let i = 0; i < array.length; i++) {
      serialized[i] = serializeAuto(this, array[i]);
    }
    return serialized;
  },
  string(value: unknown): string {
    return escapeCSVString(String(value));
  },
  null(): string {
    return "";
  },
  primitive(value: unknown): unknown {
    return value == null ? "" : value;
  },
};

function serializeAuto(map: CSVSerializeMap, val: unknown): unknown {
  if (val == null) return "";
  if (typeof val === "string") return escapeCSVString(val);
  if (typeof val === "number" || typeof val === "boolean") return val;
  if (Array.isArray(val)) return map.array(val);
  if (typeof val === "object") return map.object(val as Record<string, unknown>);
  return String(val);
}

function encodeCellDefault(val: unknown): string {
  if (val == null) return "";
  if (typeof val === "string") return escapeCSVString(val);
  if (typeof val === "number" || typeof val === "boolean") return String(val);
  return escapeCSVString(String(val));
}

function resolveHeaderLine(
  header: ResolvedEncodeOptions["header"],
  keys: readonly string[] | null,
  delim: string
): string | null {
  if (!header) return null;
  const explicit = Array.isArray(header);
  const fields = explicit ? header : keys;
  return fields && (fields.length > 0 || explicit) ? encodeHeaderRow(fields, delim) : null;
}

type CompiledEncodeFn = (value: unknown) => unknown;

function compileEncodeCasts(
  cast: readonly unknown[],
  serialize: CSVSerializeMap
): CompiledEncodeFn[] {
  const compiled = new Array<CompiledEncodeFn>(cast.length);
  for (let i = 0; i < cast.length; i++) {
    const entry = cast[i];
    if (typeof entry === "function") {
      compiled[i] = (entry as (this: CSVSerializeMap, v: unknown) => unknown).bind(serialize);
    } else if (typeof entry === "string") {
      const key = entry.toLowerCase();
      const fn = serialize[key];
      if (typeof fn !== "function") {
        throw new Error(`Unknown encode cast type: ${entry}`);
      }
      compiled[i] = fn.bind(serialize);
    } else {
      compiled[i] = (val: unknown) => encodeCellDefault(val);
    }
  }
  return compiled;
}

type CompiledObjectTreeFn = (
  data: readonly Record<string, unknown>[],
  start: number,
  end: number,
  hdr: string,
  hasHdr: boolean,
  fmt: typeof formatDecimal,
  esc: (s: string) => string
) => string;

type CompiledObjectStreamFn = (
  data: readonly Record<string, unknown>[],
  cb: (line: string, index: number) => void,
  startIdx: number,
  fmt: typeof formatDecimal,
  esc: (s: string) => string
) => void;

type CompiledArrayTreeFn = (
  data: readonly (readonly unknown[])[],
  start: number,
  end: number,
  hdr: string,
  hasHdr: boolean,
  fmt: typeof formatDecimal,
  esc: (s: string) => string,
  fallbackRow: (row: readonly unknown[], delim: string) => string,
  delim: string
) => string;

type CompiledColumnarTreeFn = (
  cols: readonly (Float64Array | readonly unknown[])[],
  start: number,
  end: number,
  hdr: string,
  hasHdr: boolean,
  fmt: typeof formatDecimal,
  esc: (s: string) => string
) => string;

let jitDisabled = false;
const objectTreeCache = new Map<string, CompiledObjectTreeFn>();
const objectStreamCache = new Map<string, CompiledObjectStreamFn>();
const arrayTreeCache = new Map<string, CompiledArrayTreeFn>();
const columnarTreeCache = new Map<string, CompiledColumnarTreeFn>();

function propAccessExpr(key: string): string {
  if (SAFE_IDENT.test(key) && key !== "__proto__") {
    return `o.${key}`;
  }
  const kLit = JSON.stringify(key)
    .replace(/\u2028/g, "\\u2028")
    .replace(/\u2029/g, "\\u2029");
  return `o[${kLit}]`;
}

// Refine the existing type sample without reading user-provided rows a second time.
// Typed numeric columns can omit the per-cell type guard in the generated code.
function profileTag(tag: string, samples: unknown[], typed = false): string {
  if (tag === "s") {
    for (const text of samples as string[]) {
      if (text.indexOf('"') !== -1) return "q";
    }
    return "s";
  }
  if (tag !== "n") return typed ? "f" : tag;
  let minCents = Infinity;
  let maxCents = -Infinity;
  let hasFraction = false;
  for (const value of samples as number[]) {
    const cents = Math.round(value * 100);
    if (cents / 100 !== value) return typed ? "f" : "p";
    minCents = Math.min(minCents, cents);
    maxCents = Math.max(maxCents, cents);
    hasFraction ||= !Number.isInteger(value);
  }
  // Uppercase tags can trust the numeric type of a full Float64Array.
  if (hasFraction && maxCents - minCents < DECIMAL_SLOTS) return typed ? "D" : "d";
  if (minCents === 0 && maxCents === 100) return typed ? "I" : "i";
  return typed ? "f" : "n";
}

/** Infer a schema from bounded samples without invoking object property getters. */
function inferSchemaTags(
  data: readonly unknown[],
  rowCount: number,
  width: number,
  layout: "object" | "array" | "columnar",
  keys?: readonly string[]
): string {
  // A possible header in the first array row must not mask numeric columns.
  const firstRow = layout === "array" && rowCount >= MIN_PROFILE_ROWS ? 1 : 0;
  const span = rowCount - firstRow;
  const sampleCount = Math.min(span, rowCount >= 2000 ? SCHEMA_SAMPLE_COUNT : MIN_SCHEMA_SAMPLE_COUNT);
  const step = sampleCount > 1 ? Math.floor((span - 1) / (sampleCount - 1)) : 1;
  const samples = !jitDisabled && rowCount >= MIN_PROFILE_ROWS ? new Array<unknown>(sampleCount) : null;
  let tags = "";
  for (let c = 0; c < width; c++) {
    const key = keys?.[c];
    let vector: readonly unknown[] | Float64Array | undefined;
    let typed = false;
    if (layout === "columnar") {
      vector = data[c] as readonly unknown[] | Float64Array;
      typed = vector instanceof Float64Array && vector.length >= rowCount;
      if (typed && (samples === null || !ArrayBuffer.isView(vector))) {
        // A proxy around a typed array can intercept element reads during sampling.
        tags += "f";
        continue;
      }
      if (!typed && vector.length < rowCount) {
        tags += "x";
        continue;
      }
    }
    let tag = "";
    for (let s = 0; s < sampleCount; s++) {
      const row = s === sampleCount - 1 ? rowCount - 1 : firstRow + s * step;
      let value: unknown;
      if (layout === "object") {
        let desc: PropertyDescriptor | undefined;
        try {
          desc = Object.getOwnPropertyDescriptor(data[row], key!);
        } catch {
          tag = "x";
          break;
        }
        if (!desc || !("value" in desc)) {
          tag = "x";
          break;
        }
        value = desc.value;
      } else if (vector !== undefined) {
        value = vector[row];
      } else {
        const cells = data[row] as readonly unknown[];
        if (cells.length !== width) {
          tag = "x";
          break;
        }
        value = cells[c];
      }
      if (samples !== null) samples[s] = value;
      const type = typeof value;
      const current = type === "string" ? "s" : type === "number" ? "n" : type === "boolean" ? "b" : "x";
      if (tag && tag !== current) {
        tag = "x";
        break;
      }
      tag = current;
    }
    tags += samples === null ? tag : profileTag(tag, samples, typed);
  }
  return tags;
}

function buildSpecializedRowParts(
  count: number,
  tags: string,
  delim: string,
  getVarExpr: (i: number) => string
): {
  varsDecl: string;
  guardExpr: string | null;
  fastRow: string;
  slowRow: string;
} {
  const dLit = escapeTemplateText(delim);
  const vars = new Array<string>(count);
  const guards: string[] = [];
  const fastExprs = new Array<string>(count);
  const slowExprs = new Array<string>(count);
  let strColCount = 0;
  for (let i = 0; i < count; i++) {
    if (tags[i] === "s") strColCount++;
  }
  const inlineStrQuote = strColCount <= 4;

  for (let i = 0; i < count; i++) {
    const v = `v${i}`;
    vars[i] = `${v} = ${getVarExpr(i)}`;
    const tag = tags[i];
    let separator = i + 1 < count ? dLit : "";
    const genericCell =
      `(typeof ${v} === 'string' ? ` +
      `('"' + (${v}.indexOf('"') === -1 ? ${v} : esc(${v})) + '"') : ` +
      `(typeof ${v} === 'number' || typeof ${v} === 'boolean') ? ${v} : ` +
      `${v} == null ? '' : '"' + esc(String(${v})) + '"')`;

    if (tag === "i" || tag === "I") {
      if (tag === "i") guards.push(`typeof ${v} === 'number'`);
      const suffix = i + 1 < count && delim.length === 1 ? delim : "";
      if (suffix) {
        separator = "";
        fastExprs[i] = `\${${v} === 0 ? ${JSON.stringify("0" + suffix)} : ${v} === 1 ? ${JSON.stringify("1" + suffix)} : \`\${${v}}\` + ${JSON.stringify(suffix)}}`;
      } else {
        fastExprs[i] = `\${${v}}`;
      }
    } else if (tag === "d" || tag === "D") {
      if (tag === "d") guards.push(`typeof ${v} === 'number'`);
      fastExprs[i] = `\${fmt(${v})}`;
    } else if (tag === "f") {
      fastExprs[i] = `\${${v}}`;
    } else if (tag === "q") {
      guards.push(`typeof ${v} === 'string'`);
      fastExprs[i] = `"\${esc(${v})}"`;
    } else if (tag === "s") {
      if (inlineStrQuote) {
        guards.push(`typeof ${v} === 'string'`);
        fastExprs[i] = `"\${${v}.indexOf('"') === -1 ? ${v} : esc(${v})}"`;
      } else {
        guards.push(`typeof ${v} === 'string' && ${v}.indexOf('"') === -1`);
        fastExprs[i] = `"\${${v}}"`;
      }
    } else if (tag === "n" || tag === "p") {
      guards.push(`typeof ${v} === 'number'`);
      fastExprs[i] = `\${${v}}`;
    } else if (tag === "b") {
      guards.push(`typeof ${v} === 'boolean'`);
      const suffix = i + 1 < count ? delim : "";
      separator = "";
      fastExprs[i] = `\${${v} ? ${JSON.stringify("true" + suffix)} : ${JSON.stringify("false" + suffix)}}`;
    } else {
      fastExprs[i] = `\${${genericCell}}`;
    }
    fastExprs[i] += separator;
    slowExprs[i] = `\${${genericCell}}`;
  }

  return {
    varsDecl: vars.join(", "),
    guardExpr: guards.length > 0 ? guards.join(" && ") : null,
    fastRow: fastExprs.join(""),
    slowRow: slowExprs.join(dLit),
  };
}

function rowExpression(
  { guardExpr, fastRow, slowRow }: ReturnType<typeof buildSpecializedRowParts>,
  prefix = "",
  trustTypedColumns = false
): string {
  if (guardExpr) return `(${guardExpr}) ? \`${prefix}${fastRow}\` : \`${prefix}${slowRow}\``;
  return `\`${prefix}${trustTypedColumns ? fastRow : slowRow}\``;
}

function cacheSet<V>(cache: Map<string, V>, key: string, value: V): void {
  if (cache.size >= JIT_CACHE_MAX) {
    const oldest = cache.keys().next().value;
    if (oldest !== undefined) cache.delete(oldest);
  }
  cache.set(key, value);
}

function buildTreeBody(
  nl: string,
  writeRow: (target: string, append: boolean) => string,
  init = ""
): string {
  const setup = init + "var r = start, out = hdr;";
  const ropeLoop =
    `if (!hasHdr) { ${writeRow("out", false)} r++; }` +
    `while (r < end) { var stop = r + ${TREE_BATCH_SIZE}; if (stop > end) stop = end; var chunk = "";` +
    `for (; r < stop; r++) { ${writeRow("chunk", true)} } out += chunk; } return out;`;
  if (USE_ROPE_CONCAT) return setup + ropeLoop;

  // Joining each block flattens its rows. Appending those blocks avoids a
  // second copy of the complete result and keeps V8's rope shallow.
  return setup +
    `if (end - start <= ${V8_FLATTEN_ROW_THRESHOLD}) { ${ropeLoop} }` +
    `var nlStr = ${JSON.stringify(nl)}, buf = new Array(${V8_FLAT_BATCH_SIZE});` +
    `while (r < end) { var n = Math.min(${V8_FLAT_BATCH_SIZE}, end - r);` +
    `var prefix = r === start && !hasHdr ? "" : nlStr;` +
    `for (var i = 0; i < n; i++, r++) { ${writeRow("buf[i]", false)} }` +
    `buf.length = n; out += prefix + buf.join(nlStr); } return out;`;
}

function compileRangeTree(
  layout: "object" | "array" | "columnar",
  width: number,
  tags: string,
  delim: string,
  nl: string,
  readCell: (column: number) => string
) {
  const columnar = layout === "columnar";
  const arrays = layout === "array";
  const parts = buildSpecializedRowParts(width, tags, delim, readCell);
  const row = rowExpression(parts, "", columnar);
  const rowWithNewline = rowExpression(parts, escapeTemplateText(nl), columnar);
  // A range captures each column reference before any cell access.
  const init = columnar
    ? `var ${Array.from({ length: width }, (_, i) => `c${i} = cols[${i}]`).join(", ")};`
    : "";
  const body = buildTreeBody(
    nl,
    (target, append) => {
      const op = append ? "+=" : "=";
      const write = `var ${parts.varsDecl}; ${target} ${op} ${append ? rowWithNewline : row};`;
      if (columnar) return write;
      if (!arrays) return `var o = data[r]; ${write}`;
      const fallback = append ? `${JSON.stringify(nl)} + fb(o, delim)` : "fb(o, delim)";
      return `var o = data[r]; if (o.length === ${width}) { ${write} } else { ${target} ${op} ${fallback}; }`;
    },
    init
  );
  const parameters = [columnar ? "cols" : "data", "start", "end", "hdr", "hasHdr", "fmt", "esc"];
  if (arrays) parameters.push("fb", "delim");
  return new Function(...parameters, body);
}

type RangeTree<Data, Extra extends unknown[]> = (
  data: Data,
  start: number,
  end: number,
  header: string,
  hasHeader: boolean,
  format: typeof formatDecimal,
  ...extra: Extra
) => string;

const DEC_PROBE_ROWS = 16;
const decProbePages = new Set<number>();

function checkDecimalProbeVal(val: unknown): boolean {
  if (typeof val !== "number") return true;
  const cents = Math.round(val * 100);
  if (cents / 100 !== val) return false;
  decProbePages.add(Math.floor(cents / DECIMAL_SLOTS));
  return true;
}

function encodeProbePrefix<Data>(
  tags: string,
  delim: string,
  nl: string,
  readCell: (data: Data, row: number, col: number) => unknown,
  colCount: number,
  fallbackRow: ((data: Data, row: number) => string | null) | null,
  data: Data,
  start: number,
  end: number,
  header: string,
  hasHeader: boolean
): { text: string; narrow: boolean } {
  decProbePages.clear();
  let narrow = true;
  let out = header;
  for (let r = start; r < end; r++) {
    let line: string;
    const fb = fallbackRow !== null ? fallbackRow(data, r) : null;
    if (fb !== null) {
      line = fb;
    } else {
      let rowStr = "";
      for (let c = 0; c < colCount; c++) {
        const val = readCell(data, r, c);
        const tag = tags[c];
        if ((tag === "d" || tag === "D") && !checkDecimalProbeVal(val)) {
          narrow = false;
        }
        if (c > 0) rowStr += delim;
        rowStr += encodeCellDefault(val);
      }
      line = rowStr;
    }
    if (r === start && !hasHeader) out = line;
    else out += nl + line;
  }
  return { text: out, narrow };
}

function confirmDecimalRange<Data, Extra extends unknown[]>(
  compiled: RangeTree<Data, Extra>,
  tags: string,
  delim: string,
  nl: string,
  colCount: number,
  readCell: (data: Data, row: number, col: number) => unknown,
  fallbackRow: ((data: Data, row: number) => string | null) | null,
  compileNative: (tags: string) => RangeTree<Data, Extra> | null,
  captureColumns?: (data: Data) => Data
): RangeTree<Data, Extra> {
  const count = tags.match(/[dD]/g)?.length ?? 0;
  if (count === 0) return compiled;
  const nativeTags = tags.replaceAll("d", "n").replaceAll("D", "f");
  let native: RangeTree<Data, Extra> | null = null;
  return (data, start, end, header, hasHeader, format, ...extra) => {
    ensureDecimalCache();
    if (end - start <= 256) return compiled(data, start, end, header, hasHeader, format, ...extra);
    // Encode the prefix without passing a probe closure into `compiled`, keeping
    // `compiled`'s `fmt` parameter 100% monomorphic (`formatDecimal`) for JSC FTL inlining.
    const input = captureColumns ? captureColumns(data) : data;
    const prefixEnd = start + DEC_PROBE_ROWS;
    const { text: prefix, narrow } = encodeProbePrefix(
      tags, delim, nl, readCell, colCount, fallbackRow, input, start, prefixEnd, header, hasHeader
    );
    const rest = narrow && decProbePages.size <= 2 * count
      ? compiled
      : (native ??= compileNative(nativeTags)) ?? compiled;
    return rest(input, prefixEnd, end, prefix, true, format, ...extra);
  };
}

// Repeated short ASCII cells can be copied as words without allocating a row string.
// A cache hit compares the actual cell, so the hash never determines its spelling.
const NUMBER_WORD_SLOTS = 4096;
const STRING_WORD_SLOTS = 256;

function withPackedNumbers(
  fallback: CompiledObjectTreeFn,
  keys: readonly string[],
  tags: string,
  delim: string,
  nl: string
): CompiledObjectTreeFn {
  if (!tags.includes("d") || /[^dpnis]/.test(tags) ||
      tags.replaceAll("s", "").length < keys.length / 2 ||
      delim.length !== 1 || delim.charCodeAt(0) > 127 || (nl !== "\n" && nl !== "\r\n")) return fallback;

  const reads = keys.map((key, i) => `const v${i} = ${propAccessExpr(key)};`).join("\n");
  const cells = keys.map((_, i) => {
    const v = `v${i}`;
    const string = tags[i] === "s";
    const hash = string
      ? `${v}.length * 31 + ${v}.charCodeAt(0) * 7 + ${v}.charCodeAt(${v}.length - 1)`
      : `${v} * 100 + 0.5`;
    const slots = string ? STRING_WORD_SLOTS : NUMBER_WORD_SLOTS;
    return `if (typeof ${v} !== "${string ? "string" : "number"}") break fast;
      const slot${i} = (${hash}) & ${slots - 1};
      const k${i} = ${string ? NUMBER_WORD_SLOTS : 0} + slot${i};
      if (${string ? "strings" : "numbers"}[slot${i}] !== ${v} && !fill(k${i}, ${v})) break fast;
      view.setUint32(p, low[k${i}], true);
      view.setUint32(p + 4, mid[k${i}], true);
      view.setUint32(p + 8, high[k${i}], true);
      p += lengths[k${i}];`;
  }).join("\n");
  const values = keys.map((_, i) => `v${i}`).join(", ");
  const body = `return function(data, start, end, hdr, hasHdr, fmt, esc) {
    const buf = new Uint8Array(32768);
    const view = new DataView(buf.buffer);
    let out = hdr, p = 0;
    for (let r = start; r < end; r++) {
      if (p > buf.length - ${12 * keys.length + 2}) {
        out += decoder.decode(buf.subarray(0, p));
        p = 0;
      }
      if (r !== start || hasHdr) { ${nl === "\r\n" ? "buf[p++] = 13;" : ""} buf[p++] = 10; }
      const rowStart = p, o = data[r];
      ${reads}
      fast: {
        ${cells}
        p--; // Drop the final cell delimiter.
        continue;
      }
      // Getters have already run for this row. Reuse those values on fallback.
      out += decoder.decode(buf.subarray(0, rowStart)) + row([${values}], delim);
      return r + 1 < end ? fallback(data, r + 1, end, out, true, fmt, esc) : out;
    }
    return out + decoder.decode(buf.subarray(0, p));
  }`;
  const compilePacked = () => {
    const slotCount = NUMBER_WORD_SLOTS + STRING_WORD_SLOTS;
    const lengths = new Uint8Array(slotCount);
    const numbers = new Float64Array(NUMBER_WORD_SLOTS).fill(NaN);
    const strings = new Array<string | undefined>(STRING_WORD_SLOTS);
    const low = new Uint32Array(slotCount);
    const mid = new Uint32Array(slotCount);
    const high = new Uint32Array(slotCount);
    function fill(slot: number, value: number | string): boolean {
      const text = encodeCellDefault(value) + delim;
      if (text.length > 12) return false;
      let a = 0, b = 0, c = 0;
      for (let i = 0; i < text.length; i++) {
        const code = text.charCodeAt(i);
        if (code > 127) return false;
        if (i < 4) a |= code << (8 * i);
        else if (i < 8) b |= code << (8 * (i - 4));
        else c |= code << (8 * (i - 8));
      }
      low[slot] = a;
      mid[slot] = b;
      high[slot] = c;
      lengths[slot] = text.length;
      if (typeof value === "string") strings[slot - NUMBER_WORD_SLOTS] = value;
      else numbers[slot] = value;
      return true;
    }

    try {
      return new Function(
        "low", "mid", "high", "lengths", "strings", "numbers", "fill", "decoder", "row", "delim", "fallback", body
      )(low, mid, high, lengths, strings, numbers, fill, new TextDecoder(), encodeArrayRowDefault, delim, fallback) as CompiledObjectTreeFn;
    } catch {
      return fallback;
    }
  };
  let packed: CompiledObjectTreeFn | undefined;
  return (data, start, end, hdr, hasHdr, fmt, esc) => {
    const encode = end - start >= 1024 ? (packed ??= compilePacked()) : fallback;
    return encode(data, start, end, hdr, hasHdr, fmt, esc);
  };
}

const PAGE_ROWS = 512;
const INPUT_LIMIT = 128 * 1024;
const OUTPUT_START = INPUT_LIMIT;
const META_START = 384 * 1024;

function createTextPageEncoder() {
  const module = STATIC_WASM_ENCODE
    ? STATIC_ENCODE_MODULE!
    : new WebAssembly.Module(createWASMEncodeBytes());
  const { exports } = new WebAssembly.Instance(module);
  const memory = (exports.memory as WebAssembly.Memory).buffer;
  const pageEncoder = new TextEncoder();
  const asciiDecoder = new TextDecoder();
  const input = new Uint8Array(memory, 0, INPUT_LIMIT);
  const output = new Uint8Array(memory);
  const nodeOutput = typeof Buffer === "undefined" ? undefined : Buffer.from(memory);
  const metadata = new Uint32Array(memory, META_START);
  const encode = exports.encode as (
    src: number, dst: number, meta: number, rows: number, width: number, delimiter: number, crlf: number
  ) => number;
  return (raw: string, sizes: Int32Array, rows: number, width: number, delim: string, nl: string, prefix: boolean) => {
    if (raw.length > INPUT_LIMIT - 16 || raw.includes('"')) return null;
    // A truncated UTF-8 write ends within three bytes of the limit, beyond raw.length.
    const written = nodeOutput && !USE_ROPE_CONCAT
      ? nodeOutput.write(raw, 0, INPUT_LIMIT, "utf8")
      : pageEncoder.encodeInto(raw, input).written;
    if (written !== raw.length) return null;
    // Only primitive strings and local typed arrays are touched while WASM owns the page.
    metadata.set(sizes);
    const end = encode(0, OUTPUT_START, META_START, rows, width, delim.charCodeAt(0), +(nl === "\r\n"));
    const start = OUTPUT_START + (prefix ? 0 : nl.length);
    return nodeOutput ? nodeOutput.toString("latin1", start, end) : asciiDecoder.decode(output.subarray(start, end));
  };
}

let encodeTextPage: ReturnType<typeof createTextPageEncoder> | null | undefined;

function renderTextPage(
  raw: string, sizes: Int32Array, rows: number, width: number,
  delim: string, nl: string, prefix: boolean
): string {
  let out = "", offset = 0, cell = 0;
  for (let r = 0; r < rows; r++) {
    if (r || prefix) out += nl;
    for (let c = 0; c < width; c++) {
      if (c) out += delim;
      const flags = sizes[cell++]!;
      if (flags >= 32) {
        out += String(flags - 32);
        continue;
      }
      const end = offset + (flags < 0 ? ~flags : flags);
      const value = raw.slice(offset, end);
      out += flags < 0 ? escapeCSVString(value) : value;
      offset = end;
    }
  }
  return out;
}

function withInterpretedTextPages(
  fallback: SessionWriter<readonly Record<string, unknown>[]>,
  keys: readonly string[],
  tags: string,
  delim: string,
  nl: string
): SessionWriter<readonly Record<string, unknown>[]> {
  if (keys.length < 4 || tags.split("s").length - 1 < keys.length / 2 ||
      delim.length !== 1 || delim.charCodeAt(0) > 127 || (nl !== "\n" && nl !== "\r\n")) return fallback;
  const kLen = keys.length;
  const pageRows = Math.min(PAGE_ROWS, Math.floor(8192 / kLen));
  const intCols = new Uint8Array(kLen);
  for (let i = 0; i < kLen; i++) {
    const t = tags[i];
    if (t === "n" || t === "p" || t === "i") intCols[i] = 1;
  }
  return (data, start, end, hdr, hasHdr, fmt, esc, arrFallback, d) => {
    if (end - start >= 1024 && encodeTextPage !== null) {
      if (encodeTextPage === undefined) {
        try {
          encodeTextPage = createTextPageEncoder();
        } catch {
          encodeTextPage = null;
        }
      }
      if (encodeTextPage) {
        const sizes = new Int32Array(pageRows * kLen);
        const parts: string[] = [];
        let out = hdr;
        for (let r = start; r < end;) {
          const first = r;
          const stop = Math.min(r + pageRows, end);
          const prefix = hasHdr || first !== start;
          let n = 0;
          let t = 0;
          for (; r < stop; r++) {
            const o = data[r]!;
            for (let c = 0; c < kLen; c++) {
              const v = o[keys[c]!];
              if (intCols[c] && typeof v === "number" && (v >>> 0) === v && v <= 2147483615) {
                sizes[t + c] = v + 32;
              } else if (typeof v === "string") {
                parts[n++] = v;
                sizes[t + c] = ~v.length;
              } else {
                const s = v == null ? "" : String(v);
                parts[n++] = s;
                sizes[t + c] = v != null && typeof v !== "number" && typeof v !== "boolean" ? ~s.length : s.length;
              }
            }
            t += kLen;
          }
          parts.length = n;
          const raw = parts.join("");
          const block = encodeTextPage(raw, sizes, r - first, kLen, delim, nl, prefix);
          if (block === null) {
            out += renderTextPage(raw, sizes, r - first, kLen, delim, nl, prefix);
            return r < end ? fallback(data, r, end, out, true, fmt, esc, arrFallback, d) : out;
          }
          out += block;
        }
        return out;
      }
    }
    return fallback(data, start, end, hdr, hasHdr, fmt, esc, arrFallback, d);
  };
}

function withTextPages(
  fallback: CompiledObjectTreeFn,
  keys: readonly string[],
  tags: string,
  delim: string,
  nl: string
): CompiledObjectTreeFn {
  if (keys.length < 4 || tags.split("s").length - 1 < keys.length / 2 ||
      delim.length !== 1 || delim.charCodeAt(0) > 127 || (nl !== "\n" && nl !== "\r\n")) return fallback;
  const reads = keys.map((key, i) => `const v${i} = ${propAccessExpr(key)};`).join("\n");
  const cells = keys.map((_, i) => {
    const v = `v${i}`;
    const text = `typeof ${v} === 'string' ? ${v} : ${v} == null ? '' : String(${v})`;
    // Quoted cells store the ones' complement of the UTF-16 length. Unquoted native
    // numbers and booleans take fewer than 32 characters, leaving larger codes for integers.
    const size = `(typeof ${v} === 'string' || (${v} != null && typeof ${v} !== 'number' && typeof ${v} !== 'boolean')) ? ~s${i}.length : s${i}.length`;
    const store = (sizeExpr: string, raw = true) => USE_ROPE_CONCAT && raw
      ? `parts[n++] = s${i}; sizes[t+${i}] = ${sizeExpr};`
      : `sizes[t+${i}] = ${sizeExpr};`;
    if (tags[i] === "n" || tags[i] === "p" || tags[i] === "i") {
      return `let s${i};
        if (typeof ${v} === 'number' && (${v} >>> 0) === ${v} && ${v} <= 2147483615) {
          s${i} = ''; ${store(v + " + 32", false)}
        } else { s${i} = ${text}; ${store(size)} }`;
    }
    return `let s${i};
      if (typeof ${v} === 'string') {
        s${i} = ${v}; ${store(`~s${i}.length`)}
      } else { s${i} = ${text}; ${store(size)} }`;
  }).join("\n");
  // The 256 KiB output area fits the 128 KiB input, at most 11 extra bytes per cell
  // (ten digits and a delimiter), 1024 bytes of CRLF and the last padded SIMD store.
  const pageRows = Math.min(PAGE_ROWS, Math.floor(8192 / keys.length));
  const row = USE_ROPE_CONCAT ? "" : `parts[n++] = ${keys.map((_, i) => `s${i}`).join("+")};`;
  const body = `return function(data, start, end, hdr, hasHdr, fmt, esc) {
    const sizes = new Int32Array(${pageRows * keys.length}), parts = [];
    let out = hdr;
    for (let r = start; r < end;) {
      const first = r, stop = Math.min(r + ${pageRows}, end);
      const prefix = hasHdr || first !== start;
      let n = 0, t = 0;
      for (; r < stop; r++) {
        const o = data[r]; ${reads}
        ${cells}
        ${row}
        t += ${keys.length};
      }
      parts.length = n;
      const raw = parts.join('');
      const block = page(raw, sizes, r - first, ${keys.length}, delim, nl, prefix);
      if (block === null) {
        out += render(raw, sizes, r - first, ${keys.length}, delim, nl, prefix);
        return r < end ? fallback(data, r, end, out, true, fmt, esc) : out;
      }
      out += block;
    }
    return out;
  }`;
  let packed: CompiledObjectTreeFn | undefined;
  return (data, start, end, hdr, hasHdr, fmt, esc) => {
    if (end - start >= 1024 && encodeTextPage !== null) {
      try {
        encodeTextPage ??= createTextPageEncoder();
        packed ??= new Function("page", "render", "delim", "nl", "fallback", body)(
          encodeTextPage, renderTextPage, delim, nl, fallback
        ) as CompiledObjectTreeFn;
      } catch {
        encodeTextPage = null;
      }
      if (packed) return packed(data, start, end, hdr, hasHdr, fmt, esc);
    }
    return fallback(data, start, end, hdr, hasHdr, fmt, esc);
  };
}

function getObjectTreeEncoder(
  keys: readonly string[],
  tags: string,
  delim: string,
  nl: string,
  large: boolean
): CompiledObjectTreeFn | null {
  if (jitDisabled) return null;
  const cacheKey = `${large ? 1 : 0}${JSON.stringify(keys)}\0${tags}\0${delim.length}:${delim}${nl}`;
  const cached = objectTreeCache.get(cacheKey);
  if (cached !== undefined) return cached;

  // The packed-word cache hashes at cent precision. Native formatting avoids
  // cache fills for high-precision measurements, and bounded blocks keep the
  // resulting numeral strings alive only until their block has been joined.
  const preciseNumbers = large && tags.includes("p") && !/[^pdni]/.test(tags);
  if (preciseNumbers && USE_ROPE_CONCAT) {
    const encode: CompiledObjectTreeFn = (rows, start, end, header, hasHeader) =>
      encodeFlatObjectRows(rows, keys, start, end, header, hasHeader, delim, nl);
    cacheSet(objectTreeCache, cacheKey, encode);
    return encode;
  }

  try {
    const fn = compileRangeTree(
      "object",
      keys.length,
      tags,
      delim,
      nl,
      (i) => propAccessExpr(keys[i]!)
    ) as CompiledObjectTreeFn;
    const schemaKeys = /[dD]/.test(tags) ? keys.slice() : keys;
    const tree = confirmDecimalRange(
      large && !preciseNumbers
        ? withTextPages(withPackedNumbers(fn, keys, tags, delim, nl), keys, tags, delim, nl)
        : fn,
      tags,
      delim,
      nl,
      schemaKeys.length,
      (data, r, c) => data[r]![schemaKeys[c]!],
      null,
      (native) => getObjectTreeEncoder(schemaKeys, native, delim, nl, large)
    );
    cacheSet(objectTreeCache, cacheKey, tree);
    return tree;
  } catch {
    jitDisabled = true;
    return null;
  }
}

function getObjectStreamEncoder(
  keys: readonly string[],
  tags: string,
  delim: string
): CompiledObjectStreamFn | null {
  if (jitDisabled) return null;
  const cacheKey = `${JSON.stringify(keys)}\0${tags}\0${delim}`;
  const cached = objectStreamCache.get(cacheKey);
  if (cached !== undefined) return cached;

  try {
    const parts = buildSpecializedRowParts(
      keys.length,
      tags,
      delim,
      (i) => propAccessExpr(keys[i]!)
    );
    const body =
      `var len = data.length;` +
      `for (var r = 0; r < len; r++) {` +
      `var o = data[r]; var ${parts.varsDecl}; cb(${rowExpression(parts)}, idx++);` +
      `}`;
    if (/[dD]/.test(tags)) ensureDecimalCache();
    const fn = new Function("data", "cb", "idx", "fmt", "esc", body) as CompiledObjectStreamFn;
    cacheSet(objectStreamCache, cacheKey, fn);
    return fn;
  } catch {
    jitDisabled = true;
    return null;
  }
}

function getArrayTreeEncoder(
  cols: number,
  tags: string,
  delim: string,
  nl: string
): CompiledArrayTreeFn | null {
  if (jitDisabled) return null;
  const cacheKey = `${cols}\0${tags}\0${delim.length}:${delim}${nl}`;
  const cached = arrayTreeCache.get(cacheKey);
  if (cached !== undefined) return cached;

  try {
    const fn = compileRangeTree(
      "array",
      cols,
      tags,
      delim,
      nl,
      (i) => `o[${i}]`
    ) as CompiledArrayTreeFn;
    const tree = confirmDecimalRange(
      fn,
      tags,
      delim,
      nl,
      cols,
      (data, r, c) => data[r]![c],
      (data, r) => (data[r]!.length === cols ? null : encodeArrayRowDefault(data[r]!, delim)),
      (native) => getArrayTreeEncoder(cols, native, delim, nl)
    );
    cacheSet(arrayTreeCache, cacheKey, tree);
    return tree;
  } catch {
    jitDisabled = true;
    return null;
  }
}

function encodeArrayRowDefault(row: readonly unknown[], delim: string): string {
  const rLen = row.length;
  if (rLen === 0) return "";
  let line = encodeCellDefault(row[0]);
  for (let c = 1; c < rLen; c++) {
    line += delim + encodeCellDefault(row[c]);
  }
  return line;
}

function encodeArrayRowCasts(
  row: readonly unknown[],
  delim: string,
  compiledCasts: readonly CompiledEncodeFn[],
  castLen: number
): string {
  const rLen = row.length;
  if (rLen === 0) return "";
  const firstVal = 0 < castLen ? compiledCasts[0]!(row[0]) : encodeCellDefault(row[0]);
  let line = String(firstVal ?? "");
  for (let c = 1; c < rLen; c++) {
    const val = c < castLen ? compiledCasts[c]!(row[c]) : encodeCellDefault(row[c]);
    line += delim + String(val ?? "");
  }
  return line;
}

function encodeObjectRowDefault(
  obj: Record<string, unknown>,
  keys: readonly string[],
  kLen: number,
  delim: string
): string {
  let line = encodeCellDefault(obj[keys[0]!]);
  for (let c = 1; c < kLen; c++) {
    line += delim + encodeCellDefault(obj[keys[c]!]);
  }
  return line;
}

function encodeFlatObjectRows(
  rows: readonly Record<string, unknown>[], keys: readonly string[], start: number, end: number,
  header: string, hasHeader: boolean, delim: string, nl: string
): string {
  // Flatten a bounded number of cells at a time. Joining only at the end
  // would keep a string concatenation node for nearly every field.
  const rowsPerBlock = Math.max(1, Math.floor(4096 / keys.length));
  const parts = new Array<string | number | boolean>(Math.min(end - start, rowsPerBlock) * keys.length * 3);
  const quotedEnd = '"' + delim;
  const quotedNewline = '"' + nl;
  let out = header;
  for (let row = start; row < end;) {
    const stop = Math.min(end, row + rowsPerBlock);
    const prefix = row === start && !hasHeader ? "" : nl;
    let pos = 0;
    for (; row < stop; row++) {
      const obj = rows[row]!;
      for (const key of keys) {
        const value = obj[key];
        if (typeof value === "number" || typeof value === "boolean" || value == null) {
          parts[pos++] = value ?? "";
          parts[pos++] = delim;
        } else {
          parts[pos++] = '"';
          parts[pos++] = escapeQuotes(typeof value === "string" ? value : String(value));
          parts[pos++] = quotedEnd;
        }
      }
      const lastQuoted = parts[pos - 1] === quotedEnd;
      parts[pos - 1] = row + 1 === stop ? (lastQuoted ? '"' : "") : (lastQuoted ? quotedNewline : nl);
    }
    parts.length = pos;
    out += prefix + parts.join("");
  }
  return out;
}

function encodeObjectRowCasts(
  obj: Record<string, unknown>,
  keys: readonly string[],
  kLen: number,
  delim: string,
  compiledCasts: readonly CompiledEncodeFn[],
  castLen: number
): string {
  const firstVal =
    0 < castLen ? compiledCasts[0]!(obj[keys[0]!]) : encodeCellDefault(obj[keys[0]!]);
  let line = String(firstVal ?? "");
  for (let c = 1; c < kLen; c++) {
    const v = obj[keys[c]!];
    const encoded = c < castLen ? compiledCasts[c]!(v) : encodeCellDefault(v);
    line += delim + String(encoded ?? "");
  }
  return line;
}

function joinRows(
  start: number,
  end: number,
  hdr: string,
  hasHeader: boolean,
  nl: string,
  encodeRow: (r: number) => string
): string {
  let r = start;
  let out = hdr;
  if (USE_ROPE_CONCAT || end - start <= V8_FLATTEN_ROW_THRESHOLD) {
    if (!hasHeader) out = encodeRow(r++);
    while (r < end) {
      const stop = Math.min(r + TREE_BATCH_SIZE, end);
      let chunk = "";
      for (; r < stop; r++) chunk += nl + encodeRow(r);
      out += chunk;
    }
    return out;
  }

  const buf = new Array<string>(TREE_BATCH_SIZE);
  while (r < end) {
    const n = Math.min(TREE_BATCH_SIZE, end - r);
    const prefix = r === start && !hasHeader ? "" : nl;
    for (let i = 0; i < n; i++, r++) buf[i] = encodeRow(r);
    buf.length = n;
    out += prefix + buf.join(nl);
  }
  return out;
}

export interface EncodeRangeSession {
  readonly totalRows: number;
  readonly lineDelimiter: string;
  readonly objectKeys: readonly string[] | null;
  encodeRange(start: number, end: number, includeHeader: boolean): string;
}

// The array writer uses the row encoder and delimiter when a row is ragged.
type SessionWriter<Data> = RangeTree<Data, [
  typeof escapeQuotes,
  typeof encodeArrayRowDefault,
  string,
]>;

function createRangeSession<Data>(
  totalRows: number,
  lineDelimiter: string,
  objectKeys: readonly string[] | null,
  header: string | null,
  data: Data,
  delim: string,
  write: SessionWriter<Data>
): EncodeRangeSession {
  return {
    totalRows,
    lineDelimiter,
    objectKeys,
    encodeRange(start, end, includeHeader) {
      if (start >= end) return "";
      const useHeader = includeHeader && header !== null;
      return write(
        data, start, end, useHeader ? header : "", useHeader,
        formatDecimal, escapeQuotes, encodeArrayRowDefault, delim
      );
    },
  };
}

function emptyRangeSession(lineDelimiter: string, objectKeys: readonly string[] | null): EncodeRangeSession {
  return { totalRows: 0, lineDelimiter, objectKeys, encodeRange: () => "" };
}

function encodeBlankRows(count: number, hdr: string, useHeader: boolean, nl: string): string {
  if (useHeader) return hdr + nl.repeat(count);
  return count <= 1 ? "" : nl.repeat(count - 1);
}

/**
 * Prepares a reusable zero-copy range encoder for time-sliced main-thread or chunked
 * worker encoding without slicing the input array or re-sampling the schema per chunk.
 */
export function createEncodeSession(
  data: readonly unknown[],
  options: ResolvedEncodeOptions,
  serialize: CSVSerializeMap = DEFAULT_SERIALIZE,
  explicitObjectKeys?: readonly string[] | null,
  arrayRows?: boolean
): EncodeRangeSession {
  const len = data.length;
  const delim = options.cellDelimiter;
  const nl = options.lineDelimiter;

  if (len === 0) {
    return emptyRangeSession(nl, null);
  }

  const headerOpt = options.header;
  const sample = data[0];
  const isArrayMode = arrayRows ?? Array.isArray(sample);
  const compiledCasts = Array.isArray(options.cast)
    ? compileEncodeCasts(options.cast, serialize)
    : null;

  const objectKeys = extractObjectKeys(sample, headerOpt, isArrayMode, explicitObjectKeys);

  const header = resolveHeaderLine(headerOpt, objectKeys, delim);

  if (isArrayMode) {
    const arrData = data as readonly (readonly unknown[])[];
    const cols = arrData[0]!.length;
    const arrayTreeFn =
      compiledCasts === null && cols > 0 && cols <= JIT_MAX_KEYS
        ? getArrayTreeEncoder(cols, inferSchemaTags(arrData, arrData.length, cols, "array"), delim, nl)
        : null;

    const write: SessionWriter<typeof arrData> = arrayTreeFn ?? ((rows, start, end, hdr, useHdr) => {
      if (compiledCasts === null) {
        return joinRows(start, end, hdr, useHdr, nl, (r) =>
          encodeArrayRowDefault(rows[r]!, delim)
        );
      }
      const castLen = compiledCasts.length;
      return joinRows(start, end, hdr, useHdr, nl, (r) =>
        encodeArrayRowCasts(rows[r]!, delim, compiledCasts, castLen)
      );
    });
    return createRangeSession(len, nl, null, header, arrData, delim, write);
  }

  if (objectKeys !== null) {
    const objData = data as readonly Record<string, unknown>[];
    const keys = objectKeys;
    const kLen = keys.length;
    const schemaTags =
      compiledCasts === null && kLen > 0 && kLen <= JIT_MAX_KEYS
        ? inferSchemaTags(objData, objData.length, keys.length, "object", keys)
        : null;
    const objTreeFn =
      schemaTags !== null
        ? getObjectTreeEncoder(keys, schemaTags, delim, nl, len >= 1024)
        : null;

    const fallbackWrite: SessionWriter<typeof objData> = (rows, start, end, hdr, useHdr) => {
      if (kLen === 0) return encodeBlankRows(end - start, hdr, useHdr, nl);
      if (compiledCasts === null) {
        if (USE_ROPE_CONCAT && kLen > JIT_MAX_KEYS) {
          return encodeFlatObjectRows(rows, keys, start, end, hdr, useHdr, delim, nl);
        }
        return joinRows(start, end, hdr, useHdr, nl, (r) =>
          encodeObjectRowDefault(rows[r]!, keys, kLen, delim)
        );
      }
      const castLen = compiledCasts.length;
      return joinRows(start, end, hdr, useHdr, nl, (r) =>
        encodeObjectRowCasts(rows[r]!, keys, kLen, delim, compiledCasts, castLen)
      );
    };

    const write: SessionWriter<typeof objData> =
      objTreeFn ??
      (STATIC_WASM_ENCODE && schemaTags !== null && len >= 1024
        ? withInterpretedTextPages(fallbackWrite, keys, schemaTags, delim, nl)
        : fallbackWrite);
    return createRangeSession(len, nl, keys, header, objData, delim, write);
  }

  return {
    totalRows: len,
    lineDelimiter: nl,
    objectKeys: null,
    encodeRange(_start: number, _end: number, includeHeader: boolean): string {
      return includeHeader ? header ?? "" : "";
    },
  };
}

function getColumnarTreeEncoder(
  colsCount: number,
  tags: string,
  delim: string,
  nl: string
): CompiledColumnarTreeFn | null {
  if (jitDisabled) return null;
  const cacheKey = `${colsCount}\0${tags}\0${delim.length}:${delim}${nl}`;
  const cached = columnarTreeCache.get(cacheKey);
  if (cached !== undefined) return cached;

  try {
    const fn = compileRangeTree(
      "columnar",
      colsCount,
      tags,
      delim,
      nl,
      (i) => `c${i}[r]`
    ) as CompiledColumnarTreeFn;
    const tree = confirmDecimalRange(
      fn,
      tags,
      delim,
      nl,
      colsCount,
      (columns, r, c) => columns[c]![r],
      null,
      (native) => getColumnarTreeEncoder(colsCount, native, delim, nl),
      (columns) => {
        // Both parts of one range must observe the same column references.
        const captured = new Array<Float64Array | readonly unknown[]>(colsCount);
        for (let i = 0; i < colsCount; i++) captured[i] = columns[i]!;
        return captured;
      }
    );
    cacheSet(columnarTreeCache, cacheKey, tree);
    return tree;
  } catch {
    jitDisabled = true;
    return null;
  }
}

function encodeColumnarRowDefault(
  cols: readonly (Float64Array | readonly unknown[])[],
  cLen: number,
  rowIdx: number,
  delim: string
): string {
  let line = encodeCellDefault(cols[0]![rowIdx]);
  for (let c = 1; c < cLen; c++) {
    line += delim + encodeCellDefault(cols[c]![rowIdx]);
  }
  return line;
}

function encodeColumnarRowCasts(
  cols: readonly (Float64Array | readonly unknown[])[],
  cLen: number,
  rowIdx: number,
  delim: string,
  compiledCasts: readonly CompiledEncodeFn[],
  castLen: number
): string {
  const firstRaw = cols[0]![rowIdx];
  const firstVal = 0 < castLen ? compiledCasts[0]!(firstRaw) : encodeCellDefault(firstRaw);
  let line = String(firstVal ?? "");
  for (let c = 1; c < cLen; c++) {
    const raw = cols[c]![rowIdx];
    const encoded = c < castLen ? compiledCasts[c]!(raw) : encodeCellDefault(raw);
    line += delim + String(encoded ?? "");
  }
  return line;
}

export function createColumnarEncodeSession(
  columns: readonly (Float64Array | readonly unknown[])[],
  keys: readonly string[],
  rowCount: number,
  options: ResolvedEncodeOptions,
  serialize: CSVSerializeMap = DEFAULT_SERIALIZE
): EncodeRangeSession {
  const delim = options.cellDelimiter;
  const nl = options.lineDelimiter;

  if (rowCount === 0) {
    return emptyRangeSession(nl, keys);
  }

  const headerOpt = options.header;
  const compiledCasts = Array.isArray(options.cast)
    ? compileEncodeCasts(options.cast, serialize)
    : null;

  const header = resolveHeaderLine(headerOpt, keys, delim);

  const cLen = columns.length;
  const colTreeFn =
    compiledCasts === null && cLen > 0 && cLen <= JIT_MAX_KEYS
      ? getColumnarTreeEncoder(cLen, inferSchemaTags(columns, rowCount, cLen, "columnar"), delim, nl)
      : null;

  const write: SessionWriter<typeof columns> = colTreeFn ?? ((data, start, end, hdr, useHdr) => {
    if (cLen === 0) return encodeBlankRows(end - start, hdr, useHdr, nl);
    if (compiledCasts === null) {
      return joinRows(start, end, hdr, useHdr, nl, (r) =>
        encodeColumnarRowDefault(data, cLen, r, delim)
      );
    }
    const castLen = compiledCasts.length;
    return joinRows(start, end, hdr, useHdr, nl, (r) =>
      encodeColumnarRowCasts(data, cLen, r, delim, compiledCasts, castLen)
    );
  });
  return createRangeSession(rowCount, nl, keys, header, columns, delim, write);
}

export function extractColumnarLayout(
  data: CSVColumnarEncodeInput,
  headerOpt: boolean | readonly string[]
): {
  keys: string[];
  columns: (Float64Array | readonly unknown[])[];
  rowCount: number;
} {
  const keys = Array.isArray(headerOpt)
    ? (headerOpt as readonly string[]).slice()
    : Object.keys(data);
  const columns = new Array<Float64Array | readonly unknown[]>(keys.length);
  let rowCount = 0;
  for (let i = 0; i < keys.length; i++) {
    const col = data[keys[i]!];
    if (col !== undefined) {
      columns[i] = col;
      if (col.length > rowCount) rowCount = col.length;
    } else {
      columns[i] = [];
    }
  }
  // If explicit header omitted all existing keys, still inspect existing columns for rowCount.
  if (rowCount === 0 && Array.isArray(headerOpt)) {
    for (const key of Object.keys(data)) {
      const col = data[key];
      if (col && col.length > rowCount) rowCount = col.length;
    }
  }
  return { keys, columns, rowCount };
}

function encodeAll(
  data: readonly unknown[] | CSVColumnarEncodeInput,
  options: ResolvedEncodeOptions,
  serialize: CSVSerializeMap
): string {
  if (Array.isArray(data)) {
    const rowCount = data.length;
    if (rowCount === 0) return "";
    return createEncodeSession(data, options, serialize).encodeRange(0, rowCount, true);
  }

  const { keys, columns, rowCount } = extractColumnarLayout(
    data as CSVColumnarEncodeInput,
    options.header
  );
  if (rowCount === 0) return "";
  return createColumnarEncodeSession(columns, keys, rowCount, options, serialize).encodeRange(0, rowCount, true);
}

export function encodeData(
  data: readonly unknown[] | CSVColumnarEncodeInput,
  options: ResolvedEncodeOptions,
  serialize: CSVSerializeMap,
  callback?: (line: string, index: number) => void
): string | undefined {
  if (!callback) return encodeAll(data, options, serialize);

  if (!Array.isArray(data)) {
    const { keys, columns, rowCount } = extractColumnarLayout(
      data as CSVColumnarEncodeInput,
      options.header
    );
    if (rowCount === 0) {
      return undefined;
    }
    const delim = options.cellDelimiter;
    const headerOpt = options.header;
    const compiledCasts = Array.isArray(options.cast)
      ? compileEncodeCasts(options.cast, serialize)
      : null;
    let lineIdx = 0;
    if (headerOpt) {
      const headerFields = Array.isArray(headerOpt)
        ? (headerOpt as readonly string[])
        : keys;
      if (headerFields.length > 0 || Array.isArray(headerOpt)) {
        callback(encodeHeaderRow(headerFields, delim), lineIdx++);
      }
    }
    const cLen = columns.length;
    if (cLen === 0) {
      for (let r = 0; r < rowCount; r++) {
        callback("", lineIdx++);
      }
      return undefined;
    }
    if (compiledCasts === null) {
      for (let r = 0; r < rowCount; r++) {
        callback(encodeColumnarRowDefault(columns, cLen, r, delim), lineIdx++);
      }
    } else {
      const castLen = compiledCasts.length;
      for (let r = 0; r < rowCount; r++) {
        callback(
          encodeColumnarRowCasts(columns, cLen, r, delim, compiledCasts, castLen),
          lineIdx++
        );
      }
    }
    return undefined;
  }

  const len = data.length;
  if (len === 0) {
    return undefined;
  }

  const delim = options.cellDelimiter;
  const headerOpt = options.header;
  const sample = data[0];
  const isArrayMode = Array.isArray(sample);
  const compiledCasts = Array.isArray(options.cast)
    ? compileEncodeCasts(options.cast, serialize)
    : null;

  const objectKeys = extractObjectKeys(sample, headerOpt, isArrayMode);

  let lineIdx = 0;
  if (headerOpt) {
    const headerFields = Array.isArray(headerOpt)
      ? (headerOpt as readonly string[])
      : (objectKeys ?? []);
    if (headerFields.length > 0 || Array.isArray(headerOpt)) {
      callback(encodeHeaderRow(headerFields, delim), lineIdx++);
    }
  }

  if (isArrayMode) {
    const arrData = data as readonly (readonly unknown[])[];
    if (compiledCasts === null) {
      for (let r = 0; r < len; r++) {
        callback(encodeArrayRowDefault(arrData[r]!, delim), lineIdx++);
      }
    } else {
      const castLen = compiledCasts.length;
      for (let r = 0; r < len; r++) {
        callback(encodeArrayRowCasts(arrData[r]!, delim, compiledCasts, castLen), lineIdx++);
      }
    }
    return undefined;
  }

  if (objectKeys !== null) {
    const objData = data as readonly Record<string, unknown>[];
    const kLen = objectKeys.length;
    if (kLen === 0) {
      for (let r = 0; r < len; r++) {
        callback("", lineIdx++);
      }
      return undefined;
    }
    if (compiledCasts === null) {
      if (kLen <= JIT_MAX_KEYS) {
        const tags = inferSchemaTags(objData, objData.length, objectKeys.length, "object", objectKeys);
        const streamFn = getObjectStreamEncoder(objectKeys, tags, delim);
        if (streamFn !== null) {
          streamFn(objData, callback, lineIdx, formatDecimal, escapeQuotes);
          return undefined;
        }
      }
      for (let r = 0; r < len; r++) {
        callback(encodeObjectRowDefault(objData[r]!, objectKeys, kLen, delim), lineIdx++);
      }
      return undefined;
    }
    const castLen = compiledCasts.length;
    for (let r = 0; r < len; r++) {
      callback(
        encodeObjectRowCasts(objData[r]!, objectKeys, kLen, delim, compiledCasts, castLen),
        lineIdx++
      );
    }
    return undefined;
  }

  return undefined;
}

export function defaultEncodeHeader(data: unknown): boolean {
  if (isColumnarInput(data)) return true;
  if (Array.isArray(data) && data.length > 0) {
    const first = data[0];
    return first !== null && typeof first === "object" && !Array.isArray(first);
  }
  return false;
}

export function resolveEncodeOptions(
  data: unknown,
  options?: CSVOptions
): ResolvedEncodeOptions {
  return {
    header: options?.header != null ? options.header : defaultEncodeHeader(data),
    cast: options?.cast != null ? options.cast : true,
    lineDelimiter: options?.newline || "\r\n",
    cellDelimiter: options?.delimiter || ",",
  };
}

export function stringify(data: CSVEncodeInput, options?: CSVOptions): string {
  if (!Array.isArray(data) && !isColumnarInput(data)) {
    throw new Error("Incompatible format!");
  }
  return encodeAll(data, resolveEncodeOptions(data, options), DEFAULT_SERIALIZE);
}
