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
  if (keys.length === 0) return false;
  const rec = data as Record<string, unknown>;
  for (let i = 0; i < keys.length; i++) {
    const col = rec[keys[i]!];
    if (!Array.isArray(col) && !(col instanceof Float64Array)) {
      return false;
    }
  }
  return true;
}

const QUOTE_REGEX = /"/g;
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
  const cents = Math.round(value * 100);
  if (cents / 100 !== value) return value;
  const slot = cents & (DECIMAL_SLOTS - 1);
  if (decimalValues![slot] !== value) {
    decimalValues![slot] = value;
    // A first occurrence can use native interpolation without retaining a string.
    decimalTexts![slot] = undefined;
    return value;
  }
  return decimalTexts![slot] ??= String(value);
}

function escapeQuotes(str: string): string {
  const first = str.indexOf('"');
  if (first === -1) return str;
  const second = str.indexOf('"', first + 1);
  if (second === -1) return str.slice(0, first + 1) + str.slice(first);
  if (str.indexOf('"', second + 1) === -1) {
    return str.slice(0, first + 1) + str.slice(first, second + 1) + str.slice(second);
  }
  return str.replace(QUOTE_REGEX, '""');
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

function encodeHeaderRow(headers: readonly string[], delim: string): string {
  if (headers.length === 0) return "";
  const boundary = '"' + delim + '"';
  let line = '"' + escapeQuotes(String(headers[0]!));
  for (let i = 1; i < headers.length; i++) {
    line += boundary + escapeQuotes(String(headers[i]!));
  }
  return line + '"';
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

function escapeTemplateText(s: string): string {
  return s
    .replace(/\\/g, "\\\\")
    .replace(/`/g, "\\`")
    .replace(/\$/g, "\\$")
    .replace(/\r/g, "\\r")
    .replace(/\n/g, "\\n")
    .replace(/\u2028/g, "\\u2028")
    .replace(/\u2029/g, "\\u2029");
}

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
    if (cents / 100 !== value) return typed ? "f" : "n";
    minCents = Math.min(minCents, cents);
    maxCents = Math.max(maxCents, cents);
    hasFraction ||= !Number.isInteger(value);
  }
  // Uppercase tags can trust the numeric type of a full Float64Array.
  if (hasFraction && maxCents - minCents < DECIMAL_SLOTS) return typed ? "D" : "d";
  if (minCents === 0 && maxCents === 100) return typed ? "I" : "i";
  return typed ? "f" : "n";
}

function inferObjectSchemaTags(
  data: readonly Record<string, unknown>[],
  keys: readonly string[]
): string {
  const len = data.length;
  const kLen = keys.length;
  const maxSamples = len >= 2000 ? SCHEMA_SAMPLE_COUNT : MIN_SCHEMA_SAMPLE_COUNT;
  const sampleCount = len < maxSamples ? len : maxSamples;
  const step = sampleCount > 1 ? Math.floor((len - 1) / (sampleCount - 1)) : 1;

  const samples = !jitDisabled && len >= MIN_PROFILE_ROWS ? new Array<unknown>(sampleCount) : null;
  let tags = "";
  for (let c = 0; c < kLen; c++) {
    const key = keys[c]!;
    let tag = "";
    for (let s = 0; s < sampleCount; s++) {
      const idx = s === sampleCount - 1 ? len - 1 : s * step;
      const row = data[idx]!;
      let desc: PropertyDescriptor | undefined;
      try {
        desc = Object.getOwnPropertyDescriptor(row, key);
      } catch {
        tag = "x";
        break;
      }
      if (!desc || !("value" in desc)) {
        tag = "x";
        break;
      }
      const v = desc.value;
      if (samples !== null) samples[s] = v;
      const t = typeof v;
      const cur = t === "string" ? "s" : t === "number" ? "n" : t === "boolean" ? "b" : "x";
      if (tag === "") {
        tag = cur;
      } else if (tag !== cur) {
        tag = "x";
        break;
      }
    }
    tags += samples === null ? tag : profileTag(tag, samples);
  }
  return tags;
}

function inferArraySchemaTags(
  data: readonly (readonly unknown[])[],
  cols: number
): string {
  const len = data.length;
  // Skip row 0 when profiling non-trivial arrays so a string header row
  // (e.g. from parse with header: false) does not mask numeric columns below it.
  const startIdx = len >= MIN_PROFILE_ROWS ? 1 : 0;
  const span = len - startIdx;
  const maxSamples = len >= 2000 ? SCHEMA_SAMPLE_COUNT : MIN_SCHEMA_SAMPLE_COUNT;
  const sampleCount = span < maxSamples ? span : maxSamples;
  const step = sampleCount > 1 ? Math.floor((span - 1) / (sampleCount - 1)) : 1;

  const samples = !jitDisabled && len >= MIN_PROFILE_ROWS ? new Array<unknown>(sampleCount) : null;
  let tags = "";
  for (let c = 0; c < cols; c++) {
    let tag = "";
    for (let s = 0; s < sampleCount; s++) {
      const idx = s === sampleCount - 1 ? len - 1 : startIdx + s * step;
      const row = data[idx]!;
      if (row.length !== cols) {
        tag = "x";
        break;
      }
      const v = row[c];
      if (samples !== null) samples[s] = v;
      const t = typeof v;
      const cur = t === "string" ? "s" : t === "number" ? "n" : t === "boolean" ? "b" : "x";
      if (tag === "") {
        tag = cur;
      } else if (tag !== cur) {
        tag = "x";
        break;
      }
    }
    tags += samples === null ? tag : profileTag(tag, samples);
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
    } else if (tag === "n") {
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

function getObjectTreeEncoder(
  keys: readonly string[],
  tags: string,
  delim: string,
  nl: string
): CompiledObjectTreeFn | null {
  if (jitDisabled) return null;
  const cacheKey = `${JSON.stringify(keys)}\0${tags}\0${delim.length}:${delim}${nl}`;
  const cached = objectTreeCache.get(cacheKey);
  if (cached !== undefined) return cached;

  try {
    const nlLit = escapeTemplateText(nl);
    const { varsDecl, guardExpr, fastRow, slowRow } = buildSpecializedRowParts(
      keys.length,
      tags,
      delim,
      (i) => propAccessExpr(keys[i]!)
    );
    const rowExpr = guardExpr ? `(${guardExpr}) ? \`${fastRow}\` : \`${slowRow}\`` : `\`${slowRow}\``;
    const nlRowExpr = guardExpr
      ? `(${guardExpr}) ? \`${nlLit}${fastRow}\` : \`${nlLit}${slowRow}\``
      : `\`${nlLit}${slowRow}\``;

    const body = buildTreeBody(nl, (target, append) =>
      `var o = data[r]; var ${varsDecl}; ${target} ${append ? "+=" : "="} ${append ? nlRowExpr : rowExpr};`
    );

    const fn = new Function(
      "data",
      "start",
      "end",
      "hdr",
      "hasHdr",
      "fmt",
      "esc",
      body
    ) as CompiledObjectTreeFn;
    const schemaKeys = /[dD]/.test(tags) ? keys.slice() : keys;
    const tree = confirmDecimalRange(
      fn,
      tags,
      delim,
      nl,
      schemaKeys.length,
      (data, r, c) => data[r]![schemaKeys[c]!],
      null,
      (native) => getObjectTreeEncoder(schemaKeys, native, delim, nl)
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
    const { varsDecl, guardExpr, fastRow, slowRow } = buildSpecializedRowParts(
      keys.length,
      tags,
      delim,
      (i) => propAccessExpr(keys[i]!)
    );
    const rowExpr = guardExpr ? `(${guardExpr}) ? \`${fastRow}\` : \`${slowRow}\`` : `\`${slowRow}\``;
    const body =
      `var len = data.length;` +
      `for (var r = 0; r < len; r++) {` +
      `var o = data[r]; var ${varsDecl}; cb(${rowExpr}, idx++);` +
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
    const nlLit = escapeTemplateText(nl);
    const { varsDecl, guardExpr, fastRow, slowRow } = buildSpecializedRowParts(
      cols,
      tags,
      delim,
      (i) => `o[${i}]`
    );
    const sameLenRow = guardExpr
      ? `(${guardExpr}) ? \`${fastRow}\` : \`${slowRow}\``
      : `\`${slowRow}\``;
    const assignRow = (target: string, prefixNl: boolean) =>
      prefixNl
        ? `if (o.length === ${cols}) { var ${varsDecl}; ${target} += ${
            guardExpr ? `(${guardExpr}) ? \`${nlLit}${fastRow}\` : \`${nlLit}${slowRow}\`` : `\`${nlLit}${slowRow}\``
          }; } else { ${target} += ${JSON.stringify(nl)} + fb(o, delim); }`
        : `if (o.length === ${cols}) { var ${varsDecl}; ${target} = ${sameLenRow}; } else { ${target} = fb(o, delim); }`;

    const body = buildTreeBody(nl, (target, append) =>
      `var o = data[r]; ${assignRow(target, append)}`
    );

    const fn = new Function(
      "data",
      "start",
      "end",
      "hdr",
      "hasHdr",
      "fmt",
      "esc",
      "fb",
      "delim",
      body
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

function joinFlatRows(
  start: number,
  end: number,
  hdr: string,
  hasHeader: boolean,
  nl: string,
  encodeRow: (r: number) => string
): string {
  let r = start;
  let out = hdr;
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

/**
 * Prepares a reusable zero-copy range encoder for time-sliced main-thread or chunked
 * worker encoding without slicing the input array or re-sampling the schema per chunk.
 */
export function createEncodeSession(
  data: readonly unknown[],
  options: ResolvedEncodeOptions,
  serialize: CSVSerializeMap = DEFAULT_SERIALIZE,
  explicitObjectKeys?: readonly string[] | null
): EncodeRangeSession {
  const len = data.length;
  const delim = options.cellDelimiter;
  const nl = options.lineDelimiter;

  if (len === 0) {
    return {
      totalRows: 0,
      lineDelimiter: nl,
      objectKeys: null,
      encodeRange: () => "",
    };
  }

  const headerOpt = options.header;
  const sample = data[0];
  const isArrayMode = Array.isArray(sample);
  const compiledCasts = Array.isArray(options.cast)
    ? compileEncodeCasts(options.cast, serialize)
    : null;

  let objectKeys: string[] | null = null;
  if (!isArrayMode && sample != null && typeof sample === "object") {
    if (explicitObjectKeys != null) {
      objectKeys = explicitObjectKeys.slice();
    } else {
      objectKeys = Array.isArray(headerOpt)
        ? (headerOpt as readonly string[]).slice()
        : Object.keys(sample as Record<string, unknown>);
    }
  }

  let hasHeaderLine = false;
  let hdrLine = "";
  if (headerOpt) {
    const headerFields = Array.isArray(headerOpt)
      ? (headerOpt as readonly string[])
      : (objectKeys ?? []);
    if (headerFields.length > 0 || Array.isArray(headerOpt)) {
      hdrLine = encodeHeaderRow(headerFields, delim);
      hasHeaderLine = true;
    }
  }

  if (isArrayMode) {
    const arrData = data as readonly (readonly unknown[])[];
    const cols = arrData[0]!.length;
    const arrayTreeFn =
      compiledCasts === null && cols > 0 && cols <= JIT_MAX_KEYS
        ? getArrayTreeEncoder(cols, inferArraySchemaTags(arrData, cols), delim, nl)
        : null;

    return {
      totalRows: len,
      lineDelimiter: nl,
      objectKeys: null,
      encodeRange(start: number, end: number, includeHeader: boolean): string {
        if (start >= end) return "";
        const useHdr = includeHeader && hasHeaderLine;
        const hdr = useHdr ? hdrLine : "";
        if (compiledCasts === null) {
          if (arrayTreeFn !== null) {
            return arrayTreeFn(
              arrData,
              start,
              end,
              hdr,
              useHdr,
              formatDecimal,
              escapeQuotes,
              encodeArrayRowDefault,
              delim
            );
          }
          if (!USE_ROPE_CONCAT && end - start > V8_FLATTEN_ROW_THRESHOLD) {
            return joinFlatRows(start, end, hdr, useHdr, nl, (r) =>
              encodeArrayRowDefault(arrData[r]!, delim)
            );
          }
          let out = hdr;
          let r = start;
          if (!useHdr) {
            out = encodeArrayRowDefault(arrData[r++]!, delim);
          }
          while (r < end) {
            const bEnd = r + TREE_BATCH_SIZE < end ? r + TREE_BATCH_SIZE : end;
            let chunk = "";
            for (; r < bEnd; r++) {
              chunk += nl + encodeArrayRowDefault(arrData[r]!, delim);
            }
            out += chunk;
          }
          return out;
        }
        const castLen = compiledCasts.length;
        if (!USE_ROPE_CONCAT && end - start > V8_FLATTEN_ROW_THRESHOLD) {
          return joinFlatRows(start, end, hdr, useHdr, nl, (r) =>
            encodeArrayRowCasts(arrData[r]!, delim, compiledCasts, castLen)
          );
        }
        let out = hdr;
        let r = start;
        if (!useHdr) {
          out = encodeArrayRowCasts(arrData[r++]!, delim, compiledCasts, castLen);
        }
        while (r < end) {
          const bEnd = r + TREE_BATCH_SIZE < end ? r + TREE_BATCH_SIZE : end;
          let chunk = "";
          for (; r < bEnd; r++) {
            chunk += nl + encodeArrayRowCasts(arrData[r]!, delim, compiledCasts, castLen);
          }
          out += chunk;
        }
        return out;
      },
    };
  }

  if (objectKeys !== null) {
    const objData = data as readonly Record<string, unknown>[];
    const kLen = objectKeys.length;
    const objTreeFn =
      compiledCasts === null && kLen > 0 && kLen <= JIT_MAX_KEYS
        ? getObjectTreeEncoder(objectKeys, inferObjectSchemaTags(objData, objectKeys), delim, nl)
        : null;

    return {
      totalRows: len,
      lineDelimiter: nl,
      objectKeys,
      encodeRange(start: number, end: number, includeHeader: boolean): string {
        if (start >= end) return "";
        const useHdr = includeHeader && hasHeaderLine;
        const hdr = useHdr ? hdrLine : "";
        if (kLen === 0) {
          const count = end - start;
          if (useHdr) return hdr + nl.repeat(count);
          return count <= 1 ? "" : nl.repeat(count - 1);
        }
        if (compiledCasts === null) {
          if (objTreeFn !== null) {
            return objTreeFn(objData, start, end, hdr, useHdr, formatDecimal, escapeQuotes);
          }
          if (!USE_ROPE_CONCAT && end - start > V8_FLATTEN_ROW_THRESHOLD) {
            return joinFlatRows(start, end, hdr, useHdr, nl, (r) =>
              encodeObjectRowDefault(objData[r]!, objectKeys!, kLen, delim)
            );
          }
          let out = hdr;
          let r = start;
          if (!useHdr) {
            out = encodeObjectRowDefault(objData[r++]!, objectKeys!, kLen, delim);
          }
          while (r < end) {
            const bEnd = r + TREE_BATCH_SIZE < end ? r + TREE_BATCH_SIZE : end;
            let chunk = "";
            for (; r < bEnd; r++) {
              chunk += nl + encodeObjectRowDefault(objData[r]!, objectKeys!, kLen, delim);
            }
            out += chunk;
          }
          return out;
        }
        const castLen = compiledCasts.length;
        if (!USE_ROPE_CONCAT && end - start > V8_FLATTEN_ROW_THRESHOLD) {
          return joinFlatRows(start, end, hdr, useHdr, nl, (r) =>
            encodeObjectRowCasts(objData[r]!, objectKeys!, kLen, delim, compiledCasts, castLen)
          );
        }
        let out = hdr;
        let r = start;
        if (!useHdr) {
          out = encodeObjectRowCasts(objData[r++]!, objectKeys!, kLen, delim, compiledCasts, castLen);
        }
        while (r < end) {
          const bEnd = r + TREE_BATCH_SIZE < end ? r + TREE_BATCH_SIZE : end;
          let chunk = "";
          for (; r < bEnd; r++) {
            chunk +=
              nl + encodeObjectRowCasts(objData[r]!, objectKeys!, kLen, delim, compiledCasts, castLen);
          }
          out += chunk;
        }
        return out;
      },
    };
  }

  return {
    totalRows: len,
    lineDelimiter: nl,
    objectKeys: null,
    encodeRange(_start: number, _end: number, includeHeader: boolean): string {
      return includeHeader ? hdrLine : "";
    },
  };
}

function inferColumnarSchemaTags(
  cols: readonly (Float64Array | readonly unknown[])[],
  rowCount: number
): string {
  const cLen = cols.length;
  const maxSamples = rowCount >= 2000 ? SCHEMA_SAMPLE_COUNT : MIN_SCHEMA_SAMPLE_COUNT;
  const sampleCount = rowCount < maxSamples ? rowCount : maxSamples;
  const step = sampleCount > 1 ? Math.floor((rowCount - 1) / (sampleCount - 1)) : 1;

  const samples = !jitDisabled && rowCount >= MIN_PROFILE_ROWS ? new Array<unknown>(sampleCount) : null;
  let tags = "";
  for (let c = 0; c < cLen; c++) {
    const col = cols[c]!;
    const typed = col instanceof Float64Array && col.length >= rowCount;
    if (typed) {
      // A proxy around a typed array can intercept element reads during sampling.
      if (samples === null || !ArrayBuffer.isView(col)) {
        tags += "f";
        continue;
      }
    } else if (col.length < rowCount) {
      tags += "x";
      continue;
    }
    let tag = "";
    for (let s = 0; s < sampleCount; s++) {
      const idx = s === sampleCount - 1 ? rowCount - 1 : s * step;
      const v = col[idx];
      if (samples !== null) samples[s] = v;
      const t = typeof v;
      const cur = t === "string" ? "s" : t === "number" ? "n" : t === "boolean" ? "b" : "x";
      if (tag === "") {
        tag = cur;
      } else if (tag !== cur) {
        tag = "x";
        break;
      }
    }
    tags += samples === null ? tag : profileTag(tag, samples, typed);
  }
  return tags;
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
    const nlLit = escapeTemplateText(nl);
    const colDecls = new Array<string>(colsCount);
    for (let i = 0; i < colsCount; i++) {
      colDecls[i] = `c${i} = cols[${i}]`;
    }
    const colsInit = `var ${colDecls.join(", ")};`;

    const { varsDecl, guardExpr, fastRow, slowRow } = buildSpecializedRowParts(
      colsCount,
      tags,
      delim,
      (i) => `c${i}[r]`
    );
    const rowExpr = guardExpr ? `(${guardExpr}) ? \`${fastRow}\` : \`${slowRow}\`` : `\`${fastRow}\``;
    const nlRowExpr = guardExpr
      ? `(${guardExpr}) ? \`${nlLit}${fastRow}\` : \`${nlLit}${slowRow}\``
      : `\`${nlLit}${fastRow}\``;

    const body = buildTreeBody(
      nl,
      (target, append) =>
        `var ${varsDecl}; ${target} ${append ? "+=" : "="} ${append ? nlRowExpr : rowExpr};`,
      colsInit
    );

    const fn = new Function(
      "cols",
      "start",
      "end",
      "hdr",
      "hasHdr",
      "fmt",
      "esc",
      body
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
    return {
      totalRows: 0,
      lineDelimiter: nl,
      objectKeys: keys,
      encodeRange: () => "",
    };
  }

  const headerOpt = options.header;
  const compiledCasts = Array.isArray(options.cast)
    ? compileEncodeCasts(options.cast, serialize)
    : null;

  let hasHeaderLine = false;
  let hdrLine = "";
  if (headerOpt) {
    const headerFields = Array.isArray(headerOpt)
      ? (headerOpt as readonly string[])
      : keys;
    if (headerFields.length > 0 || Array.isArray(headerOpt)) {
      hdrLine = encodeHeaderRow(headerFields, delim);
      hasHeaderLine = true;
    }
  }

  const cLen = columns.length;
  const colTreeFn =
    compiledCasts === null && cLen > 0 && cLen <= JIT_MAX_KEYS
      ? getColumnarTreeEncoder(cLen, inferColumnarSchemaTags(columns, rowCount), delim, nl)
      : null;

  return {
    totalRows: rowCount,
    lineDelimiter: nl,
    objectKeys: keys,
    encodeRange(start: number, end: number, includeHeader: boolean): string {
      if (start >= end) return "";
      const useHdr = includeHeader && hasHeaderLine;
      const hdr = useHdr ? hdrLine : "";
      if (cLen === 0) {
        const count = end - start;
        if (useHdr) return hdr + nl.repeat(count);
        return count <= 1 ? "" : nl.repeat(count - 1);
      }
      if (compiledCasts === null) {
        if (colTreeFn !== null) {
          return colTreeFn(columns, start, end, hdr, useHdr, formatDecimal, escapeQuotes);
        }
        if (!USE_ROPE_CONCAT && end - start > V8_FLATTEN_ROW_THRESHOLD) {
          return joinFlatRows(start, end, hdr, useHdr, nl, (r) =>
            encodeColumnarRowDefault(columns, cLen, r, delim)
          );
        }
        let out = hdr;
        let r = start;
        if (!useHdr) {
          out = encodeColumnarRowDefault(columns, cLen, r++, delim);
        }
        while (r < end) {
          const bEnd = r + TREE_BATCH_SIZE < end ? r + TREE_BATCH_SIZE : end;
          let chunk = "";
          for (; r < bEnd; r++) {
            chunk += nl + encodeColumnarRowDefault(columns, cLen, r, delim);
          }
          out += chunk;
        }
        return out;
      }
      const castLen = compiledCasts.length;
      if (!USE_ROPE_CONCAT && end - start > V8_FLATTEN_ROW_THRESHOLD) {
        return joinFlatRows(start, end, hdr, useHdr, nl, (r) =>
          encodeColumnarRowCasts(columns, cLen, r, delim, compiledCasts, castLen)
        );
      }
      let out = hdr;
      let r = start;
      if (!useHdr) {
        out = encodeColumnarRowCasts(columns, cLen, r++, delim, compiledCasts, castLen);
      }
      while (r < end) {
        const bEnd = r + TREE_BATCH_SIZE < end ? r + TREE_BATCH_SIZE : end;
        let chunk = "";
        for (; r < bEnd; r++) {
          chunk += nl + encodeColumnarRowCasts(columns, cLen, r, delim, compiledCasts, castLen);
        }
        out += chunk;
      }
      return out;
    },
  };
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

export function encodeData(
  data: readonly unknown[] | CSVColumnarEncodeInput,
  options: ResolvedEncodeOptions,
  serialize: CSVSerializeMap,
  callback?: (line: string, index: number) => void
): string | undefined {
  if (!Array.isArray(data)) {
    const { keys, columns, rowCount } = extractColumnarLayout(
      data as CSVColumnarEncodeInput,
      options.header
    );
    if (rowCount === 0) {
      return callback ? undefined : "";
    }
    if (!callback) {
      return createColumnarEncodeSession(columns, keys, rowCount, options, serialize).encodeRange(
        0,
        rowCount,
        true
      );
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
    return callback ? undefined : "";
  }

  if (!callback) {
    return createEncodeSession(data, options, serialize).encodeRange(0, len, true);
  }

  const delim = options.cellDelimiter;
  const headerOpt = options.header;
  const sample = data[0];
  const isArrayMode = Array.isArray(sample);
  const compiledCasts = Array.isArray(options.cast)
    ? compileEncodeCasts(options.cast, serialize)
    : null;

  let objectKeys: string[] | null = null;
  if (!isArrayMode && sample != null && typeof sample === "object") {
    objectKeys = Array.isArray(headerOpt)
      ? (headerOpt as readonly string[]).slice()
      : Object.keys(sample as Record<string, unknown>);
  }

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
        const tags = inferObjectSchemaTags(objData, objectKeys);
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
  return encodeData(data, resolveEncodeOptions(data, options), DEFAULT_SERIALIZE)!;
}
