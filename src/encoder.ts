import type { CSVColumnData, CSVSerializeMap, ResolvedEncodeOptions } from "./types";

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
const V8_FLATTEN_ROW_THRESHOLD = 1024;
const SCHEMA_SAMPLE_COUNT = 5;

// JSC (Bun) uses cheap lazy rope strings where batched `+=` is fastest, whereas V8
// (Node/Chrome) accumulates large ConsString trees under `+=` that inflate RSS and GC;
// flattening fixed-size batches via `Array.prototype.join` is both faster and leaner on V8.
const USE_ROPE_CONCAT =
  typeof (globalThis as Record<string, unknown>).Bun !== "undefined";

function escapeCSVString(str: string): string {
  return str.indexOf('"') === -1 ? '"' + str + '"' : '"' + str.replace(QUOTE_REGEX, '""') + '"';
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
  const t = typeof val;
  if (t === "string") {
    const s = val as string;
    return s.indexOf('"') === -1 ? '"' + s + '"' : '"' + s.replace(QUOTE_REGEX, '""') + '"';
  }
  if (t === "number" || t === "boolean") return String(val);
  return escapeCSVString(String(val));
}

function encodeHeaderRow(headers: readonly string[], delim: string): string {
  if (headers.length === 0) return "";
  let line = escapeCSVString(String(headers[0]!));
  for (let i = 1; i < headers.length; i++) {
    line += delim + escapeCSVString(String(headers[i]!));
  }
  return line;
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
  qr: RegExp,
  esc: (s: string) => string
) => string;

type CompiledObjectStreamFn = (
  data: readonly Record<string, unknown>[],
  cb: (line: string, index: number) => void,
  startIdx: number,
  qr: RegExp,
  esc: (s: string) => string
) => void;

type CompiledArrayTreeFn = (
  data: readonly (readonly unknown[])[],
  start: number,
  end: number,
  hdr: string,
  hasHdr: boolean,
  qr: RegExp,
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
  qr: RegExp,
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

function inferObjectSchemaTags(
  data: readonly Record<string, unknown>[],
  keys: readonly string[]
): string {
  const len = data.length;
  const kLen = keys.length;
  const sampleCount = len < SCHEMA_SAMPLE_COUNT ? len : SCHEMA_SAMPLE_COUNT;
  const step = sampleCount > 1 ? Math.floor((len - 1) / (sampleCount - 1)) : 1;

  let tags = "";
  for (let c = 0; c < kLen; c++) {
    const key = keys[c]!;
    let tag = "";
    for (let s = 0; s < sampleCount; s++) {
      const idx = s === sampleCount - 1 ? len - 1 : s * step;
      const v = data[idx]![key];
      const t = typeof v;
      const cur = t === "string" ? "s" : t === "number" ? "n" : t === "boolean" ? "b" : "x";
      if (tag === "") {
        tag = cur;
      } else if (tag !== cur) {
        tag = "x";
        break;
      }
    }
    tags += tag || "x";
  }
  return tags;
}

function inferArraySchemaTags(
  data: readonly (readonly unknown[])[],
  cols: number
): string {
  const len = data.length;
  const sampleCount = len < SCHEMA_SAMPLE_COUNT ? len : SCHEMA_SAMPLE_COUNT;
  const step = sampleCount > 1 ? Math.floor((len - 1) / (sampleCount - 1)) : 1;

  let tags = "";
  for (let c = 0; c < cols; c++) {
    let tag = "";
    for (let s = 0; s < sampleCount; s++) {
      const idx = s === sampleCount - 1 ? len - 1 : s * step;
      const row = data[idx]!;
      if (row.length !== cols) {
        tag = "x";
        break;
      }
      const v = row[c];
      const t = typeof v;
      const cur = t === "string" ? "s" : t === "number" ? "n" : t === "boolean" ? "b" : "x";
      if (tag === "") {
        tag = cur;
      } else if (tag !== cur) {
        tag = "x";
        break;
      }
    }
    tags += tag || "x";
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

  for (let i = 0; i < count; i++) {
    const v = `v${i}`;
    vars[i] = `${v} = ${getVarExpr(i)}`;
    const tag = tags.charCodeAt(i);
    const genericCell =
      `(${v} == null ? '' : typeof ${v} === 'string' ? ` +
      `(${v}.indexOf('"') === -1 ? '"' + ${v} + '"' : '"' + ${v}.replace(qr, '""') + '"') : ` +
      `(typeof ${v} === 'number' || typeof ${v} === 'boolean') ? ${v} : esc(String(${v})))`;

    if (tag === 102 /* 'f' - guaranteed Float64Array */) {
      fastExprs[i] = `\${${v}}`;
    } else if (tag === 115 /* 's' */) {
      guards.push(`typeof ${v} === 'string' && ${v}.indexOf('"') === -1`);
      fastExprs[i] = `"\${${v}}"`;
    } else if (tag === 110 /* 'n' */) {
      guards.push(`typeof ${v} === 'number'`);
      fastExprs[i] = `\${${v}}`;
    } else if (tag === 98 /* 'b' */) {
      guards.push(`typeof ${v} === 'boolean'`);
      fastExprs[i] = `\${${v}}`;
    } else {
      fastExprs[i] = `\${${genericCell}}`;
    }
    slowExprs[i] = `\${${genericCell}}`;
  }

  return {
    varsDecl: vars.join(", "),
    guardExpr: guards.length > 0 ? guards.join(" && ") : null,
    fastRow: fastExprs.join(dLit),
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

    const body = USE_ROPE_CONCAT
      ? `var out = hdr, r = start;` +
        `if (!hasHdr) { var o = data[r++]; var ${varsDecl}; out = ${rowExpr}; }` +
        `while (r < end) {` +
        `var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `var c = "";` +
        `for (; r < bEnd; r++) { var o = data[r]; var ${varsDecl}; c += ${nlRowExpr}; }` +
        `out += c;` +
        `}` +
        `return out;`
      : `var count = end - start, nlStr = ${JSON.stringify(nl)};` +
        `if (count <= ${V8_FLATTEN_ROW_THRESHOLD}) {` +
        `  var out = hdr, r = start;` +
        `  if (!hasHdr) { var o = data[r++]; var ${varsDecl}; out = ${rowExpr}; }` +
        `  while (r < end) {` +
        `    var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `    var c = "";` +
        `    for (; r < bEnd; r++) { var o = data[r]; var ${varsDecl}; c += ${nlRowExpr}; }` +
        `    out += c;` +
        `  }` +
        `  return out;` +
        `}` +
        `var chunks = hasHdr ? [hdr] : [], buf = new Array(${TREE_BATCH_SIZE}), r = start;` +
        `while (r < end) {` +
        `  var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `  var n = bEnd - r;` +
        `  if (n === ${TREE_BATCH_SIZE}) {` +
        `    for (var i = 0; i < ${TREE_BATCH_SIZE}; i++, r++) { var o = data[r]; var ${varsDecl}; buf[i] = ${rowExpr}; }` +
        `    chunks.push(buf.join(nlStr));` +
        `  } else {` +
        `    var tail = new Array(n);` +
        `    for (var i = 0; i < n; i++, r++) { var o = data[r]; var ${varsDecl}; tail[i] = ${rowExpr}; }` +
        `    chunks.push(tail.join(nlStr));` +
        `  }` +
        `}` +
        `return chunks.join(nlStr);`;

    const fn = new Function(
      "data",
      "start",
      "end",
      "hdr",
      "hasHdr",
      "qr",
      "esc",
      body
    ) as CompiledObjectTreeFn;
    cacheSet(objectTreeCache, cacheKey, fn);
    return fn;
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
    const fn = new Function("data", "cb", "idx", "qr", "esc", body) as CompiledObjectStreamFn;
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

    const body = USE_ROPE_CONCAT
      ? `var out = hdr, r = start;` +
        `if (!hasHdr) { var o = data[r++]; ${assignRow("out", false)} }` +
        `while (r < end) {` +
        `var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `var c = "";` +
        `for (; r < bEnd; r++) { var o = data[r]; ${assignRow("c", true)} }` +
        `out += c;` +
        `}` +
        `return out;`
      : `var count = end - start, nlStr = ${JSON.stringify(nl)};` +
        `if (count <= ${V8_FLATTEN_ROW_THRESHOLD}) {` +
        `  var out = hdr, r = start;` +
        `  if (!hasHdr) { var o = data[r++]; ${assignRow("out", false)} }` +
        `  while (r < end) {` +
        `    var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `    var c = "";` +
        `    for (; r < bEnd; r++) { var o = data[r]; ${assignRow("c", true)} }` +
        `    out += c;` +
        `  }` +
        `  return out;` +
        `}` +
        `var chunks = hasHdr ? [hdr] : [], buf = new Array(${TREE_BATCH_SIZE}), r = start;` +
        `while (r < end) {` +
        `  var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `  var n = bEnd - r;` +
        `  if (n === ${TREE_BATCH_SIZE}) {` +
        `    for (var i = 0; i < ${TREE_BATCH_SIZE}; i++, r++) { var o = data[r]; var rowStr; ${assignRow("rowStr", false)} buf[i] = rowStr; }` +
        `    chunks.push(buf.join(nlStr));` +
        `  } else {` +
        `    var tail = new Array(n);` +
        `    for (var i = 0; i < n; i++, r++) { var o = data[r]; var rowStr; ${assignRow("rowStr", false)} tail[i] = rowStr; }` +
        `    chunks.push(tail.join(nlStr));` +
        `  }` +
        `}` +
        `return chunks.join(nlStr);`;

    const fn = new Function(
      "data",
      "start",
      "end",
      "hdr",
      "hasHdr",
      "qr",
      "esc",
      "fb",
      "delim",
      body
    ) as CompiledArrayTreeFn;
    cacheSet(arrayTreeCache, cacheKey, fn);
    return fn;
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
              QUOTE_REGEX,
              escapeCSVString,
              encodeArrayRowDefault,
              delim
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
            return objTreeFn(objData, start, end, hdr, useHdr, QUOTE_REGEX, escapeCSVString);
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
  const sampleCount = rowCount < SCHEMA_SAMPLE_COUNT ? rowCount : SCHEMA_SAMPLE_COUNT;
  const step = sampleCount > 1 ? Math.floor((rowCount - 1) / (sampleCount - 1)) : 1;

  let tags = "";
  for (let c = 0; c < cLen; c++) {
    const col = cols[c]!;
    if (col instanceof Float64Array && col.length >= rowCount) {
      tags += "f";
      continue;
    }
    if (col.length < rowCount) {
      tags += "x";
      continue;
    }
    let tag = "";
    for (let s = 0; s < sampleCount; s++) {
      const idx = s === sampleCount - 1 ? rowCount - 1 : s * step;
      const v = col[idx];
      const t = typeof v;
      const cur = t === "string" ? "s" : t === "number" ? "n" : t === "boolean" ? "b" : "x";
      if (tag === "") {
        tag = cur;
      } else if (tag !== cur) {
        tag = "x";
        break;
      }
    }
    tags += tag || "x";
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

    const body = USE_ROPE_CONCAT
      ? `${colsInit} var out = hdr, r = start;` +
        `if (!hasHdr) { var ${varsDecl}; out = ${rowExpr}; r++; }` +
        `while (r < end) {` +
        `var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `var c = "";` +
        `for (; r < bEnd; r++) { var ${varsDecl}; c += ${nlRowExpr}; }` +
        `out += c;` +
        `}` +
        `return out;`
      : `${colsInit} var count = end - start, nlStr = ${JSON.stringify(nl)};` +
        `if (count <= ${V8_FLATTEN_ROW_THRESHOLD}) {` +
        `  var out = hdr, r = start;` +
        `  if (!hasHdr) { var ${varsDecl}; out = ${rowExpr}; r++; }` +
        `  while (r < end) {` +
        `    var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `    var c = "";` +
        `    for (; r < bEnd; r++) { var ${varsDecl}; c += ${nlRowExpr}; }` +
        `    out += c;` +
        `  }` +
        `  return out;` +
        `}` +
        `var chunks = hasHdr ? [hdr] : [], buf = new Array(${TREE_BATCH_SIZE}), r = start;` +
        `while (r < end) {` +
        `  var bEnd = r + ${TREE_BATCH_SIZE}; if (bEnd > end) bEnd = end;` +
        `  var n = bEnd - r;` +
        `  if (n === ${TREE_BATCH_SIZE}) {` +
        `    for (var i = 0; i < ${TREE_BATCH_SIZE}; i++, r++) { var ${varsDecl}; buf[i] = ${rowExpr}; }` +
        `    chunks.push(buf.join(nlStr));` +
        `  } else {` +
        `    var tail = new Array(n);` +
        `    for (var i = 0; i < n; i++, r++) { var ${varsDecl}; tail[i] = ${rowExpr}; }` +
        `    chunks.push(tail.join(nlStr));` +
        `  }` +
        `}` +
        `return chunks.join(nlStr);`;

    const fn = new Function(
      "cols",
      "start",
      "end",
      "hdr",
      "hasHdr",
      "qr",
      "esc",
      body
    ) as CompiledColumnarTreeFn;
    cacheSet(columnarTreeCache, cacheKey, fn);
    return fn;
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
          return colTreeFn(columns, start, end, hdr, useHdr, QUOTE_REGEX, escapeCSVString);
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
          streamFn(objData, callback, lineIdx, QUOTE_REGEX, escapeCSVString);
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
