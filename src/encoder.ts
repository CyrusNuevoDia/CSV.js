import type { CSVSerializeMap, ResolvedEncodeOptions } from "./types";

const QUOTE_REGEX = /"/g;
const JIT_MAX_KEYS = 64;
const JIT_CACHE_MAX = 64;
const TREE_BATCH_SIZE = 64;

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

let jitDisabled = false;
const objectTreeCache = new Map<string, CompiledObjectTreeFn>();
const objectStreamCache = new Map<string, CompiledObjectStreamFn>();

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

function buildObjectRowTemplate(keys: readonly string[], delim: string): {
  varsDecl: string;
  rowTmpl: string;
} {
  const dLit = escapeTemplateText(delim);
  const vars = new Array<string>(keys.length);
  const exprs = new Array<string>(keys.length);
  for (let i = 0; i < keys.length; i++) {
    const kLit = JSON.stringify(keys[i]!)
      .replace(/\u2028/g, "\\u2028")
      .replace(/\u2029/g, "\\u2029");
    const vName = `v${i}`;
    vars[i] = `${vName} = o[${kLit}]`;
    exprs[i] =
      `\${(${vName} == null ? '' : typeof ${vName} === 'string' ? ` +
      `(${vName}.indexOf('"') === -1 ? '"' + ${vName} + '"' : '"' + ${vName}.replace(qr, '""') + '"') : ` +
      `(typeof ${vName} === 'number' || typeof ${vName} === 'boolean') ? ${vName} : esc(String(${vName})))}`;
  }
  return {
    varsDecl: vars.join(", "),
    rowTmpl: exprs.join(dLit),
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
  delim: string,
  nl: string
): CompiledObjectTreeFn | null {
  if (jitDisabled) return null;
  const cacheKey = `${JSON.stringify(keys)}\0${delim.length}:${delim}${nl}`;
  const cached = objectTreeCache.get(cacheKey);
  if (cached !== undefined) return cached;

  try {
    const nlLit = escapeTemplateText(nl);
    const { varsDecl, rowTmpl } = buildObjectRowTemplate(keys, delim);
    const body =
      `var len = data.length, out = hdr, r = 0;` +
      `if (!hasHdr) { var o = data[0]; var ${varsDecl}; out = \`${rowTmpl}\`; r = 1; }` +
      `while (r < len) {` +
      `var end = r + ${TREE_BATCH_SIZE}; if (end > len) end = len;` +
      `var c = "";` +
      `for (; r < end; r++) { var o = data[r]; var ${varsDecl}; c += \`${nlLit}${rowTmpl}\`; }` +
      `out += c;` +
      `}` +
      `return out;`;
    const fn = new Function("data", "hdr", "hasHdr", "qr", "esc", body) as CompiledObjectTreeFn;
    cacheSet(objectTreeCache, cacheKey, fn);
    return fn;
  } catch {
    jitDisabled = true;
    return null;
  }
}

function getObjectStreamEncoder(
  keys: readonly string[],
  delim: string
): CompiledObjectStreamFn | null {
  if (jitDisabled) return null;
  const cacheKey = `${JSON.stringify(keys)}\0${delim}`;
  const cached = objectStreamCache.get(cacheKey);
  if (cached !== undefined) return cached;

  try {
    const { varsDecl, rowTmpl } = buildObjectRowTemplate(keys, delim);
    const body =
      `var len = data.length;` +
      `for (var r = 0; r < len; r++) {` +
      `var o = data[r]; var ${varsDecl}; cb(\`${rowTmpl}\`, idx++);` +
      `}`;
    const fn = new Function("data", "cb", "idx", "qr", "esc", body) as CompiledObjectStreamFn;
    cacheSet(objectStreamCache, cacheKey, fn);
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

export function encodeData(
  data: readonly unknown[],
  options: ResolvedEncodeOptions,
  serialize: CSVSerializeMap,
  callback?: (line: string, index: number) => void
): string | undefined {
  const len = data.length;
  if (len === 0) {
    return callback ? undefined : "";
  }

  const delim = options.cellDelimiter;
  const nl = options.lineDelimiter;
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

  let hasHeaderLine = false;
  let hdrLine = "";
  let lineIdx = 0;

  if (headerOpt) {
    const headerFields = Array.isArray(headerOpt)
      ? (headerOpt as readonly string[])
      : (objectKeys ?? []);
    if (headerFields.length > 0 || Array.isArray(headerOpt)) {
      hdrLine = encodeHeaderRow(headerFields, delim);
      hasHeaderLine = true;
      if (callback) {
        callback(hdrLine, lineIdx++);
      }
    }
  }

  if (isArrayMode) {
    const arrData = data as readonly (readonly unknown[])[];
    if (callback) {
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

    let out = hdrLine;
    let r = 0;
    if (compiledCasts === null) {
      if (!hasHeaderLine) {
        out = encodeArrayRowDefault(arrData[0]!, delim);
        r = 1;
      }
      while (r < len) {
        const end = r + TREE_BATCH_SIZE < len ? r + TREE_BATCH_SIZE : len;
        let chunk = "";
        for (; r < end; r++) {
          chunk += nl + encodeArrayRowDefault(arrData[r]!, delim);
        }
        out += chunk;
      }
    } else {
      const castLen = compiledCasts.length;
      if (!hasHeaderLine) {
        out = encodeArrayRowCasts(arrData[0]!, delim, compiledCasts, castLen);
        r = 1;
      }
      while (r < len) {
        const end = r + TREE_BATCH_SIZE < len ? r + TREE_BATCH_SIZE : len;
        let chunk = "";
        for (; r < end; r++) {
          chunk += nl + encodeArrayRowCasts(arrData[r]!, delim, compiledCasts, castLen);
        }
        out += chunk;
      }
    }
    return out;
  }

  if (objectKeys !== null) {
    const objData = data as readonly Record<string, unknown>[];
    const kLen = objectKeys.length;

    if (kLen === 0) {
      if (callback) {
        for (let r = 0; r < len; r++) {
          callback("", lineIdx++);
        }
        return undefined;
      }
      if (hasHeaderLine) {
        return hdrLine + nl.repeat(len);
      }
      return len <= 1 ? "" : nl.repeat(len - 1);
    }

    if (compiledCasts === null) {
      if (callback) {
        if (kLen <= JIT_MAX_KEYS) {
          const streamFn = getObjectStreamEncoder(objectKeys, delim);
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

      if (kLen <= JIT_MAX_KEYS) {
        const treeFn = getObjectTreeEncoder(objectKeys, delim, nl);
        if (treeFn !== null) {
          return treeFn(objData, hdrLine, hasHeaderLine, QUOTE_REGEX, escapeCSVString);
        }
      }

      let out = hdrLine;
      let r = 0;
      if (!hasHeaderLine) {
        out = encodeObjectRowDefault(objData[0]!, objectKeys, kLen, delim);
        r = 1;
      }
      while (r < len) {
        const end = r + TREE_BATCH_SIZE < len ? r + TREE_BATCH_SIZE : len;
        let chunk = "";
        for (; r < end; r++) {
          chunk += nl + encodeObjectRowDefault(objData[r]!, objectKeys, kLen, delim);
        }
        out += chunk;
      }
      return out;
    }

    const castLen = compiledCasts.length;
    if (callback) {
      for (let r = 0; r < len; r++) {
        callback(
          encodeObjectRowCasts(objData[r]!, objectKeys, kLen, delim, compiledCasts, castLen),
          lineIdx++
        );
      }
      return undefined;
    }

    let out = hdrLine;
    let r = 0;
    if (!hasHeaderLine) {
      out = encodeObjectRowCasts(objData[0]!, objectKeys, kLen, delim, compiledCasts, castLen);
      r = 1;
    }
    while (r < len) {
      const end = r + TREE_BATCH_SIZE < len ? r + TREE_BATCH_SIZE : len;
      let chunk = "";
      for (; r < end; r++) {
        chunk +=
          nl + encodeObjectRowCasts(objData[r]!, objectKeys, kLen, delim, compiledCasts, castLen);
      }
      out += chunk;
    }
    return out;
  }

  return callback ? undefined : hdrLine;
}
