import { COL_BOOL, COL_NUM } from "./cast";

export type ObjectRowBuilder = (values: readonly unknown[]) => Record<string, unknown>;

/**
 * Batch reader for WASM unquoted raw ASCII chunks.
 * Updates cursor[0] = k, cursor[1] = localCellStart, cursor[2] = rowIndex.
 */
export type WASMUnquotedRawChunkReader = (
  chunkStr: string,
  bytes: Uint8Array,
  chunkStart: number,
  totalLen: number,
  tapeU32: Uint32Array,
  eventCount: number,
  cursor: Int32Array,
  out: unknown[] | null,
  callback: ((row: unknown, index: number) => void) | undefined
) => void;

export type WASMUnquotedCastRowReader = (
  chunkStr: string | null,
  bytes: Uint8Array,
  chunkStart: number,
  tapeU32: Uint32Array,
  k: number,
  startPos: number,
  parseNum: (bytes: Uint8Array, start: number, end: number) => number | undefined,
  parseBool: (bytes: Uint8Array, start: number, end: number) => boolean | undefined,
  castLead: Uint8Array
) => Record<string, unknown> | null;

export type StringUnquotedRawRowReader = (
  text: string,
  delim: string,
  pos: number,
  lineEnd: number
) => Record<string, unknown> | null;

export type StringUnquotedCastRowReader = (
  text: string,
  delim: string,
  pos: number,
  lineEnd: number,
  parseNum: (str: string, start: number, end: number) => number | undefined,
  parseBool: (str: string, start: number, end: number) => boolean | undefined,
  castLead: Uint8Array
) => Record<string, unknown> | null;

let cachedCanUseJIT: boolean | null = null;

function canUseJIT(): boolean {
  if (cachedCanUseJIT !== null) return cachedCanUseJIT;
  try {
    const probe = new Function("return 1") as () => number;
    cachedCanUseJIT = probe() === 1;
  } catch {
    cachedCanUseJIT = false;
  }
  return cachedCanUseJIT;
}

function hasProtoHeader(headers: readonly string[]): boolean {
  for (let i = 0, len = headers.length; i < len; i++) {
    if (headers[i] === "__proto__") return true;
  }
  return false;
}

const CACHE_LIMIT = 64;
const rowBuilderCache = new Map<string, ObjectRowBuilder>();
const wasmRawChunkCache = new Map<string, WASMUnquotedRawChunkReader>();
const wasmCastRowCache = new Map<string, WASMUnquotedCastRowReader>();
const strRawRowCache = new Map<string, StringUnquotedRawRowReader>();
const strCastRowCache = new Map<string, StringUnquotedCastRowReader>();

function cachePut<T>(map: Map<string, T>, key: string, val: T): void {
  if (map.size >= CACHE_LIMIT) {
    map.clear();
  }
  map.set(key, val);
}

function headerCacheKey(headers: readonly string[]): string {
  return headers.join("\u0000");
}

function kindsCacheKey(headers: readonly string[], colKinds: Int32Array): string {
  let k = headers.join("\u0000") + "\u0001";
  const len = headers.length;
  for (let i = 0; i < len; i++) {
    k += i < colKinds.length ? colKinds[i]! : 0;
  }
  return k;
}

/**
 * Builds a monomorphic object constructor for a fixed header list.
 * Guards against __proto__ pollution and CSP Function() restrictions.
 */
export function createObjectRowBuilder(headers: readonly string[]): ObjectRowBuilder {
  const len = headers.length;
  const hasProto = hasProtoHeader(headers);

  if (hasProto) {
    const keys = headers.slice();
    return (values: readonly unknown[]) => {
      const obj: Record<string, unknown> = {};
      for (let i = 0; i < len; i++) {
        const key = keys[i]!;
        const val = values[i];
        if (key === "__proto__") {
          Object.defineProperty(obj, "__proto__", {
            value: val,
            enumerable: true,
            writable: true,
            configurable: true,
          });
        } else {
          obj[key] = val;
        }
      }
      return obj;
    };
  }

  if (len > 0 && len <= 128 && canUseJIT()) {
    const key = headerCacheKey(headers);
    const cached = rowBuilderCache.get(key);
    if (cached !== undefined) return cached;

    const props = new Array<string>(len);
    for (let i = 0; i < len; i++) {
      props[i] = `${JSON.stringify(headers[i]!)}:v[${i}]`;
    }
    try {
      const fn = new Function("v", `return {${props.join(",")}};`) as ObjectRowBuilder;
      cachePut(rowBuilderCache, key, fn);
      return fn;
    } catch {
      // Fall through to pure-JS builder
    }
  }

  const keys = headers.slice();
  return (values: readonly unknown[]) => {
    const obj: Record<string, unknown> = {};
    for (let i = 0; i < len; i++) {
      obj[keys[i]!] = values[i];
    }
    return obj;
  };
}

/**
 * Compiles an unrolled whole-chunk batch reader directly from WASM structural tapeU32
 * and decoded ASCII chunkStr into monomorphic row objects (zero scratch array, 1 call/chunk).
 */
export function createWASMUnquotedRawChunkReader(
  headers: readonly string[]
): WASMUnquotedRawChunkReader | null {
  const len = headers.length;
  if (len === 0 || len > 128 || hasProtoHeader(headers) || !canUseJIT()) {
    return null;
  }

  const key = headerCacheKey(headers);
  const cached = wasmRawChunkCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${len};`);
  lines.push("while(k<=lim){");
  for (let i = 0; i < len; i++) {
    lines.push(`const e${i}=t[k+${i}];`);
    if (i < len - 1) {
      lines.push(`if((e${i}&3)!==0)break;`);
    } else {
      lines.push(`const lk=e${i}&3;if(lk===0||lk===3)break;`);
    }
    lines.push(`const p${i + 1}=e${i}>>>2;`);
  }
  if (len === 1) {
    lines.push("if(p1===p0)break;");
  }

  const props = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    const startExpr = i === 0 ? "p0" : `p${i}+1`;
    const endExpr = `p${i + 1}`;
    props[i] = `${JSON.stringify(headers[i]!)}:${startExpr}===${endExpr}?"":s.slice(${startExpr},${endExpr})`;
  }
  lines.push(`const obj={${props.join(",")}};`);
  lines.push("if(out!==null)out.push(obj);else cb(obj,ri++);");
  lines.push(
    `if(lk===2&&cs+p${len}+1<tl&&b[cs+p${len}+1]===10){if(k+${len}<ec){k+=${len + 1};p0=p${len}+2;continue;}k+=${len};p0=p${len}+2;cur[3]=cs+p${len}+1;break;}`
  );
  lines.push(`k+=${len};p0=p${len}+1;`);
  lines.push("}");
  lines.push("cur[0]=k;cur[1]=p0;cur[2]=ri;");

  try {
    const fn = new Function(
      "s",
      "b",
      "cs",
      "tl",
      "t",
      "ec",
      "cur",
      "out",
      "cb",
      lines.join("")
    ) as WASMUnquotedRawChunkReader;
    cachePut(wasmRawChunkCache, key, fn);
    return fn;
  } catch {
    return null;
  }
}

/**
 * Compiles a column-kind-specialized whole-row reader directly from WASM tapeU32
 * and raw bytes/chunkStr into a monomorphic row object (zero scratch array).
 */
export function createWASMUnquotedCastRowReader(
  headers: readonly string[],
  colKinds: Int32Array
): WASMUnquotedCastRowReader | null {
  const len = headers.length;
  if (len === 0 || len > 128 || hasProtoHeader(headers) || !canUseJIT()) {
    return null;
  }

  const key = kindsCacheKey(headers, colKinds);
  const cached = wasmCastRowCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  for (let i = 0; i < len; i++) {
    lines.push(`const e${i}=t[k+${i}];`);
    if (i < len - 1) {
      lines.push(`if((e${i}&3)!==0)return null;`);
    } else {
      lines.push(`if((e${i}&3)===0)return null;`);
    }
    lines.push(`const p${i + 1}=e${i}>>>2;`);
  }
  if (len === 1) {
    lines.push("if(p1===p0)return null;");
  }

  const props = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    const a = `a${i}`;
    const e = `p${i + 1}`;
    const v = `v${i}`;
    lines.push(`const ${a}=${i === 0 ? "p0" : `p${i}+1`};let ${v};`);
    const ck = i < colKinds.length ? colKinds[i]! : 0;
    if (ck === COL_NUM) {
      lines.push(
        `if(${a}===${e})${v}="";else{${v}=pn(b,cs+${a},cs+${e});if(${v}===undefined){${v}=pb(b,cs+${a},cs+${e});if(${v}===undefined){if(s===null)return null;${v}=s.slice(${a},${e});}}}`
      );
    } else if (ck === COL_BOOL) {
      lines.push(
        `if(${a}===${e})${v}="";else{${v}=pb(b,cs+${a},cs+${e});if(${v}===undefined){${v}=pn(b,cs+${a},cs+${e});if(${v}===undefined){if(s===null)return null;${v}=s.slice(${a},${e});}}}`
      );
    } else {
      lines.push(
        `if(${a}===${e})${v}="";else{const f=b[cs+${a}];const ld=f<128?cl[f]:0;if(ld===0){if(s===null)return null;${v}=s.slice(${a},${e});}else if(ld===1){${v}=pn(b,cs+${a},cs+${e});if(${v}===undefined){if(s===null)return null;${v}=s.slice(${a},${e});}}else{${v}=pb(b,cs+${a},cs+${e});if(${v}===undefined){if(s===null)return null;${v}=s.slice(${a},${e});}}}`
      );
    }
    props[i] = `${JSON.stringify(headers[i]!)}:${v}`;
  }
  lines.push(`return {${props.join(",")}};`);

  try {
    const fn = new Function(
      "s",
      "b",
      "cs",
      "t",
      "k",
      "p0",
      "pn",
      "pb",
      "cl",
      lines.join("")
    ) as WASMUnquotedCastRowReader;
    cachePut(wasmCastRowCache, key, fn);
    return fn;
  } catch {
    return null;
  }
}

/**
 * Compiles an unrolled whole-row reader for unquoted string lines using indexOf.
 * Returns null on jagged short rows so the caller can fall back safely.
 */
export function createStringUnquotedRawRowReader(
  headers: readonly string[]
): StringUnquotedRawRowReader | null {
  const len = headers.length;
  if (len === 0 || len > 128 || hasProtoHeader(headers) || !canUseJIT()) {
    return null;
  }

  const key = headerCacheKey(headers);
  const cached = strRawRowCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  for (let i = 0; i < len - 1; i++) {
    const startExpr = i === 0 ? "p0" : `p${i}+1`;
    lines.push(`const p${i + 1}=s.indexOf(d,${startExpr});`);
    lines.push(`if(p${i + 1}===-1||p${i + 1}>=le)return null;`);
  }
  const lastStart = len === 1 ? "p0" : `p${len - 1}+1`;
  lines.push(`let p${len}=s.indexOf(d,${lastStart});if(p${len}===-1||p${len}>le)p${len}=le;`);

  const props = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    const startExpr = i === 0 ? "p0" : `p${i}+1`;
    const endExpr = `p${i + 1}`;
    props[i] = `${JSON.stringify(headers[i]!)}:${startExpr}===${endExpr}?"":s.slice(${startExpr},${endExpr})`;
  }
  lines.push(`return {${props.join(",")}};`);

  try {
    const fn = new Function("s", "d", "p0", "le", lines.join("")) as StringUnquotedRawRowReader;
    cachePut(strRawRowCache, key, fn);
    return fn;
  } catch {
    return null;
  }
}

/**
 * Compiles a column-kind-specialized whole-row reader for unquoted string lines.
 */
export function createStringUnquotedCastRowReader(
  headers: readonly string[],
  colKinds: Int32Array
): StringUnquotedCastRowReader | null {
  const len = headers.length;
  if (len === 0 || len > 128 || hasProtoHeader(headers) || !canUseJIT()) {
    return null;
  }

  const key = kindsCacheKey(headers, colKinds);
  const cached = strCastRowCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  for (let i = 0; i < len - 1; i++) {
    const startExpr = i === 0 ? "p0" : `p${i}+1`;
    lines.push(`const p${i + 1}=s.indexOf(d,${startExpr});`);
    lines.push(`if(p${i + 1}===-1||p${i + 1}>=le)return null;`);
  }
  const lastStart = len === 1 ? "p0" : `p${len - 1}+1`;
  lines.push(`let p${len}=s.indexOf(d,${lastStart});if(p${len}===-1||p${len}>le)p${len}=le;`);

  const props = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    const a = `a${i}`;
    const e = `p${i + 1}`;
    const v = `v${i}`;
    lines.push(`const ${a}=${i === 0 ? "p0" : `p${i}+1`};let ${v};`);
    const ck = i < colKinds.length ? colKinds[i]! : 0;
    if (ck === COL_NUM) {
      lines.push(
        `if(${a}===${e})${v}="";else{${v}=pn(s,${a},${e});if(${v}===undefined){${v}=pb(s,${a},${e});if(${v}===undefined)${v}=s.slice(${a},${e});}}`
      );
    } else if (ck === COL_BOOL) {
      lines.push(
        `if(${a}===${e})${v}="";else{${v}=pb(s,${a},${e});if(${v}===undefined){${v}=pn(s,${a},${e});if(${v}===undefined)${v}=s.slice(${a},${e});}}`
      );
    } else {
      lines.push(
        `if(${a}===${e})${v}="";else{const f=s.charCodeAt(${a});const ld=f<128?cl[f]:0;if(ld===0)${v}=s.slice(${a},${e});else if(ld===1){${v}=pn(s,${a},${e});if(${v}===undefined)${v}=s.slice(${a},${e});}else{${v}=pb(s,${a},${e});if(${v}===undefined)${v}=s.slice(${a},${e});}}`
      );
    }
    props[i] = `${JSON.stringify(headers[i]!)}:${v}`;
  }
  lines.push(`return {${props.join(",")}};`);

  try {
    const fn = new Function(
      "s",
      "d",
      "p0",
      "le",
      "pn",
      "pb",
      "cl",
      lines.join("")
    ) as StringUnquotedCastRowReader;
    cachePut(strCastRowCache, key, fn);
    return fn;
  } catch {
    return null;
  }
}
