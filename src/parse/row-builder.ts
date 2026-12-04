import { COL_BOOL, COL_NUM } from "./cast";

// On JSC (Bun), String.prototype.substring with known non-negative bounds beats .slice;
// on V8 (Node), .slice avoids substring's start > end swap check.
const STR_SLICE = typeof (globalThis as Record<string, unknown>).Bun !== "undefined" ? "substring" : "slice";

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
  cursor: number[] | Int32Array,
  out: unknown[] | null,
  callback: ((row: unknown, index: number) => void) | undefined,
  findQuote?: (t: Uint32Array, k: number, end: number) => number,
  nonAsciiMap?: Uint8Array,
  decodeUTF8Field?: (b: Uint8Array, start: number, end: number) => string
) => void;

export type WASMColumnarChunkReader = (
  chunkStr: string | null,
  bytes: Uint8Array,
  chunkStart: number,
  totalLen: number,
  tapeU32: Uint32Array,
  eventCount: number,
  cursor: number[] | Int32Array,
  arrCols: (unknown[] | null)[],
  f64Cols: (Float64Array | null)[],
  parseNum: (bytes: Uint8Array, start: number, end: number) => number | undefined,
  parseBool: (bytes: Uint8Array, start: number, end: number) => boolean | undefined,
  castLead: Uint8Array,
  pow10: Float64Array,
  castLeadCell: (b: Uint8Array, s: string, cs: number, st: number, en: number) => unknown,
  growF64: (fc: (Float64Array | null)[], j: number, need: number) => Float64Array,
  growArr: (ac: (unknown[] | null)[], j: number, need: number) => unknown[],
  findQuote: (t: Uint32Array, k: number, end: number) => number
) => void;

export interface CompiledWASMColumnarReader {
  fn: WASMColumnarChunkReader;
  needsStr: boolean;
}

export type WASMRowCastChunkReader = (
  chunkStr: string | null,
  bytes: Uint8Array,
  chunkStart: number,
  totalLen: number,
  tapeU32: Uint32Array,
  eventCount: number,
  cursor: number[] | Int32Array,
  out: unknown[] | null,
  callback: ((row: unknown, index: number) => void) | undefined,
  parseNum: (bytes: Uint8Array, start: number, end: number) => number | undefined,
  parseBool: (bytes: Uint8Array, start: number, end: number) => boolean | undefined,
  castLead: Uint8Array,
  pow10: Float64Array,
  castLeadCell: (b: Uint8Array, s: string, cs: number, st: number, en: number, na?: Uint8Array, du?: (b: Uint8Array, start: number, end: number) => string) => unknown,
  findQuote?: (t: Uint32Array, k: number, end: number) => number,
  nonAsciiMap?: Uint8Array,
  decodeUTF8Field?: (b: Uint8Array, start: number, end: number) => string
) => void;

export function findNextQuoteEvent(t: Uint32Array, k: number, end: number): number {
  for (; k < end; k++) {
    if ((t[k]! & 3) === 3) return k;
  }
  return -1;
}

export interface CompiledWASMRowChunkReader {
  fn: WASMRowCastChunkReader;
  needsStr: boolean;
}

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
const wasmQuotedRawChunkCache = new Map<string, WASMUnquotedRawChunkReader>();
const wasmQuotedCastChunkCache = new Map<string, CompiledWASMRowChunkReader>();
const wasmProjRowChunkCache = new Map<string, CompiledWASMRowChunkReader>();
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

export type StringUnquotedRawChunkReader = (
  text: string,
  delim: string,
  cur: number[],
  out: unknown[] | null,
  callback: ((row: unknown, index: number) => void) | undefined
) => void;

export type StringUnquotedCastChunkReader = (
  text: string,
  delim: string,
  cur: number[],
  out: unknown[] | null,
  callback: ((row: unknown, index: number) => void) | undefined,
  parseNum: (str: string, start: number, end: number) => number | undefined,
  parseBool: (str: string, start: number, end: number) => boolean | undefined,
  castLead: Uint8Array,
  pow10: Float64Array
) => void;

const wasmCastChunkCache = new Map<string, CompiledWASMRowChunkReader>();
const strRawRowCache = new Map<string, StringUnquotedRawRowReader>();
const strCastRowCache = new Map<string, StringUnquotedCastRowReader>();
const strRawChunkCache = new Map<string, StringUnquotedRawChunkReader>();
const strCastChunkCache = new Map<string, StringUnquotedCastChunkReader>();
const wasmColChunkCache = new Map<string, CompiledWASMColumnarReader>();

function cachePut<K, T>(map: Map<K, T>, key: K, val: T): void {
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

function rowCastCacheKey(shape: readonly string[] | number, colKinds: Int32Array): string {
  return typeof shape === "number"
    ? `array:${shape}:${colKinds.subarray(0, shape).join(",")}`
    : `object:${kindsCacheKey(shape, colKinds)}`;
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
  headers: readonly string[],
  materialized: boolean = true
): WASMUnquotedRawChunkReader | null {
  const len = headers.length;
  if (len === 0 || len > 128 || hasProtoHeader(headers) || !canUseJIT()) {
    return null;
  }

  const key = (materialized ? "c:" : "e:") + headerCacheKey(headers);
  const cached = wasmRawChunkCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${len};`);
  if (materialized) {
    lines.push(`let oi=out.length;{const maxR=((ec-k)/${len})|0;if(maxR>0)out.length=oi+maxR;}`);
  }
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
    props[i] = `${JSON.stringify(headers[i]!)}:s.${STR_SLICE}(${startExpr},${endExpr})`;
  }
  lines.push(`const obj={${props.join(",")}};`);
  lines.push(materialized ? "out[oi++]=obj;" : "cb(obj,ri++);");
  emitUnquotedRowAdvance(lines, len);
  if (materialized) {
    lines.push("out.length=oi;");
  }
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

function emitInlineNumParse(
  v: string,
  stExpr: string,
  enExpr: string,
  onFail: string
): string {
  // Inline unsigned finite decimals cleanly to keep multi-column FTL bytecode compact;
  // negative numbers, leading '+', exponents, and >15-digit inputs fall back to `pn`.
  return `{let _p=cs+(${stExpr});const _pe=cs+(${enExpr});let _c=b[_p]-48;if(_c>=0&&_c<=9){const _ns=_p;let _acc=_c,_dot=0;for(_p++;_p<_pe;_p++){_c=b[_p];const _dg=_c-48;if(_dg>=0&&_dg<=9)_acc=_acc*10+_dg;else if(_c===46&&!_dot)_dot=_p+1;else{_dot=-1;break;}}if(_dot>=0&&_pe-_ns<=(_dot?16:15))${v}=_dot&&_pe>_dot?_acc/pw[_pe-_dot]:_acc;}if(${v}===undefined){${v}=pn(b,cs+(${stExpr}),cs+(${enExpr}));if(${v}===undefined){${onFail}}}}`;
}

function emitInlineByteCast(
  lines: string[],
  v: string,
  ck: number,
  stExpr: string,
  enExpr: string,
  quotedVar: string | null,
  hasStr: boolean,
  inlineNum: boolean = true,
  utf8: boolean = false
): void {
  const utf8StrExpr = `(((${enExpr})-(${stExpr})<=64&&(na[(${stExpr})>>>6]|na[((${enExpr})-1)>>>6])===0)?s.${STR_SLICE}(${stExpr},${enExpr}):du(b,cs+(${stExpr}),cs+(${enExpr})))`;
  const sliceFallback = utf8
    ? (hasStr ? `${v}=${utf8StrExpr};` : `${v}=du(b,cs+(${stExpr}),cs+(${enExpr}));`)
    : (hasStr ? `${v}=s.${STR_SLICE}(${stExpr},${enExpr});` : `if(s===null)break;${v}=s.${STR_SLICE}(${stExpr},${enExpr});`);
  const prefix =
    quotedVar !== null
      ? `if(${stExpr}===${enExpr})${v}="";else if(${quotedVar}===1){${sliceFallback}}else`
      : `if(${stExpr}===${enExpr})${v}="";else`;

  if (ck === COL_NUM) {
    if (inlineNum) {
      lines.push(
        `${prefix}${emitInlineNumParse(v, stExpr, enExpr, `${v}=pb(b,cs+(${stExpr}),cs+(${enExpr}));if(${v}===undefined){${sliceFallback}}`)}`
      );
    } else {
      lines.push(
        `${prefix}{${v}=pn(b,cs+(${stExpr}),cs+(${enExpr}));if(${v}===undefined){${v}=pb(b,cs+(${stExpr}),cs+(${enExpr}));if(${v}===undefined){${sliceFallback}}}}`
      );
    }
  } else if (ck === COL_BOOL) {
    lines.push(
      `${prefix}{${v}=pb(b,cs+(${stExpr}),cs+(${enExpr}));if(${v}===undefined){${v}=pn(b,cs+(${stExpr}),cs+(${enExpr}));if(${v}===undefined){${sliceFallback}}}}`
    );
  } else if (utf8) {
    lines.push(
      `${prefix}{${v}=cl[b[cs+(${stExpr})]]!==0?lc(b,s,cs,${stExpr},${enExpr},na,du):${utf8StrExpr};}`
    );
  } else {
    lines.push(
      `${prefix}{${v}=cl[b[cs+(${stExpr})]]!==0?lc(b,s,cs,${stExpr},${enExpr}):s.${STR_SLICE}(${stExpr},${enExpr});}`
    );
  }
}

/**
 * Compiles a column-kind-specialized whole-chunk batch reader directly from WASM
 * tapeU32 and raw bytes/chunkStr into monomorphic row objects or arrays.
 */
export function createWASMUnquotedCastChunkReader(
  shape: readonly string[] | number,
  colKinds: Int32Array,
  materialized: boolean
): CompiledWASMRowChunkReader | null {
  const len = typeof shape === "number" ? shape : shape.length;
  if (len === 0 || len > 128 || (typeof shape !== "number" && hasProtoHeader(shape)) || !canUseJIT()) {
    return null;
  }

  const key = (materialized ? "collect:" : "emit:") + rowCastCacheKey(shape, colKinds);
  const cached = wasmCastChunkCache.get(key);
  if (cached !== undefined) return cached;

  let needsStr = false;
  let numCols = 0;
  for (let i = 0; i < len; i++) {
    const ck = i < colKinds.length ? colKinds[i]! : 0;
    if (ck === COL_NUM) numCols++;
    else if (ck !== COL_BOOL) needsStr = true;
  }
  const inlineNum = numCols <= 8;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${len};`);
  if (materialized) {
    lines.push(`let oi=out.length;{const maxR=((ec-k)/${len})|0;if(maxR>0)out.length=oi+maxR;}`);
  }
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
    const a = `a${i}`;
    const e = `p${i + 1}`;
    const v = `v${i}`;
    lines.push(`const ${a}=${i === 0 ? "p0" : `p${i}+1`};let ${v};`);
    const ck = i < colKinds.length ? colKinds[i]! : 0;
    emitInlineByteCast(lines, v, ck, a, e, null, needsStr, inlineNum);
    props[i] = v;
  }
  lines.push(`const row=${rowLiteral(shape, props)};`);
  lines.push(materialized ? "out[oi++]=row;" : "cb(row,ri++);");
  emitUnquotedRowAdvance(lines, len);
  if (materialized) {
    lines.push("out.length=oi;");
  }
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
      "pn",
      "pb",
      "cl",
      "pw",
      "lc",
      lines.join("")
    ) as WASMRowCastChunkReader;
    const entry: CompiledWASMRowChunkReader = { fn, needsStr };
    cachePut(wasmCastChunkCache, key, entry);
    return entry;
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
    props[i] = `${JSON.stringify(headers[i]!)}:${startExpr}===${endExpr}?"":s.${STR_SLICE}(${startExpr},${endExpr})`;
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

function emitStringCellCast(
  lines: string[],
  ck: number,
  v: string,
  a: string,
  e: string,
  inlineNum: boolean
): void {
  if (ck === COL_NUM) {
    if (inlineNum) {
      lines.push(
        `if(${a}===${e})${v}="";else{let _p=${a};const _c=s.charCodeAt(_p)-48;if(_c>=0&&_c<=9){const _ns=_p;let _acc=_c,_dot=0;for(_p++;_p<${e};_p++){const _x=s.charCodeAt(_p),_dg=_x-48;if(_dg>=0&&_dg<=9)_acc=_acc*10+_dg;else if(_x===46&&!_dot)_dot=_p+1;else{_dot=-1;break;}}if(_dot>=0&&${e}-_ns<=(_dot?16:15))${v}=_dot&&${e}>_dot?_acc/pw[${e}-_dot]:_acc;}if(${v}===undefined){${v}=pn(s,${a},${e});if(${v}===undefined){${v}=pb(s,${a},${e});if(${v}===undefined)${v}=s.${STR_SLICE}(${a},${e});}}}`
      );
    } else {
      lines.push(
        `if(${a}===${e})${v}="";else{${v}=pn(s,${a},${e});if(${v}===undefined){${v}=pb(s,${a},${e});if(${v}===undefined)${v}=s.${STR_SLICE}(${a},${e});}}`
      );
    }
  } else if (ck === COL_BOOL) {
    lines.push(
      `if(${a}===${e})${v}="";else{${v}=pb(s,${a},${e});if(${v}===undefined){${v}=pn(s,${a},${e});if(${v}===undefined)${v}=s.${STR_SLICE}(${a},${e});}}`
    );
  } else {
    lines.push(
      `if(${a}===${e})${v}="";else{const f=s.charCodeAt(${a});const ld=f<128?cl[f]:0;if(ld===0)${v}=s.${STR_SLICE}(${a},${e});else if(ld===1){${v}=pn(s,${a},${e});if(${v}===undefined)${v}=s.${STR_SLICE}(${a},${e});}else{${v}=((f===116&&${e}-${a}===4)||(f===102&&${e}-${a}===5))?pb(s,${a},${e}):undefined;if(${v}===undefined)${v}=s.${STR_SLICE}(${a},${e});}}`
    );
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
    emitStringCellCast(lines, ck, v, a, e, false);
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

function emitStringUnquotedChunkHead(
  lines: string[],
  shape: readonly string[] | number,
  len: number,
  charScan: boolean
): void {
  if (charScan) {
    lines.push("let pos=cur[0],ri=cur[1];const sl=s.length,dc=d.charCodeAt(0);");
    lines.push("while(pos<sl){if(s.charCodeAt(pos)===10){pos++;continue;}const _rs=pos;");
    for (let i = 0; i < len - 1; i++) {
      lines.push(
        `let a${i}=pos,e${i}=pos;for(;pos<sl;pos++){const c=s.charCodeAt(pos);if(c===dc){e${i}=pos++;break;}if(c===10){e${i}=-1;break;}}if(e${i}<0||pos>=sl){pos=_rs;break;}`
      );
    }
    const li = len - 1;
    lines.push(
      `let a${li}=pos,e${li}=sl,hitNL=0;for(;pos<sl;pos++){const c=s.charCodeAt(pos);if(c===10){e${li}=pos++;hitNL=1;break;}if(c===dc){e${li}=-1;break;}}if(e${li}<0){pos=_rs;break;}`
    );
    return;
  }
  lines.push("let pos=cur[0],ri=cur[1];const sl=s.length;");
  lines.push("while(pos<sl){if(s.charCodeAt(pos)===10){pos++;continue;}const nl=s.indexOf('\\n',pos);const le=nl===-1?sl:nl;");
  for (let i = 0; i < len - 1; i++) {
    const startExpr = i === 0 ? "pos" : `p${i}+1`;
    lines.push(`const p${i + 1}=s.indexOf(d,${startExpr});if(p${i + 1}===-1||p${i + 1}>=le)break;`);
  }
  const lastStart = len === 1 ? "pos" : `p${len - 1}+1`;
  if (typeof shape === "number") {
    lines.push(`const _px=s.indexOf(d,${lastStart});if(_px!==-1&&_px<le)break;const p${len}=le;`);
  } else {
    lines.push(`let p${len}=s.indexOf(d,${lastStart});if(p${len}===-1||p${len}>le)p${len}=le;`);
  }
}

/**
 * Compiles a whole-chunk unquoted raw reader for LF-separated string inputs (objects or arrays).
 */
export function createStringUnquotedRawChunkReader(
  shape: readonly string[] | number,
  materialized: boolean,
  charScan: boolean = false
): StringUnquotedRawChunkReader | null {
  const len = typeof shape === "number" ? shape : shape.length;
  if (len === 0 || len > 128 || (typeof shape !== "number" && hasProtoHeader(shape)) || !canUseJIT()) {
    return null;
  }

  const key = (charScan ? "s" : "i") + (materialized ? "c:" : "e:") + (typeof shape === "number" ? String(shape) : headerCacheKey(shape));
  const cached = strRawChunkCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  emitStringUnquotedChunkHead(lines, shape, len, charScan);

  const vals = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    const startExpr = charScan ? `a${i}` : i === 0 ? "pos" : `p${i}+1`;
    const endExpr = charScan ? `e${i}` : `p${i + 1}`;
    vals[i] = `${startExpr}===${endExpr}?"":s.${STR_SLICE}(${startExpr},${endExpr})`;
  }
  lines.push(`const row=${rowLiteral(shape, vals)};`);
  lines.push(materialized ? "out.push(row);" : "cb(row,ri++);");
  lines.push(charScan ? "if(!hitNL)break;}cur[0]=pos;cur[1]=ri;" : "pos=nl===-1?sl:nl+1;}cur[0]=pos;cur[1]=ri;");

  try {
    const fn = new Function("s", "d", "cur", "out", "cb", lines.join("")) as StringUnquotedRawChunkReader;
    cachePut(strRawChunkCache, key, fn);
    return fn;
  } catch {
    return null;
  }
}

/**
 * Compiles a whole-chunk unquoted autocasting reader for LF-separated string inputs (objects or arrays).
 */
export function createStringUnquotedCastChunkReader(
  shape: readonly string[] | number,
  colKinds: Int32Array,
  materialized: boolean,
  charScan: boolean = false
): StringUnquotedCastChunkReader | null {
  const len = typeof shape === "number" ? shape : shape.length;
  if (len === 0 || len > 128 || (typeof shape !== "number" && hasProtoHeader(shape)) || !canUseJIT()) {
    return null;
  }

  const key = (charScan ? "s" : "i") + (materialized ? "c:" : "e:") + rowCastCacheKey(shape, colKinds);
  const cached = strCastChunkCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  emitStringUnquotedChunkHead(lines, shape, len, charScan);

  let numCols = 0;
  for (let i = 0; i < len; i++) {
    if ((i < colKinds.length ? colKinds[i]! : 0) === COL_NUM) numCols++;
  }
  const inlineNum = numCols <= 8;

  const vals = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    const a = charScan ? `a${i}` : `sa${i}`;
    const e = charScan ? `e${i}` : `p${i + 1}`;
    const v = `v${i}`;
    lines.push(charScan ? `let ${v};` : `const ${a}=${i === 0 ? "pos" : `p${i}+1`};let ${v};`);
    const ck = i < colKinds.length ? colKinds[i]! : 0;
    emitStringCellCast(lines, ck, v, a, e, inlineNum);
    vals[i] = v;
  }
  lines.push(`const row=${rowLiteral(shape, vals)};`);
  lines.push(materialized ? "out.push(row);" : "cb(row,ri++);");
  lines.push(charScan ? "if(!hitNL)break;}cur[0]=pos;cur[1]=ri;" : "pos=nl===-1?sl:nl+1;}cur[0]=pos;cur[1]=ri;");

  try {
    const fn = new Function(
      "s",
      "d",
      "cur",
      "out",
      "cb",
      "pn",
      "pb",
      "cl",
      "pw",
      lines.join("")
    ) as StringUnquotedCastChunkReader;
    cachePut(strCastChunkCache, key, fn);
    return fn;
  } catch {
    return null;
  }
}

/**
 * Compiles an unrolled whole-chunk batch reader directly from WASM structural tapeU32
 * into ColumnarCollector vectors (Float64Array for MODE_F64, Array for MODE_ARR),
 * skipping unprojected columns completely and avoiding per-row scratch arrays.
 * Quote-safe: breaks on any quote, jagged row, or F64-column type mismatch.
 */
export function createWASMColumnarChunkReader(
  inputColCount: number,
  sourceIndices: Int32Array | null,
  modes: Uint8Array,
  outColCount: number,
  castBool: boolean,
  quoted: boolean = false
): CompiledWASMColumnarReader | null {
  if (inputColCount <= 0 || inputColCount > 128 || outColCount <= 0 || outColCount > 128 || !canUseJIT()) {
    return null;
  }

  let hasF64 = false;
  let needsStr = false;
  let cacheKey = `${inputColCount}|${outColCount}|${castBool ? 1 : 0}|${quoted ? 1 : 0}|`;
  for (let j = 0; j < outColCount; j++) {
    const mode = modes[j]!;
    if (mode === 0) return null; // MODE_UNSET: wait until row 0 initializes modes
    const src = sourceIndices !== null ? sourceIndices[j]! : j;
    cacheKey += `${src}:${mode},`;
    if (mode === 1) {
      if (src < 0 || src >= inputColCount) return null;
      hasF64 = true;
    } else {
      if (src >= 0 && src < inputColCount) needsStr = true;
    }
  }

  const cached = wasmColChunkCache.get(cacheKey);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${inputColCount};`);
  lines.push(`const maxR=((ec-k)/${inputColCount})|0;const need=ri+maxR;`);

  const f64Indices: number[] = [];
  for (let j = 0; j < outColCount; j++) {
    if (modes[j] === 1) {
      lines.push(`let f${j}=fc[${j}];if(f${j}.length<need)f${j}=gf(fc,${j},need);`);
      f64Indices.push(j);
    } else {
      lines.push(`let a${j}=ac[${j}];if(a${j}.length<need)a${j}=ga(ac,${j},need);`);
    }
  }
  const inlineNum = f64Indices.length <= 8;

  // Track which source column boundaries we actually need to extract,
  // and which source columns are strictly MODE_F64 (never quoted on the fast path).
  const neededSrc = new Uint8Array(inputColCount);
  const srcHasF64 = new Uint8Array(inputColCount);
  const srcHasArr = new Uint8Array(inputColCount);
  for (let j = 0; j < outColCount; j++) {
    const src = sourceIndices !== null ? sourceIndices[j]! : j;
    if (src >= 0 && src < inputColCount) {
      neededSrc[src] = 1;
      if (modes[j] === 1) srcHasF64[src] = 1;
      else srcHasArr[src] = 1;
    }
  }
  const srcAlwaysF64 = new Uint8Array(inputColCount);
  for (let i = 0; i < inputColCount; i++) {
    if (srcHasF64[i] === 1 && srcHasArr[i] === 0) srcAlwaysF64[i] = 1;
  }

  if (!quoted) {
    lines.push("while(k<=lim){");
    for (let i = 0; i < inputColCount; i++) {
      lines.push(`const e${i}=t[k+${i}];`);
      if (i < inputColCount - 1) {
        lines.push(`if((e${i}&3)!==0)break;`);
      } else {
        lines.push(`const lk=e${i}&3;if(lk===0||lk===3)break;`);
      }
      if (
        i === inputColCount - 1 ||
        neededSrc[i] === 1 ||
        (i + 1 < inputColCount && neededSrc[i + 1] === 1)
      ) {
        lines.push(`const p${i + 1}=e${i}>>>2;`);
      }
    }
    if (inputColCount === 1) {
      lines.push("if(p1===p0)break;");
    }

    // Phase 1: Parse & validate all F64 columns before mutating any state (call shared FTL pn to keep bytecode compact)
    for (let i = 0; i < f64Indices.length; i++) {
      const j = f64Indices[i]!;
      const src = sourceIndices !== null ? sourceIndices[j]! : j;
      const startExpr = src === 0 ? "p0" : `p${src}+1`;
      const endExpr = `p${src + 1}`;
      if (inlineNum) {
        lines.push(`let n${j};if(${startExpr}===${endExpr})break;${emitInlineNumParse(`n${j}`, startExpr, endExpr, `break;`)}`);
      } else {
        lines.push(
          `const n${j}=${startExpr}===${endExpr}?undefined:pn(b,cs+${startExpr},cs+${endExpr});if(n${j}===undefined)break;`
        );
      }
    }

    // Phase 2: Commit all outputs directly via indexed writes (zero capacity checks!)
    for (let j = 0; j < outColCount; j++) {
      if (modes[j] === 1) {
        lines.push(`f${j}[ri]=n${j};`);
      } else {
        const src = sourceIndices !== null ? sourceIndices[j]! : j;
        if (src < 0 || src >= inputColCount) {
          lines.push(`a${j}[ri]=undefined;`);
        } else {
          const startExpr = src === 0 ? "p0" : `p${src}+1`;
          const endExpr = `p${src + 1}`;
          if (!castBool) {
            lines.push(`a${j}[ri]=${startExpr}===${endExpr}?"":s.${STR_SLICE}(${startExpr},${endExpr});`);
          } else {
            lines.push(`{let _v;`);
            emitInlineByteCast(lines, "_v", 0, startExpr, endExpr, null, true, false);
            lines.push(`a${j}[ri]=_v;}`);
          }
        }
      }
    }

    lines.push("ri++;");
    emitUnquotedRowAdvance(lines, inputColCount);
  } else {
    // Simple-quote-aware columnar batch reader: handles unquoted cells AND simple "..." cells inline.
    // Source columns strictly mapped to MODE_F64 skip the quote branch completely because any quoted
    // numeric cell must break out cleanly to promote the column to an array.
    lines.push("while(k<=lim){let rk=k,rp=p0;");
    for (let i = 0; i < inputColCount; i++) {
      const isLast = i === inputColCount - 1;
      if (srcAlwaysF64[i] === 1) {
        lines.push(`if(rk>=ec)break;const e${i}=t[rk],ek${i}=e${i}&3;`);
        lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
        lines.push(`const s${i}=rp,d${i}=e${i}>>>2;rp=d${i}+1;rk++;`);
      } else {
        lines.push(`if(rk>=ec)break;let e${i}=t[rk],ek${i}=e${i}&3,s${i}=rp,d${i}=0,q${i}=0;`);
        lines.push(
          `if(ek${i}===3){if((e${i}>>>2)!==rp)break;let close=rk+1;if(close>=lim+${i})break;if((t[close]&3)!==3){close=fq(t,close+1,lim+${i});if(close<0)break;}const qEnd=t[close]>>>2;const ed=t[close+1];ek${i}=ed&3;if((ed>>>2)!==qEnd+1)break;`
        );
        lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
        lines.push(`s${i}=rp+1;d${i}=qEnd;q${i}=1;rp=qEnd+2;rk=close+2;}else{`);
        lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
        lines.push(`d${i}=e${i}>>>2;rp=d${i}+1;rk++;}`);
      }
    }
    if (inputColCount === 1) {
      lines.push(srcAlwaysF64[0] === 1 ? "if(d0===s0)break;" : "if(q0===0&&d0===s0)break;");
    }

    // Phase 1: Parse & validate all F64 columns before mutating any state (quoted cell in F64 col -> break to promote)
    for (let i = 0; i < f64Indices.length; i++) {
      const j = f64Indices[i]!;
      const src = sourceIndices !== null ? sourceIndices[j]! : j;
      const qGuard = srcAlwaysF64[src] === 1 ? `s${src}===d${src}` : `q${src}===1||s${src}===d${src}`;
      if (inlineNum) {
        lines.push(`let n${j};if(${qGuard})break;${emitInlineNumParse(`n${j}`, `s${src}`, `d${src}`, `break;`)}`);
      } else {
        lines.push(
          `const n${j}=${qGuard}?undefined:pn(b,cs+s${src},cs+d${src});if(n${j}===undefined)break;`
        );
      }
    }

    // Phase 2: Commit all outputs
    for (let j = 0; j < outColCount; j++) {
      if (modes[j] === 1) {
        lines.push(`f${j}[ri]=n${j};`);
      } else {
        const src = sourceIndices !== null ? sourceIndices[j]! : j;
        if (src < 0 || src >= inputColCount) {
          lines.push(`a${j}[ri]=undefined;`);
        } else if (!castBool) {
          lines.push(`a${j}[ri]=s${src}===d${src}?"":s.${STR_SLICE}(s${src},d${src});`);
        } else {
          lines.push(`{let _v;`);
          emitInlineByteCast(lines, "_v", 0, `s${src}`, `d${src}`, `q${src}`, true, false);
          lines.push(`a${j}[ri]=_v;}`);
        }
      }
    }

    lines.push("ri++;");
    emitSimpleQuotedRowAdvance(lines, inputColCount);
  }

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
      "ac",
      "fc",
      "pn",
      "pb",
      "cl",
      "pw",
      "lc",
      "gf",
      "ga",
      "fq",
      lines.join("")
    ) as WASMColumnarChunkReader;
    const entry: CompiledWASMColumnarReader = { fn, needsStr };
    cachePut(wasmColChunkCache, cacheKey, entry);
    return entry;
  } catch {
    return null;
  }
}

function emitUnquotedRowAdvance(lines: string[], colCount: number): void {
  lines.push(
    `if(lk===2){const _rp=p${colCount}+1;if(k+${colCount}<ec){if(t[k+${colCount}]===((_rp<<2)|1)||b[cs+_rp]===10){k+=${colCount + 1};p0=_rp+1;continue;}}else if(cs+_rp<tl&&b[cs+_rp]===10){k+=${colCount};p0=_rp+1;cur[3]=cs+_rp;break;}}k+=${colCount};p0=p${colCount}+1;}`
  );
}

function emitSimpleQuotedRowScan(
  lines: string[],
  colCount: number,
  colKinds: Int32Array | null = null,
  trackQ: boolean = true
): void {
  lines.push("while(k<=lim){let rk=k,rp=p0;");
  for (let i = 0; i < colCount; i++) {
    const isLast = i === colCount - 1;
    const skipQ = colKinds !== null && i < colKinds.length && colKinds[i] === COL_NUM;
    if (skipQ) {
      lines.push(
        trackQ
          ? `const e${i}=t[rk],ek${i}=e${i}&3,s${i}=rp,d${i}=e${i}>>>2,q${i}=0;`
          : `const e${i}=t[rk],ek${i}=e${i}&3,s${i}=rp,d${i}=e${i}>>>2;`
      );
      lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
      lines.push(`rp=d${i}+1;rk++;`);
    } else {
      lines.push(
        trackQ
          ? `let e${i}=t[rk],ek${i}=e${i}&3,s${i}=rp,d${i}=0,q${i}=0;`
          : `const e${i}=t[rk];let ek${i}=e${i}&3,s${i}=rp,d${i}=0;`
      );
      if (!trackQ) {
        const hotCond = isLast ? `ek${i}===1||ek${i}===2` : `ek${i}===0`;
        const failCond = isLast ? `(ek${i}!==1&&ek${i}!==2)` : `(ed&3)!==0`;
        lines.push(`if(${hotCond}){d${i}=e${i}>>>2;rp=d${i}+1;rk++;}`);
        lines.push(`else if(ek${i}===3){if((e${i}>>>2)!==rp)break;let close=rk+1;`);
        lines.push(`if(close>=lim+${i})break;if((t[close]&3)!==3){close=fq(t,close+1,lim+${i});if(close<0)break;}`);
        lines.push(`const qEnd=t[close]>>>2;const ed=t[close+1];${isLast ? `ek${i}=ed&3;` : ""}if(${failCond}||(ed>>>2)!==qEnd+1)break;`);
        lines.push(`s${i}=rp+1;d${i}=qEnd;rp=qEnd+2;rk=close+2;}else break;`);
      } else {
        // Leave one tape event for every remaining column and one after the closing quote.
        lines.push(`if(ek${i}===3){if((e${i}>>>2)!==rp)break;let close=rk+1;`);
        lines.push(`if(close>=lim+${i})break;if((t[close]&3)!==3){close=fq(t,close+1,lim+${i});if(close<0)break;}`);
        lines.push(`const qEnd=t[close]>>>2;const ed=t[close+1];ek${i}=ed&3;if((ed>>>2)!==qEnd+1)break;`);
        lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
        lines.push(`s${i}=rp+1;d${i}=qEnd;q${i}=1;rp=qEnd+2;rk=close+2;}else{`);
        lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
        lines.push(`d${i}=e${i}>>>2;rp=d${i}+1;rk++;}`);
      }
    }
  }
  if (colCount === 1) {
    const isSkipQ = colKinds !== null && colKinds.length > 0 && colKinds[0] === COL_NUM;
    if (isSkipQ) lines.push("if(d0===s0)break;");
    else if (trackQ) lines.push("if(q0===0&&d0===s0)break;");
    else lines.push("if(d0===s0&&rp===d0+1)break;");
  }
}

function emitSimpleQuotedRowAdvance(lines: string[], colCount: number): void {
  const lastIdx = colCount - 1;
  lines.push(
    `if(ek${lastIdx}===2){if(rk<ec){if(t[rk]===((rp<<2)|1)||b[cs+rp]===10){k=rk+1;p0=rp+1;continue;}}else if(cs+rp<tl&&b[cs+rp]===10){k=rk;p0=rp+1;cur[3]=cs+rp;break;}}k=rk;p0=rp;}`
  );
}

function rowLiteral(shape: readonly string[] | number, values: string[]): string {
  if (typeof shape === "number") return `[${values.join(",")}]`;
  const props = values.map((value, i) => `${JSON.stringify(shape[i]!)}:${value}`);
  return `{${props.join(",")}}`;
}

export function createWASMQuotedRawChunkReader(
  shape: readonly string[] | number,
  materialized: boolean = true,
  utf8: boolean = false
): WASMUnquotedRawChunkReader | null {
  const len = typeof shape === "number" ? shape : shape.length;
  if (len === 0 || len > 128 || (typeof shape !== "number" && hasProtoHeader(shape)) || !canUseJIT()) {
    return null;
  }

  const key = (materialized ? (utf8 ? "uc:" : "c:") : (utf8 ? "ue:" : "e:")) + (typeof shape === "number" ? shape : headerCacheKey(shape));
  const cached = wasmQuotedRawChunkCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${len};`);
  if (materialized) {
    lines.push(`let oi=out.length;{const maxR=((ec-k)/${len})|0;if(maxR>0)out.length=oi+maxR;}`);
  }

  emitSimpleQuotedRowScan(lines, len, null, false);

  const props = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    props[i] = utf8
      ? `(s${i}===d${i}?"":(d${i}-s${i}<=64&&(na[s${i}>>>6]|na[(d${i}-1)>>>6])===0?s.${STR_SLICE}(s${i},d${i}):du(b,cs+s${i},cs+d${i})))`
      : `s.${STR_SLICE}(s${i},d${i})`;
  }
  lines.push(`const row=${rowLiteral(shape, props)};`);
  lines.push(materialized ? "out[oi++]=row;" : "cb(row,ri++);");

  emitSimpleQuotedRowAdvance(lines, len);

  if (materialized) {
    lines.push("out.length=oi;");
  }
  lines.push("cur[0]=k;cur[1]=p0;cur[2]=ri;");

  try {
    const body = lines.join("");
    const fn = (utf8
      ? new Function("s", "b", "cs", "tl", "t", "ec", "cur", "out", "cb", "fq", "na", "du", body)
      : new Function("s", "b", "cs", "tl", "t", "ec", "cur", "out", "cb", "fq", body)) as WASMUnquotedRawChunkReader;
    cachePut(wasmQuotedRawChunkCache, key, fn);
    return fn;
  } catch {
    return null;
  }
}

/**
 * Simple-quote-aware whole-chunk JIT reader for autocast ASCII (or non-ASCII with 64B ASCII bitmap) row objects.
 * Keeps quoted CSVs (e.g. diamonds.csv, airports.csv) on a single unrolled fast path with pre-sized output writes.
 */
export function createWASMQuotedCastChunkReader(
  shape: readonly string[] | number,
  colKinds: Int32Array,
  materialized: boolean,
  utf8: boolean = false
): CompiledWASMRowChunkReader | null {
  const len = typeof shape === "number" ? shape : shape.length;
  if (len === 0 || len > 128 || (typeof shape !== "number" && hasProtoHeader(shape)) || !canUseJIT()) {
    return null;
  }

  const key = (materialized ? (utf8 ? "ucollect:" : "collect:") : (utf8 ? "uemit:" : "emit:")) + rowCastCacheKey(shape, colKinds);
  const cached = wasmQuotedCastChunkCache.get(key);
  if (cached !== undefined) return cached;

  let needsStr = false;
  let numCols = 0;
  for (let i = 0; i < len; i++) {
    const ck = i < colKinds.length ? colKinds[i]! : 0;
    if (ck === COL_NUM) numCols++;
    else if (ck !== COL_BOOL) needsStr = true;
  }
  const inlineNum = numCols <= 8;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${len};`);
  if (materialized) {
    lines.push(`let oi=out.length;{const maxR=((ec-k)/${len})|0;if(maxR>0)out.length=oi+maxR;}`);
  }

  emitSimpleQuotedRowScan(lines, len, colKinds, true);

  const props = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    const v = `v${i}`;
    const ck = i < colKinds.length ? colKinds[i]! : 0;
    const qVar = ck === COL_NUM ? null : `q${i}`;
    lines.push(`let ${v};`);
    emitInlineByteCast(lines, v, ck, `s${i}`, `d${i}`, qVar, needsStr, inlineNum, utf8);
    props[i] = v;
  }

  lines.push(`const row=${rowLiteral(shape, props)};`);
  lines.push(materialized ? "out[oi++]=row;" : "cb(row,ri++);");

  emitSimpleQuotedRowAdvance(lines, len);

  if (materialized) {
    lines.push("out.length=oi;");
  }
  lines.push("cur[0]=k;cur[1]=p0;cur[2]=ri;");

  try {
    const body = lines.join("");
    const fn = (utf8
      ? new Function("s", "b", "cs", "tl", "t", "ec", "cur", "out", "cb", "pn", "pb", "cl", "pw", "lc", "fq", "na", "du", body)
      : new Function("s", "b", "cs", "tl", "t", "ec", "cur", "out", "cb", "pn", "pb", "cl", "pw", "lc", "fq", body)) as WASMRowCastChunkReader;
    const entry: CompiledWASMRowChunkReader = { fn, needsStr };
    cachePut(wasmQuotedCastChunkCache, key, entry);
    return entry;
  } catch {
    return null;
  }
}

/**
 * Projected whole-chunk JIT reader for `columns: [...]` with `layout: "rows"`.
 * Skips slicing, decoding, and casting all unprojected columns completely.
 */
export function createWASMProjectedRowChunkReader(
  inputColCount: number,
  names: readonly string[],
  sourceIndices: Int32Array,
  castBool: boolean,
  quoted: boolean,
  materialized: boolean = true
): CompiledWASMRowChunkReader | null {
  const outLen = names.length;
  if (
    inputColCount <= 0 ||
    inputColCount > 128 ||
    outLen === 0 ||
    outLen > 128 ||
    hasProtoHeader(names) ||
    !canUseJIT()
  ) {
    return null;
  }

  let cacheKey = `${inputColCount}|${castBool ? 1 : 0}|${quoted ? 1 : 0}|${materialized ? 1 : 0}|`;
  for (let j = 0; j < outLen; j++) {
    cacheKey += `${names[j]}:${sourceIndices[j]},`;
  }
  const cached = wasmProjRowChunkCache.get(cacheKey);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${inputColCount};`);
  if (materialized) {
    lines.push(`let oi=out.length;{const maxR=((ec-k)/${inputColCount})|0;if(maxR>0)out.length=oi+maxR;}`);
  }

  const neededSrc = new Uint8Array(inputColCount);
  let needsStr = false;
  for (let j = 0; j < outLen; j++) {
    const src = sourceIndices[j]!;
    if (src >= 0 && src < inputColCount) {
      neededSrc[src] = 1;
      needsStr = true;
    }
  }

  if (!quoted) {
    lines.push("while(k<=lim){");
    for (let i = 0; i < inputColCount; i++) {
      lines.push(`const e${i}=t[k+${i}];`);
      if (i < inputColCount - 1) {
        lines.push(`if((e${i}&3)!==0)break;`);
      } else {
        lines.push(`const lk=e${i}&3;if(lk===0||lk===3)break;`);
      }
      if (
        i === inputColCount - 1 ||
        neededSrc[i] === 1 ||
        (i + 1 < inputColCount && neededSrc[i + 1] === 1)
      ) {
        lines.push(`const p${i + 1}=e${i}>>>2;`);
      }
    }
    if (inputColCount === 1) {
      lines.push("if(p1===p0)break;");
    }

    const props = new Array<string>(outLen);
    for (let j = 0; j < outLen; j++) {
      const src = sourceIndices[j]!;
      if (src < 0 || src >= inputColCount) {
        props[j] = `${JSON.stringify(names[j]!)}:undefined`;
        continue;
      }
      const startExpr = src === 0 ? "p0" : `p${src}+1`;
      const endExpr = `p${src + 1}`;
      if (!castBool) {
        props[j] = `${JSON.stringify(names[j]!)}:s.${STR_SLICE}(${startExpr},${endExpr})`;
      } else {
        const v = `v${j}`;
        lines.push(`let ${v};`);
        emitInlineByteCast(lines, v, 0, startExpr, endExpr, null, true, false);
        props[j] = `${JSON.stringify(names[j]!)}:${v}`;
      }
    }

    lines.push(`const obj={${props.join(",")}};`);
    lines.push(materialized ? "out[oi++]=obj;" : "cb(obj,ri++);");
    emitUnquotedRowAdvance(lines, inputColCount);
  } else {
    emitSimpleQuotedRowScan(lines, inputColCount, null, castBool);

    const props = new Array<string>(outLen);
    for (let j = 0; j < outLen; j++) {
      const src = sourceIndices[j]!;
      if (src < 0 || src >= inputColCount) {
        props[j] = `${JSON.stringify(names[j]!)}:undefined`;
        continue;
      }
      if (!castBool) {
        props[j] = `${JSON.stringify(names[j]!)}:s.${STR_SLICE}(s${src},d${src})`;
      } else {
        const v = `v${j}`;
        lines.push(`let ${v};`);
        emitInlineByteCast(lines, v, 0, `s${src}`, `d${src}`, `q${src}`, true, false);
        props[j] = `${JSON.stringify(names[j]!)}:${v}`;
      }
    }

    lines.push(`const obj={${props.join(",")}};`);
    lines.push(materialized ? "out[oi++]=obj;" : "cb(obj,ri++);");
    emitSimpleQuotedRowAdvance(lines, inputColCount);
  }

  if (materialized) {
    lines.push("out.length=oi;");
  }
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
      "pn",
      "pb",
      "cl",
      "pw",
      "lc",
      "fq",
      lines.join("")
    ) as WASMRowCastChunkReader;
    const entry: CompiledWASMRowChunkReader = { fn, needsStr };
    cachePut(wasmProjRowChunkCache, cacheKey, entry);
    return entry;
  } catch {
    return null;
  }
}
