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
  cursor: number[] | Int32Array,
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
) => Record<string, unknown> | unknown[] | null;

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
  castLead: Uint8Array
) => void;

export interface CompiledWASMColumnarReader {
  fn: WASMColumnarChunkReader;
  needsStr: boolean;
}

export type WASMQuotedCastChunkReader = (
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
  castLead: Uint8Array
) => void;

export interface CompiledWASMRowChunkReader {
  fn: WASMQuotedCastChunkReader;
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
const wasmQuotedRawChunkCache = new Map<string | number, WASMUnquotedRawChunkReader>();
const wasmQuotedCastChunkCache = new Map<string, CompiledWASMRowChunkReader>();
const wasmProjRowChunkCache = new Map<string, CompiledWASMRowChunkReader>();
const wasmCastRowCache = new Map<string, WASMUnquotedCastRowReader>();
const strRawRowCache = new Map<string, StringUnquotedRawRowReader>();
const strCastRowCache = new Map<string, StringUnquotedCastRowReader>();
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
  lines.push(`let oi=out!==null?out.length:0;if(out!==null){const maxR=((ec-k)/${len})|0;if(maxR>0)out.length=oi+maxR;}`);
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
  lines.push("if(out!==null)out[oi++]=obj;else cb(obj,ri++);");
  lines.push(
    `if(lk===2&&cs+p${len}+1<tl&&b[cs+p${len}+1]===10){if(k+${len}<ec){k+=${len + 1};p0=p${len}+2;continue;}k+=${len};p0=p${len}+2;cur[3]=cs+p${len}+1;break;}`
  );
  lines.push(`k+=${len};p0=p${len}+1;`);
  lines.push("}");
  lines.push("if(out!==null)out.length=oi;");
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
  shape: readonly string[] | number,
  colKinds: Int32Array
): WASMUnquotedCastRowReader | null {
  const len = typeof shape === "number" ? shape : shape.length;
  if (len === 0 || len > 128 || (typeof shape !== "number" && hasProtoHeader(shape)) || !canUseJIT()) {
    return null;
  }

  const key = rowCastCacheKey(shape, colKinds);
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
    props[i] = v;
  }
  lines.push(`return ${rowLiteral(shape, props)};`);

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
      lines.push(`let f${j}=fc[${j}];if(f${j}.length<need){let nc=f${j}.length||1024;while(nc<need)nc*=2;const g=new Float64Array(nc);g.set(f${j});f${j}=g;fc[${j}]=g;}`);
      f64Indices.push(j);
    } else {
      lines.push(`const a${j}=ac[${j}];if(a${j}.length<need){let nc=a${j}.length||1024;while(nc<need)nc*=2;a${j}.length=nc;}`);
    }
  }

  // Track which source column boundaries we actually need to extract
  const neededSrc = new Uint8Array(inputColCount);
  for (let j = 0; j < outColCount; j++) {
    const src = sourceIndices !== null ? sourceIndices[j]! : j;
    if (src >= 0 && src < inputColCount) neededSrc[src] = 1;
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

    // Phase 1: Parse & validate all F64 columns before mutating any state
    for (let i = 0; i < f64Indices.length; i++) {
      const j = f64Indices[i]!;
      const src = sourceIndices !== null ? sourceIndices[j]! : j;
      const startExpr = src === 0 ? "p0" : `p${src}+1`;
      const endExpr = `p${src + 1}`;
      lines.push(
        `const n${j}=${startExpr}===${endExpr}?undefined:pn(b,cs+${startExpr},cs+${endExpr});if(n${j}===undefined)break;`
      );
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
            lines.push(`a${j}[ri]=${startExpr}===${endExpr}?"":s.slice(${startExpr},${endExpr});`);
          } else {
            lines.push(
              `{const st=${startExpr},en=${endExpr};if(st===en)a${j}[ri]="";else{const ch=b[cs+st];const ld=ch<128?cl[ch]:0;if(ld===0)a${j}[ri]=s.slice(st,en);else if(ld===1){const v=pn(b,cs+st,cs+en);a${j}[ri]=v!==undefined?v:s.slice(st,en);}else{const v=pb(b,cs+st,cs+en);a${j}[ri]=v!==undefined?v:s.slice(st,en);}}}`
            );
          }
        }
      }
    }

    lines.push("ri++;");
    lines.push(
      `if(lk===2&&cs+p${inputColCount}+1<tl&&b[cs+p${inputColCount}+1]===10){if(k+${inputColCount}<ec){k+=${inputColCount + 1};p0=p${inputColCount}+2;continue;}k+=${inputColCount};p0=p${inputColCount}+2;cur[3]=cs+p${inputColCount}+1;break;}`
    );
    lines.push(`k+=${inputColCount};p0=p${inputColCount}+1;`);
    lines.push("}");
  } else {
    // Simple-quote-aware columnar batch reader: handles unquoted cells AND simple "..." cells inline.
    // Tracks speculative `rk` and `rp` so any complex quote/jagged row breaks cleanly before mutating columns.
    lines.push("while(k<=lim){let rk=k,rp=p0;");
    for (let i = 0; i < inputColCount; i++) {
      const isLast = i === inputColCount - 1;
      lines.push(`if(rk>=ec)break;let e${i}=t[rk],ek${i}=e${i}&3,s${i}=rp,d${i}=0,q${i}=0;`);
      lines.push(
        `if(ek${i}===3){if((e${i}>>>2)!==rp||rk+2>=ec)break;const eq=t[rk+1];if((eq&3)!==3)break;const qEnd=eq>>>2;const ed=t[rk+2];ek${i}=ed&3;if((ed>>>2)!==qEnd+1)break;`
      );
      if (!isLast) {
        lines.push(`if(ek${i}!==0)break;`);
      } else {
        lines.push(`if(ek${i}===0||ek${i}===3)break;`);
      }
      lines.push(`s${i}=rp+1;d${i}=qEnd;q${i}=1;rp=qEnd+2;rk+=3;}`);
      lines.push(`else{`);
      if (!isLast) {
        lines.push(`if(ek${i}!==0)break;`);
      } else {
        lines.push(`if(ek${i}===0||ek${i}===3)break;`);
      }
      lines.push(`d${i}=e${i}>>>2;rp=d${i}+1;rk++;}`);
    }
    if (inputColCount === 1) {
      lines.push("if(q0===0&&d0===s0)break;");
    }

    // Phase 1: Parse & validate all F64 columns before mutating any state (quoted cell in F64 col -> break to promote)
    for (let i = 0; i < f64Indices.length; i++) {
      const j = f64Indices[i]!;
      const src = sourceIndices !== null ? sourceIndices[j]! : j;
      lines.push(
        `const n${j}=q${src}===1||s${src}===d${src}?undefined:pn(b,cs+s${src},cs+d${src});if(n${j}===undefined)break;`
      );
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
          lines.push(`a${j}[ri]=s${src}===d${src}?"":s.slice(s${src},d${src});`);
        } else {
          lines.push(
            `{if(s${src}===d${src})a${j}[ri]="";else if(q${src}===1)a${j}[ri]=s.slice(s${src},d${src});else{const ch=b[cs+s${src}];const ld=ch<128?cl[ch]:0;if(ld===0)a${j}[ri]=s.slice(s${src},d${src});else if(ld===1){const v=pn(b,cs+s${src},cs+d${src});a${j}[ri]=v!==undefined?v:s.slice(s${src},d${src});}else{const v=pb(b,cs+s${src},cs+d${src});a${j}[ri]=v!==undefined?v:s.slice(s${src},d${src});}}}`
          );
        }
      }
    }

    const lastIdx = inputColCount - 1;
    lines.push("ri++;");
    lines.push(
      `const lEnd=q${lastIdx}===1?d${lastIdx}+1:d${lastIdx};if(ek${lastIdx}===2&&cs+lEnd+1<tl&&b[cs+lEnd+1]===10){if(rk<ec){k=rk+1;p0=lEnd+2;continue;}k=rk;p0=lEnd+2;cur[3]=cs+lEnd+1;break;}`
    );
    lines.push("k=rk;p0=rp;");
    lines.push("}");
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
      lines.join("")
    ) as WASMColumnarChunkReader;
    const entry: CompiledWASMColumnarReader = { fn, needsStr };
    cachePut(wasmColChunkCache, cacheKey, entry);
    return entry;
  } catch {
    return null;
  }
}

function emitAdjacentQuotedRowScan(lines: string[], colCount: number): void {
  lines.push("while(k<=lim){let rk=k,rp=p0;");
  for (let i = 0; i < colCount; i++) {
    const isLast = i === colCount - 1;
    lines.push(`if(rk>=ec)break;let e${i}=t[rk],ek${i}=e${i}&3,s${i}=rp,d${i}=0,q${i}=0;`);
    lines.push(
      `if(ek${i}===3){if((e${i}>>>2)!==rp||rk+2>=ec)break;const eq=t[rk+1];if((eq&3)!==3)break;const qEnd=eq>>>2;const ed=t[rk+2];ek${i}=ed&3;if((ed>>>2)!==qEnd+1)break;`
    );
    lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
    lines.push(`s${i}=rp+1;d${i}=qEnd;q${i}=1;rp=qEnd+2;rk+=3;}`);
    lines.push("else{");
    lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
    lines.push(`d${i}=e${i}>>>2;rp=d${i}+1;rk++;}`);
  }
  if (colCount === 1) {
    lines.push("if(q0===0&&d0===s0)break;");
  }
}

function emitSimpleQuotedRowScan(lines: string[], colCount: number): void {
  lines.push("while(k<=lim){let rk=k,rp=p0;");
  for (let i = 0; i < colCount; i++) {
    const isLast = i === colCount - 1;
    lines.push(`let e${i}=t[rk],ek${i}=e${i}&3,s${i}=rp,d${i}=0,q${i}=0;`);
    // Leave one tape event for every remaining column and one after the closing quote.
    lines.push(`if(ek${i}===3){if((e${i}>>>2)!==rp)break;let close=rk+1;`);
    lines.push(`while(close<lim+${i}&&(t[close]&3)!==3)close++;if(close>=lim+${i})break;`);
    lines.push(`const qEnd=t[close]>>>2;const ed=t[close+1];ek${i}=ed&3;if((ed>>>2)!==qEnd+1)break;`);
    lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
    lines.push(`s${i}=rp+1;d${i}=qEnd;q${i}=1;rp=qEnd+2;rk=close+2;}`);
    lines.push("else{");
    lines.push(isLast ? `if(ek${i}===0||ek${i}===3)break;` : `if(ek${i}!==0)break;`);
    lines.push(`d${i}=e${i}>>>2;rp=d${i}+1;rk++;}`);
  }
  if (colCount === 1) {
    lines.push("if(q0===0&&d0===s0)break;");
  }
}

function emitSimpleQuotedRowAdvance(lines: string[], colCount: number): void {
  const lastIdx = colCount - 1;
  lines.push(
    `const lEnd=q${lastIdx}===1?d${lastIdx}+1:d${lastIdx};if(ek${lastIdx}===2&&cs+lEnd+1<tl&&b[cs+lEnd+1]===10){if(rk<ec){k=rk+1;p0=lEnd+2;continue;}k=rk;p0=lEnd+2;cur[3]=cs+lEnd+1;break;}`
  );
  lines.push("k=rk;p0=rp;");
  lines.push("}");
}

function rowLiteral(shape: readonly string[] | number, values: string[]): string {
  if (typeof shape === "number") return `[${values.join(",")}]`;
  const props = values.map((value, i) => `${JSON.stringify(shape[i]!)}:${value}`);
  return `{${props.join(",")}}`;
}

/**
 * Simple-quote-aware whole-chunk JIT reader for raw ASCII row objects.
 * Handles both unquoted and simple "..." cells inline with pre-sized indexed output writes.
 */
export function createWASMQuotedRawChunkReader(
  shape: readonly string[] | number
): WASMUnquotedRawChunkReader | null {
  const len = typeof shape === "number" ? shape : shape.length;
  if (len === 0 || len > 128 || (typeof shape !== "number" && hasProtoHeader(shape)) || !canUseJIT()) {
    return null;
  }

  const key = typeof shape === "number" ? shape : headerCacheKey(shape);
  const cached = wasmQuotedRawChunkCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${len};`);
  lines.push(`let oi=out!==null?out.length:0;if(out!==null){const maxR=((ec-k)/${len})|0;if(maxR>0)out.length=oi+maxR;}`);

  emitSimpleQuotedRowScan(lines, len);

  const props = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    props[i] = `s.slice(s${i},d${i})`;
  }
  lines.push(`const row=${rowLiteral(shape, props)};`);
  lines.push("if(out!==null)out[oi++]=row;else cb(row,ri++);");

  emitSimpleQuotedRowAdvance(lines, len);

  lines.push("if(out!==null)out.length=oi;");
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
    cachePut(wasmQuotedRawChunkCache, key, fn);
    return fn;
  } catch {
    return null;
  }
}

/**
 * Simple-quote-aware whole-chunk JIT reader for autocast ASCII row objects.
 * Keeps quoted CSVs (e.g. diamonds.csv) on a single unrolled fast path with pre-sized output writes.
 */
export function createWASMQuotedCastChunkReader(
  shape: readonly string[] | number,
  colKinds: Int32Array,
  materialized: boolean
): CompiledWASMRowChunkReader | null {
  const len = typeof shape === "number" ? shape : shape.length;
  if (len === 0 || len > 128 || (typeof shape !== "number" && hasProtoHeader(shape)) || !canUseJIT()) {
    return null;
  }

  const key = (materialized ? "collect:" : "emit:") + rowCastCacheKey(shape, colKinds);
  const cached = wasmQuotedCastChunkCache.get(key);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${len};`);
  lines.push(`let oi=out!==null?out.length:0;if(out!==null){const maxR=((ec-k)/${len})|0;if(maxR>0)out.length=oi+maxR;}`);

  if (materialized) emitAdjacentQuotedRowScan(lines, len);
  else emitSimpleQuotedRowScan(lines, len);

  const props = new Array<string>(len);
  for (let i = 0; i < len; i++) {
    const v = `v${i}`;
    const ck = i < colKinds.length ? colKinds[i]! : 0;
    lines.push(`let ${v};`);
    if (ck === COL_NUM) {
      lines.push(
        `if(s${i}===d${i})${v}="";else if(q${i}===1)${v}=s.slice(s${i},d${i});else{${v}=pn(b,cs+s${i},cs+d${i});if(${v}===undefined){${v}=pb(b,cs+s${i},cs+d${i});if(${v}===undefined)${v}=s.slice(s${i},d${i});}}`
      );
    } else if (ck === COL_BOOL) {
      lines.push(
        `if(s${i}===d${i})${v}="";else if(q${i}===1)${v}=s.slice(s${i},d${i});else{${v}=pb(b,cs+s${i},cs+d${i});if(${v}===undefined){${v}=pn(b,cs+s${i},cs+d${i});if(${v}===undefined)${v}=s.slice(s${i},d${i});}}`
      );
    } else {
      lines.push(
        `if(s${i}===d${i})${v}="";else if(q${i}===1)${v}=s.slice(s${i},d${i});else{const ch=b[cs+s${i}];const ld=ch<128?cl[ch]:0;if(ld===0)${v}=s.slice(s${i},d${i});else if(ld===1){${v}=pn(b,cs+s${i},cs+d${i});if(${v}===undefined)${v}=s.slice(s${i},d${i});}else{${v}=pb(b,cs+s${i},cs+d${i});if(${v}===undefined)${v}=s.slice(s${i},d${i});}}`
      );
    }
    props[i] = v;
  }

  lines.push(`const row=${rowLiteral(shape, props)};`);
  lines.push("if(out!==null)out[oi++]=row;else cb(row,ri++);");

  emitSimpleQuotedRowAdvance(lines, len);

  lines.push("if(out!==null)out.length=oi;");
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
      lines.join("")
    ) as WASMQuotedCastChunkReader;
    const entry: CompiledWASMRowChunkReader = { fn, needsStr: true };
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
  quoted: boolean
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

  let cacheKey = `${inputColCount}|${castBool ? 1 : 0}|${quoted ? 1 : 0}|`;
  for (let j = 0; j < outLen; j++) {
    cacheKey += `${names[j]}:${sourceIndices[j]},`;
  }
  const cached = wasmProjRowChunkCache.get(cacheKey);
  if (cached !== undefined) return cached;

  const lines: string[] = [];
  lines.push("let k=cur[0],p0=cur[1],ri=cur[2];");
  lines.push(`const lim=ec-${inputColCount};`);
  lines.push(`let oi=out!==null?out.length:0;if(out!==null){const maxR=((ec-k)/${inputColCount})|0;if(maxR>0)out.length=oi+maxR;}`);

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
        props[j] = `${JSON.stringify(names[j]!)}:${startExpr}===${endExpr}?"":s.slice(${startExpr},${endExpr})`;
      } else {
        const v = `v${j}`;
        lines.push(`let ${v};{const st=${startExpr},en=${endExpr};if(st===en)${v}="";else{const ch=b[cs+st];const ld=ch<128?cl[ch]:0;if(ld===0)${v}=s.slice(st,en);else if(ld===1){${v}=pn(b,cs+st,cs+en);if(${v}===undefined)${v}=s.slice(st,en);}else{${v}=pb(b,cs+st,cs+en);if(${v}===undefined)${v}=s.slice(st,en);}}}`);
        props[j] = `${JSON.stringify(names[j]!)}:${v}`;
      }
    }

    lines.push(`const obj={${props.join(",")}};`);
    lines.push("if(out!==null)out[oi++]=obj;else cb(obj,ri++);");
    lines.push(
      `if(lk===2&&cs+p${inputColCount}+1<tl&&b[cs+p${inputColCount}+1]===10){if(k+${inputColCount}<ec){k+=${inputColCount + 1};p0=p${inputColCount}+2;continue;}k+=${inputColCount};p0=p${inputColCount}+2;cur[3]=cs+p${inputColCount}+1;break;}`
    );
    lines.push(`k+=${inputColCount};p0=p${inputColCount}+1;`);
    lines.push("}");
  } else {
    emitSimpleQuotedRowScan(lines, inputColCount);

    const props = new Array<string>(outLen);
    for (let j = 0; j < outLen; j++) {
      const src = sourceIndices[j]!;
      if (src < 0 || src >= inputColCount) {
        props[j] = `${JSON.stringify(names[j]!)}:undefined`;
        continue;
      }
      if (!castBool) {
        props[j] = `${JSON.stringify(names[j]!)}:s${src}===d${src}?"":s.slice(s${src},d${src})`;
      } else {
        const v = `v${j}`;
        lines.push(
          `let ${v};if(s${src}===d${src})${v}="";else if(q${src}===1)${v}=s.slice(s${src},d${src});else{const ch=b[cs+s${src}];const ld=ch<128?cl[ch]:0;if(ld===0)${v}=s.slice(s${src},d${src});else if(ld===1){${v}=pn(b,cs+s${src},cs+d${src});if(${v}===undefined)${v}=s.slice(s${src},d${src});}else{${v}=pb(b,cs+s${src},cs+d${src});if(${v}===undefined)${v}=s.slice(s${src},d${src});}}`
        );
        props[j] = `${JSON.stringify(names[j]!)}:${v}`;
      }
    }

    lines.push(`const obj={${props.join(",")}};`);
    lines.push("if(out!==null)out[oi++]=obj;else cb(obj,ri++);");
    emitSimpleQuotedRowAdvance(lines, inputColCount);
  }

  lines.push("if(out!==null)out.length=oi;");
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
      lines.join("")
    ) as WASMQuotedCastChunkReader;
    const entry: CompiledWASMRowChunkReader = { fn, needsStr };
    cachePut(wasmProjRowChunkCache, cacheKey, entry);
    return entry;
  } catch {
    return null;
  }
}
