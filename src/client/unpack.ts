import type { PackedRows, SpanBatch } from "./worker";

// Keep span sentinel constants identical to ./client-worker without importing runtime worker code into client.mjs.
const SPAN_FALSE = 0x3ffc;
const SPAN_TRUE = 0x3ffd;
const SPAN_NUM = 0x3ffe;
const SPAN_OTHER_LEN = 0x3fff;

type Batch = PackedRows | SpanBatch;
type BatchReader = (batch: Batch, target?: unknown[]) => unknown[];
type BatchCallback = (batch: Batch, cb: (row: unknown, idx: number) => void, idx: number) => number;

function compileBatchReader(
  width: number, spans: boolean, masks: SpanMaskState, headers: readonly string[] | undefined, callback: boolean
) {
  const vector = spans ? "spans" : "lengths";
  const reads: string[] = [];
  const values: string[] = [];
  for (let c = 0; c < width; c++) {
    const cell = `v${c}`;
    reads.push(`const ${cell} = ${vector}[i+${c}];`);
    let value: string;
    if (spans) {
      const start = `a${c}`;
      reads.push(`const ${start} = ${cell} >>> 14;`);
      const slice = `text.slice(${start}, ${start} + (${cell} & ${SPAN_OTHER_LEN}))`;
      const bit = 1 << c;
      const booleans = masks.boolMask & bit;
      value = booleans ? `${cell} === ${SPAN_TRUE}` : slice;
      if (masks.otherMask & bit) value = `(${cell} === ${SPAN_OTHER_LEN} ? other[next++] : ${value})`;
      if (masks.numMask & bit) value = `(${cell} === ${SPAN_NUM} ? nums[numNext++] : ${value})`;
      if (booleans) value = `((${cell} & ${SPAN_OTHER_LEN}) < ${SPAN_FALSE} ? ${slice} : ${value})`;
    } else {
      // Only text cells advance the UTF-16 offset in a length-packed batch.
      value = `text.slice(offset, offset += ${cell})`;
      if (masks.otherMask) value = `(${cell} === 65535 ? other[next++] : ${value})`;
    }
    values.push(headers ? `${JSON.stringify(headers[c])}: ${value}` : value);
  }
  const row = headers ? `{${values.join(",")}}` : `[${values.join(",")}]`;
  return new Function("batch", callback ? "cb" : "target", "idx", `
    const {text, other, ${spans ? "spans, nums" : "lengths"}} = batch;
    const count = ${vector}.length / ${width};
    ${callback ? "" : "const base = target ? target.length : 0, out = target ?? new Array(count);"}
    let offset = 0, next = 0, numNext = 0;
    for (let r = 0, i = 0; r < count; r++, i += ${width}) {
      ${reads.join("\n")}
      ${callback ? `cb(${row}, idx++);` : `out[base + r] = ${row};`}
    }
    return ${callback ? "idx" : "out"};
  `);
}

function batchReaderCache<B extends BatchReader | BatchCallback>(callback: boolean, spans: boolean) {
  const readers = new Map<string, B | null>();
  const byHeaders = new WeakMap<readonly string[], Map<string, B | null>>();
  return (width: number, masks: SpanMaskState, headers?: readonly string[]): B | null => {
    if (width > 32 || (headers && (headers.length !== width || headers.includes("__proto__")))) return null;
    const shape = `${width}|${masks.otherMask}|${masks.numMask}|${masks.boolMask}`;
    let local: Map<string, B | null> | undefined;
    if (headers) {
      local = byHeaders.get(headers);
      if (!local) byHeaders.set(headers, local = new Map());
      const cached = local.get(shape);
      if (cached !== undefined) return cached;
    }
    const key = headers ? shape + JSON.stringify(headers) : shape;
    let reader = readers.get(key);
    if (reader === undefined) {
      try {
        reader = compileBatchReader(width, spans, masks, headers, callback) as B;
      } catch {
        reader = null; // CSP can disallow compilation.
      }
      if (readers.size >= 64) readers.delete(readers.keys().next().value!);
      readers.set(key, reader);
    }
    local?.set(shape, reader);
    return reader;
  };
}

const spanReader = /* @__PURE__ */ batchReaderCache<BatchReader>(false, true);
const packedReader = /* @__PURE__ */ batchReaderCache<BatchReader>(false, false);
const spanCallback = /* @__PURE__ */ batchReaderCache<BatchCallback>(true, true);
const packedCallback = /* @__PURE__ */ batchReaderCache<BatchCallback>(true, false);

export interface SpanMaskState {
  otherMask: number;
  numMask: number;
  boolMask: number;
}

function resolveSpanMasks(
  batch: SpanBatch,
  maskState?: SpanMaskState
): SpanMaskState {
  const otherMask = batch.otherMask ?? (batch.other.length ? -1 : 0);
  const numMask = batch.numMask ?? (batch.nums ? -1 : 0);
  const boolMask = batch.boolMask ?? 0;
  if (!maskState) return { otherMask, numMask, boolMask };
  maskState.otherMask |= otherMask;
  if (numMask) maskState.numMask |= numMask;
  if (boolMask) maskState.boolMask |= boolMask;
  return maskState;
}

function selectReader<B extends BatchReader | BatchCallback>(
  batch: Batch, headers: readonly string[] | undefined, masks: SpanMaskState | undefined,
  spans: (width: number, masks: SpanMaskState, headers?: readonly string[]) => B | null,
  lengths: typeof spans
): B | null {
  return "spans" in batch
    ? spans(batch.width, resolveSpanMasks(batch, masks), headers)
    : lengths(batch.width, { otherMask: Number(batch.other.length > 0), numMask: 0, boolMask: 0 }, headers);
}

function decodeFallback<T>(
  batch: Batch, buildRow: ((values: unknown[]) => unknown) | undefined, onRow: (row: T, index: number) => void, idx: number
): number {
  const { text, other, width } = batch;
  const spans = "spans" in batch;
  const vector = spans ? batch.spans : batch.lengths;
  const count = vector.length / width;
  const scratch = buildRow ? new Array<unknown>(width) : undefined;
  let index = 0, offset = 0, num = 0, next = 0;
  for (let r = 0; r < count; r++) {
    const row = scratch ?? new Array<unknown>(width);
    for (let c = 0; c < width; c++) {
      const value = vector[index++]!;
      if (!spans) {
        row[c] = value === 65535 ? other[next++] : text.slice(offset, offset += value);
      } else if (value === SPAN_NUM) row[c] = batch.nums![num++];
      else if (value === SPAN_OTHER_LEN) row[c] = other[next++];
      else if (value === SPAN_TRUE || value === SPAN_FALSE) row[c] = value === SPAN_TRUE;
      else {
        const start = value >>> 14;
        row[c] = text.slice(start, start + (value & SPAN_OTHER_LEN));
      }
    }
    onRow((buildRow ? buildRow(row) : row) as T, idx++);
  }
  return idx;
}

export function materializeBatch<T>(
  batch: T[] | PackedRows | SpanBatch,
  buildRow?: (values: unknown[]) => unknown,
  headers?: readonly string[],
  maskState?: SpanMaskState,
  target?: T[]
): T[] {
  if (Array.isArray(batch)) {
    if (!buildRow && !target) return batch;
    const out = target ?? batch;
    const base = target?.length ?? 0;
    for (let i = 0; i < batch.length; i++) {
      out[base + i] = buildRow ? buildRow(batch[i] as unknown[]) as T : batch[i]!;
    }
    return out;
  }

  const reader = selectReader(batch, headers, maskState, spanReader, packedReader);
  if (reader) return reader(batch, target) as T[];
  const size = "spans" in batch ? batch.spans.length : batch.lengths.length;
  const out = target ?? new Array<T>(size / batch.width);
  decodeFallback<T>(batch, buildRow, (row, i) => { out[i] = row; }, target?.length ?? 0);
  return out;
}

export function emitBatchWithCallback<T>(
  batch: T[] | PackedRows | SpanBatch,
  cb: (row: T, idx: number) => void,
  startIdx: number,
  buildRow?: (values: unknown[]) => unknown,
  headers?: readonly string[],
  maskState?: SpanMaskState
): number {
  let idx = startIdx;
  if (Array.isArray(batch)) {
    if (buildRow) {
      for (let j = 0; j < batch.length; j++) cb(buildRow(batch[j] as unknown[]) as T, idx++);
    } else {
      for (let j = 0; j < batch.length; j++) cb(batch[j]!, idx++);
    }
    return idx;
  }
  const runner = selectReader(batch, headers, maskState, spanCallback, packedCallback);
  return runner ? runner(batch, cb as (r: unknown, i: number) => void, idx) : decodeFallback<T>(batch, buildRow, cb, idx);
}
