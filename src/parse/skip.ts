export interface SkipState {
  offset: number;
  remaining: number;
  inQuote: boolean;
  pendingCR: boolean;
}

function isCustomLine(line: string | undefined): line is string {
  return !!line && line !== "\n" && line !== "\r" && line !== "\r\n";
}

function skipCustom(
  length: number, width: number, offset: number, remaining: number, inQuote: boolean,
  isQuote: (offset: number) => boolean, matchesLine: (offset: number) => boolean
): SkipState {
  while (offset < length && remaining > 0) {
    if (isQuote(offset)) inQuote = !inQuote;
    else if (!inQuote && matchesLine(offset)) {
      offset += width;
      remaining--;
      continue;
    }
    offset++;
  }
  return { offset, remaining, inQuote, pendingCR: false };
}

// Cache each native indexOf result. A long quoted field can jump over many
// newlines, while an input with no quotes needs only one quote search.
function skipStandard(
  length: number, offset: number, remaining: number, inQuote: boolean,
  nextQuote: (start: number) => number, nextLF: (start: number) => number, nextCR: (start: number) => number
): SkipState {
  let quote = -1, lf = -1, cr = -1;
  let pendingCR = false;
  while (offset < length && remaining > 0) {
    if (quote < offset) {
      quote = nextQuote(offset);
      if (quote < 0) quote = length;
    }
    if (inQuote) {
      if (quote === length) { offset = length; break; }
      offset = quote + 1;
      inQuote = false;
      continue;
    }
    if (lf < offset) {
      lf = nextLF(offset);
      if (lf < 0) lf = length;
    }
    if (cr < offset) {
      cr = nextCR(offset);
      if (cr < 0) cr = length;
    }
    offset = Math.min(quote, lf, cr);
    if (offset === length) break;
    if (offset === quote) inQuote = true;
    else {
      remaining--;
      if (offset === cr) {
        if (offset + 1 === length) pendingCR = true;
        else if (lf === offset + 1) offset++;
      }
    }
    offset++;
  }
  return { offset, remaining: Math.max(0, remaining), inQuote, pendingCR };
}

export function skipRowsString(
  text: string, remaining: number, inQuote = false, pendingCR = false, lineDelimiter?: string
): SkipState {
  const start = pendingCR && text.charCodeAt(0) === 10 ? 1 : 0;
  if (isCustomLine(lineDelimiter) && remaining > 0) {
    return skipCustom(text.length, lineDelimiter.length, start, remaining, inQuote,
      i => text.charCodeAt(i) === 34, i => text.startsWith(lineDelimiter, i));
  }
  return skipStandard(text.length, start, remaining, inQuote,
    i => text.indexOf('"', i), i => text.indexOf("\n", i), i => text.indexOf("\r", i));
}

export function skipRowsBytes(
  bytes: Uint8Array, remaining: number, inQuote = false, pendingCR = false, lineDelimiter?: string
): SkipState {
  const start = pendingCR && bytes[0] === 10 ? 1 : 0;
  if (isCustomLine(lineDelimiter) && remaining > 0) {
    const line = new TextEncoder().encode(lineDelimiter);
    const matchesLine = (i: number) => {
      if (bytes[i] !== line[0]) return false;
      for (let j = 1; j < line.length; j++) if (bytes[i + j] !== line[j]) return false;
      return true;
    };
    return skipCustom(bytes.length, line.length, start, remaining, inQuote, i => bytes[i] === 34, matchesLine);
  }
  return skipStandard(bytes.length, start, remaining, inQuote,
    i => bytes.indexOf(34, i), i => bytes.indexOf(10, i), i => bytes.indexOf(13, i));
}
