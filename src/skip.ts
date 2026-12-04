export interface SkipState {
  offset: number;
  remaining: number;
  inQuote: boolean;
  pendingCR: boolean;
}

/**
 * Quote-aware skipper for the first `remaining` physical CSV rows in a string.
 * Supports LF, CRLF, CR (including split CR/LF across stream chunks), and custom line delimiters.
 */
export function skipRowsString(
  text: string,
  remaining: number,
  inQuote = false,
  pendingCR = false,
  lineDelimiter?: string
): SkipState {
  const len = text.length;
  let i = 0;

  if (pendingCR && i < len && text.charCodeAt(i) === 10) {
    i++;
    pendingCR = false;
  } else {
    pendingCR = false;
  }

  if (remaining <= 0) {
    return { offset: i, remaining: 0, inQuote, pendingCR };
  }

  const customLine =
    lineDelimiter && lineDelimiter !== "\n" && lineDelimiter !== "\r\n" && lineDelimiter !== "\r"
      ? lineDelimiter
      : undefined;

  if (customLine) {
    const cLen = customLine.length;
    const c0 = customLine.charCodeAt(0);
    while (i < len && remaining > 0) {
      const ch = text.charCodeAt(i);
      if (ch === 34) {
        inQuote = !inQuote;
        i++;
      } else if (!inQuote && ch === c0 && text.startsWith(customLine, i)) {
        i += cLen;
        remaining--;
      } else {
        i++;
      }
    }
    return { offset: i, remaining, inQuote, pendingCR: false };
  }

  while (i < len && remaining > 0) {
    const ch = text.charCodeAt(i);
    if (ch === 34) {
      inQuote = !inQuote;
      i++;
    } else if (!inQuote && ch === 10) {
      i++;
      remaining--;
    } else if (!inQuote && ch === 13) {
      i++;
      if (i < len) {
        if (text.charCodeAt(i) === 10) i++;
      } else {
        pendingCR = true;
      }
      remaining--;
    } else {
      i++;
    }
  }

  return { offset: i, remaining, inQuote, pendingCR };
}

/**
 * Quote-aware skipper for the first `remaining` physical CSV rows in a Uint8Array.
 * Supports LF, CRLF, CR (including split CR/LF across stream chunks), and custom ASCII line delimiters.
 */
export function skipRowsBytes(
  bytes: Uint8Array,
  remaining: number,
  inQuote = false,
  pendingCR = false,
  lineDelimiter?: string
): SkipState {
  const len = bytes.length;
  let i = 0;

  if (pendingCR && i < len && bytes[i] === 10) {
    i++;
    pendingCR = false;
  } else {
    pendingCR = false;
  }

  if (remaining <= 0) {
    return { offset: i, remaining: 0, inQuote, pendingCR };
  }

  const customLine =
    lineDelimiter && lineDelimiter !== "\n" && lineDelimiter !== "\r\n" && lineDelimiter !== "\r"
      ? new TextEncoder().encode(lineDelimiter)
      : undefined;

  if (customLine) {
    const cLen = customLine.length;
    const c0 = customLine[0]!;
    while (i < len && remaining > 0) {
      const b = bytes[i]!;
      if (b === 34) {
        inQuote = !inQuote;
        i++;
      } else if (!inQuote && b === c0 && i + cLen <= len) {
        let match = true;
        for (let k = 1; k < cLen; k++) {
          if (bytes[i + k] !== customLine[k]) {
            match = false;
            break;
          }
        }
        if (match) {
          i += cLen;
          remaining--;
        } else {
          i++;
        }
      } else {
        i++;
      }
    }
    return { offset: i, remaining, inQuote, pendingCR: false };
  }

  while (i < len && remaining > 0) {
    const b = bytes[i]!;
    if (b === 34) {
      inQuote = !inQuote;
      i++;
    } else if (!inQuote && b === 10) {
      i++;
      remaining--;
    } else if (!inQuote && b === 13) {
      i++;
      if (i < len) {
        if (bytes[i] === 10) i++;
      } else {
        pendingCR = true;
      }
      remaining--;
    } else {
      i++;
    }
  }

  return { offset: i, remaining, inQuote, pendingCR };
}
