export const CELL_DELIMITERS = [",", ";", "\t", "|", "^"] as const;
export const LINE_DELIMITERS = ["\r\n", "\r", "\n"] as const;

const SAMPLE_BYTE_LIMIT = 8192;
const SAMPLE_LINE_LIMIT = 20;

export function detectLineDelimiter(text: string): string {
  const limit = Math.min(text.length, SAMPLE_BYTE_LIMIT);
  let inQuotes = false;

  for (let i = 0; i < limit; i++) {
    const ch = text.charCodeAt(i);
    if (ch === 34) {
      if (inQuotes && i + 1 < limit && text.charCodeAt(i + 1) === 34) {
        i++;
      } else {
        inQuotes = !inQuotes;
      }
      continue;
    }
    if (inQuotes) continue;
    if (ch === 13) {
      return i + 1 < text.length && text.charCodeAt(i + 1) === 10 ? "\r\n" : "\r";
    }
    if (ch === 10) {
      return "\n";
    }
  }

  return "\r\n";
}

export function detectLineDelimiterBytes(bytes: Uint8Array): string {
  const limit = Math.min(bytes.length, SAMPLE_BYTE_LIMIT);
  let inQuotes = false;

  for (let i = 0; i < limit; i++) {
    const b = bytes[i]!;
    if (b === 34) {
      if (inQuotes && i + 1 < limit && bytes[i + 1] === 34) {
        i++;
      } else {
        inQuotes = !inQuotes;
      }
      continue;
    }
    if (inQuotes) continue;
    if (b === 13) {
      return i + 1 < bytes.length && bytes[i + 1] === 10 ? "\r\n" : "\r";
    }
    if (b === 10) {
      return "\n";
    }
  }

  return "\r\n";
}

const DELIM_CODES = [44, 59, 9, 124, 94] as const; // , ; \t | ^

// 0 = not a candidate delimiter; 1..5 = slot index + 1 in CELL_DELIMITERS
const DELIM_MAP = new Uint8Array(128);
for (let i = 0; i < DELIM_CODES.length; i++) {
  DELIM_MAP[DELIM_CODES[i]!] = i + 1;
}

const SCRATCH_TOTALS = new Int32Array(5);
const SCRATCH_LINE_COUNTS = new Int32Array(5);
const SCRATCH_FIRST_LINE_COUNTS = new Int32Array(5);
const SCRATCH_CONSISTENT_LINES = new Int32Array(5);

function pickBestDelimiter(
  totals: Int32Array,
  consistentLines: Int32Array,
  lineCount: number
): string {
  let bestIdx = 0;
  let bestScore = -1;

  for (let i = 0; i < DELIM_CODES.length; i++) {
    const total = totals[i]!;
    if (total === 0) continue;
    // Reward delimiters that appear consistently across lines over raw count
    const consistency = consistentLines[i]!;
    const score = lineCount > 1 ? consistency * 1_000_000 + total : total;
    if (score > bestScore) {
      bestScore = score;
      bestIdx = i;
    }
  }

  return CELL_DELIMITERS[bestIdx]!;
}

function recordDelimiterLine(
  linesSeen: number,
  lineCounts: Int32Array,
  firstLineCounts: Int32Array,
  consistentLines: Int32Array
): void {
  if (linesSeen === 0) {
    for (let k = 0; k < 5; k++) {
      const c = lineCounts[k]!;
      firstLineCounts[k] = c;
      if (c > 0) consistentLines[k] = 1;
    }
  } else {
    for (let k = 0; k < 5; k++) {
      const c = lineCounts[k]!;
      if (c > 0 && c === firstLineCounts[k]) {
        consistentLines[k]!++;
      }
    }
  }
}

export function detectCellDelimiter(text: string, _lineDelimiter: string): string {
  const limit = Math.min(text.length, SAMPLE_BYTE_LIMIT);
  // A sample with no alternative candidate can only score comma or fall back to it.
  if (!/[;\t|^]/.test(text.slice(0, limit))) return ",";
  const totals = SCRATCH_TOTALS;
  const lineCounts = SCRATCH_LINE_COUNTS;
  const firstLineCounts = SCRATCH_FIRST_LINE_COUNTS;
  const consistentLines = SCRATCH_CONSISTENT_LINES;
  totals.fill(0);
  lineCounts.fill(0);
  firstLineCounts.fill(0);
  consistentLines.fill(0);

  let inQuotes = false;
  let linesSeen = 0;

  for (let i = 0; i < limit; i++) {
    const ch = text.charCodeAt(i);
    if (ch === 34) {
      if (inQuotes && i + 1 < limit && text.charCodeAt(i + 1) === 34) {
        i++;
      } else {
        inQuotes = !inQuotes;
      }
      continue;
    }
    if (inQuotes || ch >= 128) continue;

    const slot = DELIM_MAP[ch]!;
    if (slot !== 0) {
      const idx = slot - 1;
      totals[idx]!++;
      lineCounts[idx]!++;
    } else if (ch === 13 || ch === 10) {
      if (ch === 13 && i + 1 < limit && text.charCodeAt(i + 1) === 10) {
        i++;
      }
      recordDelimiterLine(linesSeen, lineCounts, firstLineCounts, consistentLines);
      lineCounts.fill(0);
      linesSeen++;
      if (linesSeen >= SAMPLE_LINE_LIMIT) break;
    }
  }

  // Account for last partial line if no trailing newline
  if (linesSeen < SAMPLE_LINE_LIMIT) {
    for (let k = 0; k < 5; k++) {
      if (lineCounts[k]! > 0) {
        recordDelimiterLine(linesSeen, lineCounts, firstLineCounts, consistentLines);
        linesSeen++;
        break;
      }
    }
  }

  return pickBestDelimiter(totals, consistentLines, linesSeen);
}

export function detectCellDelimiterBytes(bytes: Uint8Array, _lineDelimiter: string): string {
  const limit = Math.min(bytes.length, SAMPLE_BYTE_LIMIT);
  const totals = SCRATCH_TOTALS;
  const lineCounts = SCRATCH_LINE_COUNTS;
  const firstLineCounts = SCRATCH_FIRST_LINE_COUNTS;
  const consistentLines = SCRATCH_CONSISTENT_LINES;
  totals.fill(0);
  lineCounts.fill(0);
  firstLineCounts.fill(0);
  consistentLines.fill(0);

  let inQuotes = false;
  let linesSeen = 0;

  for (let i = 0; i < limit; i++) {
    const b = bytes[i]!;
    if (b === 34) {
      if (inQuotes && i + 1 < limit && bytes[i + 1] === 34) {
        i++;
      } else {
        inQuotes = !inQuotes;
      }
      continue;
    }
    if (inQuotes || b >= 128) continue;

    const slot = DELIM_MAP[b]!;
    if (slot !== 0) {
      const idx = slot - 1;
      totals[idx]!++;
      lineCounts[idx]!++;
    } else if (b === 13 || b === 10) {
      if (b === 13 && i + 1 < limit && bytes[i + 1] === 10) {
        i++;
      }
      recordDelimiterLine(linesSeen, lineCounts, firstLineCounts, consistentLines);
      lineCounts.fill(0);
      linesSeen++;
      if (linesSeen >= SAMPLE_LINE_LIMIT) break;
    }
  }

  if (linesSeen < SAMPLE_LINE_LIMIT) {
    for (let k = 0; k < 5; k++) {
      if (lineCounts[k]! > 0) {
        recordDelimiterLine(linesSeen, lineCounts, firstLineCounts, consistentLines);
        linesSeen++;
        break;
      }
    }
  }

  return pickBestDelimiter(totals, consistentLines, linesSeen);
}
