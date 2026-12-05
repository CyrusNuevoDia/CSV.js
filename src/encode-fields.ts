import type { ResolvedEncodeOptions } from "./types";

const QUOTE_REGEX = /"/g;

export function extractObjectKeys(
  sample: unknown,
  header: ResolvedEncodeOptions["header"],
  arrayRows = Array.isArray(sample),
  explicitObjectKeys?: readonly string[] | null
): string[] | null {
  if (arrayRows || sample == null || typeof sample !== "object") return null;
  const keys = explicitObjectKeys ?? (Array.isArray(header) ? header : undefined);
  return keys === undefined ? Object.keys(sample) : keys.slice();
}

export function escapeQuotes(str: string): string {
  const first = str.indexOf('"');
  if (first === -1) return str;
  const second = str.indexOf('"', first + 1);
  if (second === -1) return str.slice(0, first + 1) + str.slice(first);
  if (str.indexOf('"', second + 1) === -1) {
    return str.slice(0, first + 1) + str.slice(first, second + 1) + str.slice(second);
  }
  return str.replace(QUOTE_REGEX, '""');
}

export function encodeHeaderRow(headers: readonly string[], delim: string): string {
  if (headers.length === 0) return "";
  const boundary = '"' + delim + '"';
  let line = '"' + escapeQuotes(String(headers[0]!));
  for (let i = 1; i < headers.length; i++) {
    line += boundary + escapeQuotes(String(headers[i]!));
  }
  return line + '"';
}

export function escapeTemplateText(s: string): string {
  // A template preserves LF and Unicode line separators, but normalizes bare CR.
  return s.replace(/[\\`$]/g, "\\$&").replace(/\r/g, "\\r");
}
