import { streamEncodeBytes as bytes } from "./encode";
import type { ClientCSVEncodeInput, ClientCSVOptions } from "./types";

export { stream as parse } from "./parse";
export { bytes };

export async function* stringify(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): AsyncIterableIterator<string> {
  const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
  for await (const chunk of bytes(data, options)) {
    const text = decoder.decode(chunk, { stream: true });
    if (text.length > 0) yield text;
  }
  const tail = decoder.decode();
  if (tail.length > 0) yield tail;
}
