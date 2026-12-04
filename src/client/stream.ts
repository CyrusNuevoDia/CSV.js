import {
  stream as parse,
  streamEncodeBytes as bytes,
  type ClientCSVEncodeInput,
  type ClientCSVOptions,
} from "./pool";

export { parse, bytes };

export async function* stringify(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): AsyncIterableIterator<string> {
  const decoder = new TextDecoder("utf-8");
  for await (const chunk of bytes(data, options)) {
    const text = decoder.decode(chunk, { stream: true });
    if (text.length > 0) yield text;
  }
  const tail = decoder.decode();
  if (tail.length > 0) yield tail;
}
