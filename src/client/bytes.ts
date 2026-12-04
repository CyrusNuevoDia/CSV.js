import { encodeToBytes, type ClientCSVEncodeInput, type ClientCSVOptions } from "./pool";

export function bytes(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): Promise<Uint8Array> {
  return encodeToBytes(data, options);
}
