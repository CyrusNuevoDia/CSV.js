import { encodeToString, type ClientCSVEncodeInput, type ClientCSVOptions } from "./pool";

export function stringify(
  data: ClientCSVEncodeInput,
  options?: ClientCSVOptions
): Promise<string> {
  return encodeToString(data, options);
}
