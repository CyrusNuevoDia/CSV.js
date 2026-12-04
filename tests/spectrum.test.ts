import { describe, expect, test } from "bun:test";
import fs from "node:fs";
import path from "node:path";
import * as CSV from "../src/index";

const spectrumDir = path.join(import.meta.dir, "fixtures", "spectrum");

const SPECTRUM_CASES = [
  "comma_in_quotes",
  "empty",
  "empty_crlf",
  "escaped_quotes",
  "json",
  "location_coordinates",
  "newlines",
  "newlines_crlf",
  "quotes_and_newlines",
  "simple",
  "simple_crlf",
  "utf8",
] as const;

describe("csv-spectrum compliance suite", () => {
  for (const name of SPECTRUM_CASES) {
    const csvText = fs.readFileSync(path.join(spectrumDir, `${name}.csv`), "utf8");
    const csvBytes = fs.readFileSync(path.join(spectrumDir, `${name}.csv`));
    const expected = JSON.parse(
      fs.readFileSync(path.join(spectrumDir, `${name}.json`), "utf8")
    );

    test(`${name} (string)`, () => {
      expect(CSV.parse(csvText, { header: true, cast: false })).toEqual(expected);
    });

    test(`${name} (Uint8Array)`, () => {
      expect(CSV.parse(csvBytes, { header: true, cast: false })).toEqual(expected);
    });
  }
});
