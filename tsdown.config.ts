import { defineConfig } from "tsdown";

export default defineConfig([
  {
    entry: {
      index: "src/index.ts",
      parse: "src/parse/index.ts",
      stringify: "src/stringify.ts",
      bytes: "src/bytes.ts",
      stream: "src/stream.ts",
    },
    format: ["esm"],
    platform: "neutral",
    target: "es2022",
    dts: true,
    clean: true,
    fixedExtension: true,
  },
  {
    entry: {
      index: "src/index.ts",
      parse: "src/parse/index.ts",
      stringify: "src/stringify.ts",
      bytes: "src/bytes.ts",
      stream: "src/stream.ts",
    },
    format: ["cjs"],
    platform: "node",
    target: "es2022",
    dts: true,
    clean: false,
    fixedExtension: true,
    outputOptions: {
      exports: "named",
    },
  },
  {
    entry: { client: "src/client/index.ts" },
    format: ["esm"],
    platform: "browser",
    target: "es2022",
    dts: true,
    clean: false,
    fixedExtension: true,
  },
  {
    entry: { "client-worker": "src/client/worker.ts" },
    format: ["esm"],
    platform: "browser",
    target: "es2022",
    dts: false,
    clean: false,
    fixedExtension: true,
  },
]);
