import { defineConfig } from "tsdown";

export default defineConfig([
  {
    entry: { index: "src/index.ts" },
    format: ["esm"],
    platform: "neutral",
    target: "es2022",
    dts: true,
    clean: true,
    fixedExtension: true,
  },
  {
    entry: { index: "src/index.ts" },
    format: ["cjs"],
    platform: "node",
    target: "es2022",
    dts: true,
    clean: false,
    fixedExtension: true,
    outputOptions: {
      exports: "named",
    },
    footer: {
      js: "module.exports = Object.assign(exports.default, exports);",
    },
  },
  {
    entry: { client: "src/client.ts" },
    format: ["esm"],
    platform: "browser",
    target: "es2022",
    dts: true,
    clean: false,
    fixedExtension: true,
  },
  {
    entry: { "client-worker": "src/client-worker.ts" },
    format: ["esm"],
    platform: "browser",
    target: "es2022",
    dts: false,
    clean: false,
    fixedExtension: true,
  },
]);
