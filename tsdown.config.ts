import { copyFileSync } from "node:fs";
import path from "node:path";
import { defineConfig, type UserConfig } from "tsdown";

const core = {
  index: "src/index.ts",
  parse: "src/parse/index.ts",
  stringify: "src/stringify.ts",
  bytes: "src/bytes.ts",
  stream: "src/stream.ts",
};

const common = {
  target: "es2022",
  fixedExtension: true,
  clean: false,
} satisfies UserConfig;

export default defineConfig([
  {
    ...common,
    entry: {
      ...core,
      client: "src/client/index.ts",
      "client-stream": "src/client/stream.ts",
      "parallel-web": "src/parallel/web.ts",
      "parallel-threads": "src/parallel/threads.ts",
    },
    format: "esm",
    platform: "neutral",
    deps: { neverBundle: [/^node:/] },
    // Preserve namespace imports so a downstream bundler can prune individual stream methods.
    plugins: [{
      name: "stream-namespace",
      resolveId(id, importer) {
        if (id !== "./stream") return;
        if (importer?.endsWith("/src/client/index.ts")) return { id: "./client-stream.mjs", external: true };
        if (importer?.endsWith("/src/index.ts")) return { id: "./stream.mjs", external: true };
      },
    }],
    dts: true,
    clean: true,
    onSuccess() {
      copyFileSync("src/parse/scanner.wasm", "dist/scanner.wasm");
      copyFileSync("src/encoder.wasm", "dist/encoder.wasm");
    },
  },
  // Cloudflare Workers ("workerd") ESM build using static .wasm imports (no runtime WebAssembly.Module compilation).
  {
    ...common,
    entry: core,
    outDir: "dist/workerd",
    format: "esm",
    platform: "neutral",
    deps: { neverBundle: [/^node:/] },
    plugins: [{
      name: "workerd-wasm",
      resolveId(id, importer) {
        if (id === "./stream" && importer?.endsWith("/src/index.ts")) {
          return { id: "./stream.mjs", external: true };
        }
        if (id === "./wasm-scanner-module" && importer?.endsWith("/src/parse/wasm-simd.ts")) {
          return path.resolve("src/parse/wasm-scanner-module.workerd.ts");
        }
        if (id === "./wasm-encode-module" && importer?.endsWith("/src/stringify.ts")) {
          return path.resolve("src/wasm-encode-module.workerd.ts");
        }
        if (id.endsWith("scanner.wasm")) {
          return { id: "../scanner.wasm", external: true };
        }
        if (id.endsWith("encoder.wasm")) {
          return { id: "../encoder.wasm", external: true };
        }
      },
    }],
    dts: false,
  },
  {
    ...common,
    entry: core,
    format: "cjs",
    platform: "node",
    dts: true,
    outputOptions: { exports: "named" },
  },
  // Consumers can copy either worker directly to the URL used by the pool.
  {
    ...common,
    entry: { "client-worker": "src/client/worker.ts" },
    format: "esm",
    platform: "browser",
    dts: false,
    minify: true,
  },
  {
    ...common,
    entry: { "parallel-threads-worker": "src/parallel/threads-worker.ts" },
    format: "esm",
    platform: "node",
    dts: false,
    minify: true,
  },
]);
