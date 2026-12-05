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
