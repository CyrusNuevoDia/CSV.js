import { describe, expect, test } from "bun:test";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { gzipSync } from "node:zlib";

const distDir = path.resolve(import.meta.dir, "..", "dist");
const require = createRequire(import.meta.url);

describe("dist bundle smoke tests", () => {
  test("ESM root bundle (dist/index.mjs) exports v1.0 named functions and stream namespace", async () => {
    const mod = await import(path.join(distDir, "index.mjs"));
    expect(mod.default).toBeUndefined();
    expect(mod.CSV).toBeUndefined();
    expect(mod.encode).toBeUndefined();
    expect(mod.forEach).toBeUndefined();

    expect(typeof mod.parse).toBe("function");
    expect(typeof mod.stringify).toBe("function");
    expect(typeof mod.bytes).toBe("function");
    expect(typeof mod.stream).toBe("object");
    expect(typeof mod.stream.parse).toBe("function");
    expect(typeof mod.stream.stringify).toBe("function");
    expect(typeof mod.stream.bytes).toBe("function");

    expect(mod.parse("a,b\n1,2")).toEqual([{ a: 1, b: 2 }]);
    expect(mod.parse("1,2\n3,4", { header: false })).toEqual([
      [1, 2],
      [3, 4],
    ]);
    expect(mod.stringify([{ a: 1, b: "x" }])).toBe('"a","b"\r\n1,"x"');
    expect(mod.bytes([{ a: 1, b: "x" }])).toEqual(new TextEncoder().encode('"a","b"\r\n1,"x"'));
    expect([...mod.stream.parse("a,b\n1,2")]).toEqual([{ a: 1, b: 2 }]);
    expect([...mod.stream.stringify([{ a: 1, b: "x" }])].join("")).toBe('"a","b"\r\n1,"x"');
    expect(Buffer.concat([...mod.stream.bytes([{ a: 1, b: "x" }])]).toString("utf8")).toBe(
      '"a","b"\r\n1,"x"'
    );
  });

  test("CJS root bundle (dist/index.cjs) exports v1.0 named functions and supports destructuring", () => {
    const cjsPath = path.join(distDir, "index.cjs");
    delete require.cache[cjsPath];
    const mod = require(cjsPath);
    expect(typeof mod.parse).toBe("function");
    expect(typeof mod.stringify).toBe("function");
    expect(typeof mod.bytes).toBe("function");
    expect(typeof mod.stream).toBe("object");
    expect(typeof mod.stream.parse).toBe("function");
    expect(typeof mod.stream.stringify).toBe("function");
    expect(typeof mod.stream.bytes).toBe("function");

    const { parse, stringify, bytes, stream } = mod;
    expect(parse("a,b\n1,2")).toEqual([{ a: 1, b: 2 }]);
    expect(parse("1,2\n3,4", { header: false })).toEqual([
      [1, 2],
      [3, 4],
    ]);
    expect(stringify([[1, "hi"]])).toBe('1,"hi"');
    expect(bytes([[1, "hi"]])).toEqual(new TextEncoder().encode('1,"hi"'));
    expect([...stream.parse("a,b\n1,2")]).toEqual([{ a: 1, b: 2 }]);
  });

  test("Subpath ESM & CJS bundles (parse, stringify, bytes, stream) work independently", async () => {
    const parseEsm = await import(path.join(distDir, "parse.mjs"));
    expect(typeof parseEsm.parse).toBe("function");
    expect(typeof parseEsm.parseBytes).toBe("function");
    expect(typeof parseEsm.parseString).toBe("function");
    expect(typeof parseEsm.detectDelimiter).toBe("function");
    expect(typeof parseEsm.detectNewline).toBe("function");
    expect(parseEsm.parse("a,b\n1,2")).toEqual([{ a: 1, b: 2 }]);
    expect(parseEsm.detectDelimiter("a;b\n1;2")).toBe(";");
    expect(parseEsm.detectNewline("a,b\r\n1,2")).toBe("\r\n");

    const parseCjsPath = path.join(distDir, "parse.cjs");
    delete require.cache[parseCjsPath];
    const parseCjs = require(parseCjsPath);
    expect(parseCjs.parseString("a,b\n1,2")).toEqual([{ a: 1, b: 2 }]);
    expect(parseCjs.parseBytes(new TextEncoder().encode("a,b\n1,2"))).toEqual([{ a: 1, b: 2 }]);

    const stringifyEsm = await import(path.join(distDir, "stringify.mjs"));
    expect(typeof stringifyEsm.stringify).toBe("function");
    expect(stringifyEsm.stringify([{ a: 1 }])).toBe('"a"\r\n1');

    const stringifyCjsPath = path.join(distDir, "stringify.cjs");
    delete require.cache[stringifyCjsPath];
    const stringifyCjs = require(stringifyCjsPath);
    expect(stringifyCjs.stringify([[1, "x"]])).toBe('1,"x"');

    const bytesEsm = await import(path.join(distDir, "bytes.mjs"));
    expect(typeof bytesEsm.bytes).toBe("function");
    expect(bytesEsm.bytes([{ a: 1 }])).toEqual(new TextEncoder().encode('"a"\r\n1'));

    const bytesCjsPath = path.join(distDir, "bytes.cjs");
    delete require.cache[bytesCjsPath];
    const bytesCjs = require(bytesCjsPath);
    expect(bytesCjs.bytes([[1, "x"]])).toEqual(new TextEncoder().encode('1,"x"'));

    const streamEsm = await import(path.join(distDir, "stream.mjs"));
    expect(typeof streamEsm.parse).toBe("function");
    expect(typeof streamEsm.stringify).toBe("function");
    expect(typeof streamEsm.bytes).toBe("function");
    expect([...streamEsm.parse("a,b\n1,2")]).toEqual([{ a: 1, b: 2 }]);
    expect([...streamEsm.stringify([{ a: 1 }])].join("")).toBe('"a"\r\n1');
    expect(Buffer.concat([...streamEsm.bytes([{ a: 1 }])]).toString("utf8")).toBe('"a"\r\n1');

    const streamCjsPath = path.join(distDir, "stream.cjs");
    delete require.cache[streamCjsPath];
    const streamCjs = require(streamCjsPath);
    expect([...streamCjs.parse("a,b\n1,2")]).toEqual([{ a: 1, b: 2 }]);
  });

  test("Client ESM bundle (dist/client.mjs) and worker exist and expose v1.0 API", async () => {
    expect(fs.existsSync(path.join(distDir, "client-worker.mjs"))).toBe(true);
    const clientMod = await import(path.join(distDir, "client.mjs"));
    expect(typeof clientMod.parse).toBe("function");
    expect(typeof clientMod.stringify).toBe("function");
    expect(typeof clientMod.bytes).toBe("function");
    expect(typeof clientMod.stream).toBe("object");
    expect(typeof clientMod.stream.parse).toBe("function");
    expect(typeof clientMod.stream.stringify).toBe("function");
    expect(typeof clientMod.stream.bytes).toBe("function");
    expect(typeof clientMod.terminateWorker).toBe("function");

    const rows = await clientMod.parse("a,b\n1,2", { worker: false });
    expect(rows).toEqual([{ a: 1, b: 2 }]);
    expect(await clientMod.stringify([{ a: 1, b: 2 }], { worker: false })).toBe('"a","b"\r\n1,2');
    expect(await clientMod.bytes([{ a: 1, b: 2 }], { worker: false })).toEqual(
      new TextEncoder().encode('"a","b"\r\n1,2')
    );
  });

  test("TypeScript declaration files exist in dist/ for all entrypoints", () => {
    for (const base of ["index", "parse", "stringify", "bytes", "stream"]) {
      expect(fs.existsSync(path.join(distDir, `${base}.d.mts`))).toBe(true);
      expect(fs.existsSync(path.join(distDir, `${base}.d.cts`))).toBe(true);
    }
    expect(fs.existsSync(path.join(distDir, "client.d.mts"))).toBe(true);
  });
});

type ConsumerFixture = [
  packageName: string,
  operation: string,
  input: string,
  engine: "text" | "scan" | "encode",
  maxGzipBytes?: number,
];

const pkgName = (
  JSON.parse(fs.readFileSync(path.resolve(distDir, "..", "package.json"), "utf8")) as {
    name: string;
  }
).name;

// The relative budgets cut the original Bun browser bundles by 30% for generic
// parse and 35% for client parse and stringify, measured with gzip level 9.
const consumerFixtures: ConsumerFixture[] = [
  [pkgName, "stringify", "rows", "encode", 7999],
  [pkgName, "bytes", "rows", "encode", 8499],
  [pkgName, "parse", "input", "scan", Math.floor(34_648 * 0.7)],
  [pkgName, "stream.parse", "input", "scan"],
  [pkgName, "stream.stringify", "rows", "encode"],
  [`${pkgName}/stringify`, "stringify", "rows", "encode", 7999],
  [`${pkgName}/bytes`, "bytes", "rows", "encode", 8499],
  [`${pkgName}/parse`, "parse", "input", "scan", Math.floor(34_644 * 0.7)],
  [`${pkgName}/parse`, "parseString", "input", "text", 9999],
  [`${pkgName}/parse`, "parseBytes", "input", "scan"],
  [`${pkgName}/stream`, "parse", "input", "scan"],
  [`${pkgName}/stream`, "stringify", "rows", "encode"],
  [`${pkgName}/stream`, "bytes", "rows", "encode"],
  [`${pkgName}/client`, "parse", "file", "scan", Math.floor(44_422 * 0.65)],
  [`${pkgName}/client`, "stringify", "rows", "encode", Math.floor(18_564 * 0.65)],
  [`${pkgName}/client`, "bytes", "rows", "encode"],
  [`${pkgName}/client`, "stream.parse", "file", "scan"],
  [`${pkgName}/client`, "stream.stringify", "rows", "encode"],
];

function embeddedWASMExports(bundle: string): string[] {
  // Match the WASM magic and version bytes, then inspect the modules directly.
  // This catches an emitted payload even if the calls into it were removed.
  const binaries = bundle.matchAll(
    /\[\s*0,\s*97,\s*115,\s*109,\s*1,\s*0,\s*0,\s*0,(?:\s*\d+,)*\s*\d+\s*\]/g
  );
  return Array.from(binaries).flatMap(([literal]) => {
    const bytes = Uint8Array.from(JSON.parse(literal));
    return WebAssembly.Module.exports(new WebAssembly.Module(bytes)).map(({ name }) => name);
  });
}

describe("browser consumer bundles", () => {
  for (const [packageName, operation, input, engine, maxGzipBytes] of consumerFixtures) {
    test(`${packageName} tree-shakes a standalone ${operation} consumer`, async () => {
      // Resolve the package's published exports from a virtual consumer entrypoint.
      const entrypoint = path.resolve(distDir, "..", "consumer.mjs");
      const namespace = operation.startsWith("stream.");
      const binding = namespace ? "stream" : operation;
      const { outputs } = await Bun.build({
        entrypoints: [entrypoint],
        files: {
          [entrypoint]: `import { ${binding} } from "${packageName}";\nconsole.log(${operation}(${input}));\n`,
        },
        target: "browser",
        minify: true,
      });
      expect(outputs).toHaveLength(1);
      const bundle = await outputs[0]!.text();
      const wasmExports = embeddedWASMExports(bundle);
      const usesClient = packageName === `${pkgName}/client`;

      expect(wasmExports.includes("scan")).toBe(engine === "scan");
      expect(wasmExports.includes("encode")).toBe(engine === "encode");
      expect(bundle.includes("Unknown cast type:")).toBe(engine !== "encode");
      expect(bundle.includes("Unknown encode cast type:")).toBe(engine === "encode");
      expect(/\bnew Worker\(/.test(bundle)).toBe(usesClient);
      expect(bundle).not.toMatch(/node:worker_threads|parallel-threads-worker\.mjs/);
      expect(wasmExports).not.toContain("packChunk");
      expect(wasmExports).not.toContain("packAllF64");
      if (usesClient) {
        expect(bundle.includes('"encode-result"')).toBe(engine === "encode");
        if (engine === "encode") expect(bundle).not.toMatch(/["'](?:parse-result|stream-batch|slice-unsafe)["']/);
      }
      if (!usesClient || engine === "encode") {
        expect(bundle).not.toMatch(/\bgetBytes\(/);
        expect(bundle.includes(".getReader()")).toBe(
          (namespace || packageName === `${pkgName}/stream`) && engine === "scan"
        );
      }
      if (engine === "text") {
        expect(wasmExports).toEqual([]);
        expect(bundle).not.toContain("WebAssembly.");
        expect(bundle).not.toContain("s,b,cs,tl,t,ec,cur,out,cb");
        expect(bundle).not.toMatch(/new TextDecoder\(["']latin1["']\)/);
      }
      if (maxGzipBytes !== undefined) {
        expect(gzipSync(bundle, { level: 9 }).byteLength).toBeLessThanOrEqual(maxGzipBytes);
      }
    });
  }
});

describe("workerd (Cloudflare Workers) static WASM build", () => {
  test("ships valid static .wasm binaries and workerd entrypoints without runtime WASM compilation", () => {
    const scannerWasm = fs.readFileSync(path.join(distDir, "scanner.wasm"));
    const encoderWasm = fs.readFileSync(path.join(distDir, "encoder.wasm"));
    expect(WebAssembly.validate(scannerWasm)).toBe(true);
    expect(WebAssembly.validate(encoderWasm)).toBe(true);
    expect(WebAssembly.Module.exports(new WebAssembly.Module(scannerWasm)).map((e) => e.name)).toContain("scan");
    expect(WebAssembly.Module.exports(new WebAssembly.Module(encoderWasm)).map((e) => e.name)).toContain("encode");

    const workerdDir = path.join(distDir, "workerd");
    for (const entry of ["index.mjs", "parse.mjs", "stringify.mjs", "bytes.mjs", "stream.mjs"]) {
      expect(fs.existsSync(path.join(workerdDir, entry))).toBe(true);
    }

    const workerdFiles = fs.readdirSync(workerdDir).filter((f) => f.endsWith(".mjs"));
    let seesScannerImport = false;
    let seesEncoderImport = false;
    for (const file of workerdFiles) {
      const code = fs.readFileSync(path.join(workerdDir, file), "utf8");
      expect(code).not.toContain("new WebAssembly.Module");
      expect(embeddedWASMExports(code)).toEqual([]);
      if (code.includes('"../scanner.wasm"')) seesScannerImport = true;
      if (code.includes('"../encoder.wasm"')) seesEncoderImport = true;
    }
    expect(seesScannerImport).toBe(true);
    expect(seesEncoderImport).toBe(true);
  });

  test("workerd export conditions resolve static .wasm modules cleanly for standalone consumers", async () => {
    const entrypoint = path.resolve(distDir, "..", "workerd-consumer.mjs");
    for (const [subpath, binding, call, expectedWasm, forbiddenWasm] of [
      [`${pkgName}/parse`, "parse", "parse(input)", "scanner.wasm", "encoder.wasm"],
      [`${pkgName}/stringify`, "stringify", "stringify(rows)", "encoder.wasm", "scanner.wasm"],
      [`${pkgName}/bytes`, "bytes", "bytes(rows)", "encoder.wasm", "scanner.wasm"],
      [`${pkgName}/stream`, "parse", "parse(input)", "scanner.wasm", "encoder.wasm"],
    ] as const) {
      const { outputs } = await Bun.build({
        entrypoints: [entrypoint],
        files: {
          [entrypoint]: `import { ${binding} } from "${subpath}";\nconsole.log(${call});\n`,
        },
        conditions: ["workerd"],
        external: ["*.wasm"],
        minify: true,
      });
      expect(outputs).toHaveLength(1);
      const bundle = await outputs[0]!.text();
      expect(bundle).not.toContain("new WebAssembly.Module");
      expect(embeddedWASMExports(bundle)).toEqual([]);
      expect(bundle).toContain(expectedWasm);
      expect(bundle).not.toContain(forbiddenWasm);
    }
  });
});
