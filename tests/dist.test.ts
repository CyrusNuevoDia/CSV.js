import { describe, expect, test } from "bun:test";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";

const distDir = path.resolve(import.meta.dir, "..", "dist");
const require = createRequire(import.meta.url);

describe("dist bundle smoke tests", () => {
  test("ESM bundle (dist/index.mjs) exports class and static/named helpers", async () => {
    const mod = await import(path.join(distDir, "index.mjs"));
    const CSV = mod.default;
    expect(typeof CSV).toBe("function");
    expect(typeof mod.CSV).toBe("function");
    expect(typeof mod.parse).toBe("function");
    expect(typeof mod.encode).toBe("function");
    expect(typeof mod.forEach).toBe("function");

    expect(CSV.parse("a,b\n1,2", { header: true })).toEqual([{ a: 1, b: 2 }]);
    expect(mod.encode([{ a: 1, b: "x" }], { header: true })).toBe('"a","b"\r\n1,"x"');
  });

  test("CJS bundle (dist/index.cjs) exports constructor directly and supports destructuring", () => {
    const cjsPath = path.join(distDir, "index.cjs");
    delete require.cache[cjsPath];
    const CSV = require(cjsPath);
    expect(typeof CSV).toBe("function");
    expect(typeof CSV.parse).toBe("function");
    expect(typeof CSV.encode).toBe("function");
    expect(typeof CSV.forEach).toBe("function");

    expect(new CSV("a,b\n1,2", { header: true }).parse()).toEqual([{ a: 1, b: 2 }]);
    const { parse, encode } = CSV;
    expect(parse("1,2\n3,4")).toEqual([
      [1, 2],
      [3, 4],
    ]);
    expect(encode([[1, "hi"]])).toBe('1,"hi"');
  });

  test("Client ESM bundle (dist/client.mjs) and worker exist and parse inline", async () => {
    expect(fs.existsSync(path.join(distDir, "client-worker.mjs"))).toBe(true);
    const clientMod = await import(path.join(distDir, "client.mjs"));
    expect(typeof clientMod.parse).toBe("function");
    expect(typeof clientMod.stream).toBe("function");
    expect(typeof clientMod.terminateWorker).toBe("function");
    const rows = await clientMod.parse("a,b\n1,2", { header: true, worker: false });
    expect(rows).toEqual([{ a: 1, b: 2 }]);
  });

  test("TypeScript declaration files exist in dist/", () => {
    expect(fs.existsSync(path.join(distDir, "index.d.mts"))).toBe(true);
    expect(fs.existsSync(path.join(distDir, "index.d.cts"))).toBe(true);
    expect(fs.existsSync(path.join(distDir, "client.d.mts"))).toBe(true);
  });
});
