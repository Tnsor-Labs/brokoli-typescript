/** Tasks as `task` nodes: ports, interface, bundle and entry module.
 * tests/integration/task-nodes.test.ts runs them on a real server. */

import { describe, expect, test } from "bun:test";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { APIError, Client, output, OutputRef, Pipeline, PipelineError, schema, validatePipeline } from "../src";
import type { FileInfo, Row, TaskBundle } from "../src";
import { sha256 } from "../src/bundle";
import { interfaceDigest } from "../src/tasknode";

function started() {
  const p = new Pipeline("p", { pipelineId: "p" });
  return { p, rows: p.sourceFile("In", { path: "in.csv" }) };
}
const node = (p: Pipeline, name: string) => p.toJSON().nodes.find((n) => n.name === name)!;
const split = (rows: Row[]) => ({ orders: rows.slice(0, 1), refunds: rows.slice(1) });

function files(bundle: TaskBundle): Record<string, string> {
  const tar = gunzipSync(bundle.archive);
  const found: Record<string, string> = {};
  for (let at = 0; tar[at]; ) {
    const text = (from: number, length: number) => tar.toString("latin1", at + from, at + from + length).replace(/\0.*$/s, "");
    const size = parseInt(text(124, 12), 8);
    const header = [...tar.subarray(at, at + 512)].fill(32, 148, 156); // a reader refuses another checksum
    expect(parseInt(text(148, 8), 8)).toBe(header.reduce((sum, byte) => sum + byte, 0));
    found[text(0, 100)] = tar.toString("utf8", at + 512, at + 512 + size);
    at += 512 + Math.ceil(size / 512) * 512;
  }
  return found;
}

/** Call the entry of a bundle, as the server does. */
async function call(bundle: TaskBundle, given: Record<string, unknown>): Promise<any> {
  const dir = mkdtempSync(join(tmpdir(), "brk-entry-"));
  try {
    writeFileSync(join(dir, "brokoli_entry.mjs"), files(bundle)["brokoli_entry.mjs"]!);
    return await (await import(join(dir, "brokoli_entry.mjs"))).brokoli_task(given);
  } finally {
    rmSync(dir, { recursive: true });
  }
}
async function all(rows: AsyncIterable<Row> | Iterable<Row>) {
  const found: Row[] = [];
  for await (const row of rows) found.push(row);
  return found;
}

describe("the ports of a task", () => {
  test("each output is a step to connect", () => {
    const { p, rows } = started();
    const { orders, refunds } = p.task("Split", rows, split, { outputs: ["orders", "refunds"] });
    p.sinkFile("Orders", orders, { path: "a.csv" });
    refunds.then(p.sinkFile("Refunds", undefined, { path: "b.csv" }));
    expect(p.toJSON().edges).toEqual([
      { from: "in_1", to: "split_1" },
      { from: "split_1", to: "orders_1", from_port: "orders" },
      { from: "split_1", to: "refunds_1", from_port: "refunds" },
    ] as any);
    expect(node(p, "Split").type).toBe("task");
    expect(node(p, "Split").config.task_bundle).toEqual({ digest: p.bundles[0]!.digest, format: "brokoli.task-bundle/v2" });
    expect(validatePipeline(p).errors).toEqual([]);
  });

  test("an object of steps is an object of rows", () => {
    const { p, rows } = started();
    p.task("Join", { left: rows, right: rows }, ({ left, right }) => [{ n: left.length + right.length }]);
    const join = node(p, "Join");
    expect(Object.keys(join.interface!.inputs)).toEqual(["left", "right"]);
    expect(p.toJSON().edges.map((e: any) => e.to_port)).toEqual(["left", "right"]);
  });

  test("a value and a file go to a task as they are", async () => {
    const { p, rows } = started();
    const outputs = { count: output.value(schema.int64()), file: output.file(), rows: output.rows() };
    const parts = p.task("Sum", rows, (all) => ({ count: all.length, file: "x", rows: all }), { outputs });
    p.task("Check", { count: parts.count, file: parts.file, rows: parts.rows }, ({ count, file, rows }) => [{ count, file, rows }]);
    p.task("Alone", parts.count, (count) => [{ count }]);
    const inputs = node(p, "Check").interface!.inputs;
    expect(inputs.count).toEqual({ value: { kind: "scalar", type: { kind: "int64" } } });
    expect(inputs.file).toEqual({ value: { kind: "artifact" } });
    expect(inputs.rows!.value.kind).toBe("dataset");
    expect(node(p, "Alone").type).toBe("task");

    const [, check, alone] = p.bundles as [TaskBundle, TaskBundle, TaskBundle];
    const file = { uri: "local://x", size_bytes: 3 };
    expect(await call(check, { count: [{ count: 3 }], file: [file], rows: [{ a: 1 }] })).toEqual([{ count: 3, file, rows: [{ a: 1 }] }]);
    expect(await call(check, { count: [], file: [], rows: [] })).toEqual([{ count: null, file: null, rows: [] }]); // left out
    expect(await call(alone, { input: [{ count: { $bptd: "int64", value: "9007199254740993" } }] })).toEqual([{ count: 9007199254740993n }]);
  });

  test("a schema for each side", () => {
    const { p, rows } = started();
    const Row = schema.record({ id: schema.int64() });
    p.task("One", rows, (all) => all, { node: "task", input: Row, output: Row });
    p.task("Two", { a: rows, b: rows }, ({ a }) => a, { inputs: { b: Row } });
    expect(node(p, "One").interface).toMatchObject({ inputs: { input: { value: { row: Row } } }, outputs: { result: { value: { row: Row } } } });
    expect(node(p, "Two").interface!.inputs).toMatchObject({ a: { value: { row: { kind: "unknown" } } }, b: { value: { row: Row } } });
  });

  test("a task that asks for nothing new stays a code node", () => {
    const { p, rows } = started();
    p.task("Plain", rows, (all) => ({ columns: [], rows: all }));
    p.task("Plain too", rows, (all) => ({ columns: [], rows: all }), { node: "code", retries: 1 });
    p.task("Start", undefined, () => ({ columns: [], rows: [] }));
    expect(p.toJSON().nodes.slice(1).map((n) => n.type)).toEqual(["code", "code", "code"]);
    expect(p.bundles).toEqual([]);
  });

  test("a mapped task, and one in a group, gets the item", () => {
    const { p, rows } = started();
    p.task("Each", undefined, (item) => item, { node: "task", map: { over: rows } });
    p.group("Group", { map: { over: rows } }, (g) => {
      g.task("Inner", undefined, (item: Row[]) => item, { node: "task" });
    });
    expect(Object.keys(node(p, "Each").interface!.inputs)).toEqual(["input"]);
    p.task("Said", rows, (item) => item, { node: "task", map: { over: rows } }); // as with a code node
    expect(node(p, "Said").interface).toEqual(node(p, "Each").interface!);
    expect(p.toJSON().edges.filter((e) => e.to === "said_1")).toEqual([{ from: "in_1", to: "said_1" }]);
    expect(Object.keys(node(p, "Group").nodes![0]!.interface!.inputs)).toEqual(["input"]);
  });

  const refused: [string, (p: Pipeline, rows: any) => unknown, string][] = [
    ["no outputs", (p, rows) => p.task("T", rows, () => ({}) as any, { outputs: [] }), "one or more different names"],
    ["a name twice", (p, rows) => p.task("T", rows, () => ({}) as any, { outputs: ["a", "a"] }), "one or more different names"],
    ["an output that is no name", (p, rows) => p.task("T", rows, () => ({}) as any, { outputs: ["a b"] }), '"a b" cannot be the name of an output'],
    ["an input that is no name", (p, rows) => p.task("T", { "a-b": rows }, () => []), '"a-b" cannot be the name of an input'],
    ["an output without a type", (p, rows) => p.task("T", rows, () => ({}) as any, { outputs: { a: {} } as any }), "the output a needs output.rows()"],
    ["an input that is no step", (p) => p.task("T", { a: [1] as any }, () => []), "the input a must be a step"],
    ["mapped, with outputs", (p, rows) => p.task("T", undefined, () => ({}) as any, { outputs: ["a"], map: { over: rows } }), "is mapped and names its outputs"],
    ["in a group, with outputs", (p, rows) => p.group("G", { map: { over: rows } }, () => { p.task("T", undefined, () => ({}) as any, { outputs: ["a"] }); }), "is inside a group and names its outputs"],
    ["mapped, with another step", (p, rows) => p.task("T", p.sourceFile("B", { path: "b" }), () => [], { node: "task", map: { over: rows } }), "it has one input: the item"],
    ["mapped, with an input", (p, rows) => p.task("T", { a: rows }, () => [], { map: { over: rows } } as any), "it has one input: the item"],
    ["output and outputs", (p, rows) => p.task("T", rows, () => ({}) as any, { outputs: ["a"], output: schema.record({}) } as any), "exclude each other"],
    ["input for named inputs", (p, rows) => p.task("T", { a: rows }, () => [], { input: schema.record({}) } as any), "use inputs, with a schema for each name"],
    ["inputs for one input", (p, rows) => p.task("T", rows, () => [], { node: "task", inputs: {} } as any), "use input, for a task with one input"],
    ["a schema for no input", (p, rows) => p.task("T", { a: rows }, () => [], { inputs: { b: schema.record({}) } } as any), 'has no input "b"'],
    ["two steps into one input", (p, rows) => { const t = p.task("T", rows, () => [], { node: "task" }); p.sourceFile("B", { path: "b" }).then(t); }, "input"],
  ];
  for (const [name, build, says] of refused) {
    test(`refused: ${name}`, () => {
      const { p, rows } = started();
      expect(() => build(p, rows)).toThrow(PipelineError);
      const again = started();
      expect(() => build(again.p, again.rows)).toThrow(says);
    });
  }

  test("a task with outputs is no step by itself", () => {
    const { p, rows } = started();
    const { a } = p.task("T", rows, () => ({ a: [], b: [] }), { outputs: ["a", "b"] });
    expect(a).toBeInstanceOf(OutputRef);
    const whole = Object.assign(Object.create(Object.getPrototypeOf(rows)), rows, { nodeId: "t_1" });
    expect(() => p.sinkFile("S", whole, { path: "x" })).toThrow("has the outputs a, b. Say which one");
  });

  test("the types follow the outputs", () => {
    const { p, rows } = started();
    const outputs = { rows: output.rows(), file: output.file(), late: output.rows(undefined, { optional: true }) };
    const parts = p.task("T", rows, () => ({ rows: [], file: new Uint8Array(1) }), { outputs }); // late may be left out
    p.task("U", { all: parts.rows, file: parts.file }, ({ all, file }) => {
      const first: Row | undefined = all[0];
      const where: FileInfo = file;
      return [{ first, uri: where.uri }];
    });
    // @ts-expect-error: file is missing
    p.task("V", rows, () => ({ rows: [] }), { outputs });
    // @ts-expect-error: there is no output of this name
    expect(parts.none).toBeUndefined();
    // @ts-expect-error: file is where a file is, not rows
    p.task("W", { file: parts.file }, ({ file }) => file.map((row: Row) => row));
  });
});

describe("the bundle of a task", () => {
  test("holds the entry and says what it is", () => {
    const { p, rows } = started();
    p.task("Split", rows, split, { outputs: ["orders", "refunds"] });
    const [bundle] = p.bundles as [TaskBundle];
    expect(bundle.digest).toBe(`sha256:${sha256(bundle.archive)}`);
    const held = files(bundle);
    expect(Object.keys(held)).toEqual(["manifest.json", "brokoli_entry.mjs"]);
    const manifest = JSON.parse(held["manifest.json"]!);
    const entry = held["brokoli_entry.mjs"]!;
    expect(manifest).toMatchObject({
      format: "brokoli.task-bundle/v2",
      name: "Split",
      interface_digest: interfaceDigest(node(p, "Split").interface!),
      payloads: [{ runtime: "node", effects: "pure", entrypoint: { module: "brokoli_entry", symbol: "brokoli_task" } }],
      files: [{ path: "brokoli_entry.mjs", size: Buffer.byteLength(entry), sha256: sha256(entry) }],
    });
  });

  test("is the same for the same task", () => {
    const digests = [1, 2].map(() => {
      const { p, rows } = started();
      p.task("Split", rows, split, { outputs: ["orders", "refunds"] });
      return p.bundles[0]!.digest;
    });
    expect(digests[0]).toBe(digests[1]!);
  });

  test("is there once when two steps are the same task", () => {
    const { p, rows } = started();
    p.task("Copy", rows, (all) => all, { node: "task" });
    p.task("Copy", rows, (all) => all, { node: "task" });
    expect(p.toJSON().nodes).toHaveLength(3);
    expect(p.bundles).toHaveLength(1);
  });

  test("the digest of an interface does not depend on the order of fields", () => {
    const dir = join(import.meta.dir, "fixtures/task-interface-differential");
    const turn = (value: any): any => {
      if (Array.isArray(value)) return value.map(turn);
      if (value === null || typeof value !== "object") return value;
      const copy = Object.fromEntries(Object.entries(value).map(([key, item]) => [key, turn(item)]));
      if (Array.isArray(copy.fields)) copy.fields.reverse();
      return copy;
    };
    const seen = readdirSync(dir).filter((f) => f.endsWith(".json")).map((file) => {
      const declared = JSON.parse(readFileSync(join(dir, file), "utf8")).expected_node_interface;
      expect(interfaceDigest(turn(declared))).toBe(interfaceDigest(declared));
      return interfaceDigest(declared);
    });
    expect(new Set(seen).size).toBeGreaterThan(3);
  });
});

describe("the entry of a task", () => {
  const twice = (n: number) => 2 * n;
  const only = (fn: any, options: object = {}) => {
    const { p, rows } = started();
    p.task("T", rows, fn, { node: "task", ...options } as any);
    return p.bundles[0]!;
  };

  test("gives the rows, typed parameters and helpers to the function", async () => {
    const helpers = { twice };
    const bundle = only((rows: Row[], params: any) => [{ n: twice(rows.length), ...params, day: params.day.toISOString(), bytes: params.bytes.length }], { helpers });
    const given = {
      input: [{ a: 1 }],
      big: { $bptd: "int64", value: "9007199254740993" },
      price: { $bptd: "decimal", value: "1.50" },
      day: { $bptd: "timestamp", value: "2026-01-02T00:00:00Z" },
      bytes: { $bptd: "bytes", value: "AQI=" },
      list: [{ deep: { $bptd: "int64", value: "7" } }],
      text: "x",
    };
    expect(await call(bundle, given)).toEqual([
      { n: 2, big: 9007199254740993n, price: "1.50", day: "2026-01-02T00:00:00.000Z", bytes: 2, list: [{ deep: 7n }], text: "x" },
    ]);
  });

  test("keeps the columns that the function names", async () => {
    const list = only((rows: Row[]) => ({ columns: ["b", "none"], rows }));
    expect(await call(list, { input: [{ a: 1, b: 2 }] })).toEqual([{ b: 2, none: null }]);
    const stream = only((rows: Row[]) => ({ columns: ["b"], rows: (async function* () { yield* rows; })() }));
    expect(await all(await call(stream, { input: [{ a: 1, b: 2 }] }))).toEqual([{ b: 2 }]);
    const every = only((rows: Row[]) => ({ columns: [], rows }));
    expect(await call(every, { input: [{ a: 1 }] })).toEqual([{ a: 1 }]);
    const generated = only(async function* (rows: Row[]) { yield* rows; });
    expect(await all(await call(generated, { input: [{ a: 1 }] }))).toEqual([{ a: 1 }]);
  });

  test("a step without an input gets no rows", async () => {
    const p = new Pipeline("p");
    p.task("T", undefined, (rows) => [{ n: rows.length }], { node: "task" });
    expect(node(p, "T").interface!.inputs).toEqual({});
    expect(await call(p.bundles[0]!, {})).toEqual([{ n: 0 }]);
  });

  test("returns each output as the server takes it", async () => {
    const { p, rows } = started();
    const outputs = { rows: output.rows(), more: output.rows(undefined, { optional: true }), must: output.rows(), value: output.value(schema.int64()) };
    p.task("T", rows, (all) => ({ rows: { columns: ["a"], rows: all }, more: null, must: null as any, value: 3 }), { outputs });
    // An optional output that is null was left out. The server refuses the other one.
    expect(await call(p.bundles[0]!, { input: [{ a: 1, b: 2 }] })).toEqual({ rows: [{ a: 1 }], must: null, value: 3 });
  });
});

describe("deploying task nodes", () => {
  const caps = { product_version: "v0.99.0", api_version: "v1", supported_ir_versions: ["2.0", "2.1", "2.2", "2.3"], supported_execution_features: ["task-interface-v1", "task-runtime-v1", "task-bundle-v2", "task-ports-v1"] };
  async function deploy(pipeline: Pipeline, stored: string[] = []) {
    const seen: string[] = [];
    const real = globalThis.fetch;
    globalThis.fetch = (async (url: string, init: RequestInit = {}) => {
      const path = new URL(url).pathname;
      if (path.endsWith("/capabilities")) return Response.json(caps);
      seen.push(`${init.method ?? "GET"} ${path.replace(/sha256:.*/, "")}`);
      if (path.includes("task-bundles-v2") && init.method !== "POST" && !stored.some((digest) => path.endsWith(digest))) {
        return Response.json({ error: "not found" }, { status: 404 });
      }
      return Response.json(path === "/api/pipelines" && init.method !== "POST" ? [] : { id: "1" });
    }) as any;
    try {
      await new Client("http://x", { apiKey: "k" }).deploy(pipeline);
    } finally {
      globalThis.fetch = real;
    }
    return seen;
  }

  test("the bundles go first", async () => {
    const { p, rows } = started();
    p.task("Split", rows, split, { outputs: ["orders", "refunds"] });
    const seen = await deploy(p);
    expect(seen[0]).toBe("POST /api/task-bundles-v2/");
    expect(seen.filter((request) => request.includes("bundles"))).toHaveLength(1);
    expect(seen.length).toBeGreaterThan(1);
  });

  test("a compiled file needs a server that has them", async () => {
    const { p, rows } = started();
    p.task("Split", rows, split, { outputs: ["orders", "refunds"] });
    const ir = p.toJSON();
    const compiled = new Pipeline("p", { pipelineId: "p" });
    compiled.toJSON = () => ir;
    expect(await deploy(compiled, [p.bundles[0]!.digest])).toContain("GET /api/task-bundles-v2/");
    const refused = await deploy(compiled).catch((error) => error);
    expect(refused).toBeInstanceOf(APIError);
    expect(refused.message).toContain('does not have the code of the task "Split"');
  });
});
