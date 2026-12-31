import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { APIError, Client, output, parameter, Pipeline, schema } from "../../src";
import type { DatasetRef, NodeRef, Row } from "../../src";

/** Tasks that are deployed as `task` nodes, on the server of integration.test.ts. */
const SERVER = process.env.BROKOLI_SERVER || "";
const TAG = `ts-itest-task-${Date.now().toString(36)}`;

describe.if(!!SERVER)("task nodes on a server", () => {
  let client: Client;
  let dir: string;
  let ports: boolean;
  const deployed: string[] = [];

  beforeAll(async () => {
    const { BROKOLI_USERNAME: username, BROKOLI_PASSWORD: password } = process.env;
    client = username && password ? new Client(SERVER.replace(/\/+$/, ""), { username, password }) : await Client.fromEnv(SERVER);
    ports = !!(await client.capabilities()).supportedExecutionFeatures?.includes("task-ports-v1");
    dir = mkdtempSync(join(process.env.BROKOLI_ITEST_DIR || tmpdir(), "brk-task-"));
    writeFileSync(join(dir, "in.csv"), "id,kind,amount\n1,order,10.5\n2,refund,3\n3,order,7\n");
  });

  afterAll(async () => {
    for (const id of deployed) {
      const target = await client.pipeline(id).catch(() => undefined);
      if (target) await client.request(`/api/pipelines/${target.id}`, { method: "DELETE" }).catch(() => undefined);
    }
    rmSync(dir, { recursive: true, force: true });
  });

  /** Deploy what `build` makes of the rows of in.csv, and run it. */
  async function run(name: string, build: (p: Pipeline, rows: DatasetRef) => void, parameters?: Record<string, unknown>) {
    const p = new Pipeline(name, { pipelineId: `${TAG}-${name}` });
    build(p, p.sourceFile("In", { path: join(dir, "in.csv"), format: "csv" }));
    if (!p.edges.some((e) => e.from === "in_1")) p.nodes.shift(); // the build did not use it
    await client.deploy(p);
    deployed.push(p.pipelineId);
    return (await client.run(p.pipelineId, undefined, parameters)).wait({ timeout: 60, raiseOnFailure: true });
  }
  const save = (p: Pipeline, name: string, from: NodeRef) => p.sinkFile(name, from, { path: join(dir, `${name}.json`), format: "json" });
  // As a table has them: a JSON file also has fields that are not in columns.
  const table = (p: Pipeline, name: string, from: NodeRef) => p.sinkFile(name, from, { path: join(dir, `${name}.csv`), format: "csv" });
  /** The rows of a CSV file, whatever the order of its columns: older servers sort those of a task. */
  const tabled = (name: string) => {
    const cells = (line: string) => [...line.matchAll(/(?:^|,)(?:"((?:[^"]|"")*)"|([^,]*))/g)].map((m) => m[1]?.replaceAll('""', '"') ?? m[2]!);
    const [header, ...lines] = readFileSync(join(dir, `${name}.csv`), "utf8").trimEnd().split("\n").map(cells);
    return lines.map((line) => Object.fromEntries(header!.map((column, i) => [column, line[i]])));
  };
  const header = (name: string) => readFileSync(join(dir, `${name}.csv`), "utf8").split("\n")[0];
  const saved = (name: string) => JSON.parse(readFileSync(join(dir, `${name}.json`), "utf8")) ?? []; // older servers write null

  const FACTOR = 2;
  const helpers = { FACTOR, twice: (row: Record<string, unknown>) => ({ ...row, twice: Number(row.amount) * FACTOR }) };
  const { twice } = helpers;
  const same: Record<string, (rows: Record<string, unknown>[]) => any> = {
    "all rows": (rows) => ({ columns: [], rows: rows.map(twice) }),
    "chosen columns": (rows) => ({ columns: ["kind", "id"], rows: rows.map((row) => ({ ...row, more: 1 })) }),
    "a missing column": (rows) => ({ columns: ["id", "none"], rows }),
    "a generator": (rows) => ({ columns: ["id"], rows: (function* () { yield* rows; })() }),
    "an async generator": async (rows) => ({ columns: ["id"], rows: (async function* () { yield* rows; })() }),
    "no rows": () => ({ columns: ["id"], rows: [] }),
    "a list": (rows) => rows.map(twice),
    "a list whose rows differ": (rows) => rows.map((row, i) => (i ? { late: i, ...row } : { id: row.id })),
    "a generator without columns": (rows) => (function* () { yield* rows; })(),
    "an empty list": () => [],
    "values": () => ({ columns: ["bytes", "nested"], rows: [{ bytes: new Uint8Array([1, 2, 255]), nested: { a: [1, null] } }] }),
  };
  for (const [name, fn] of Object.entries(same)) {
    test(`the same rows as either node: ${name}`, async () => {
      const slug = name.replaceAll(" ", "-");
      const list = /list|without columns/.test(name);
      for (const node of ["code", "task"] as const) {
        const ran = run(`${slug}-${node}`, (p, rows) => {
          table(p, `${slug}-${node}`, p.task("Step", rows, fn, { node: node as "task", helpers }));
          expect(p.nodes[1]!.type).toBe(node);
        });
        const failed = await ran.then(() => "", (error) => JSON.stringify(error.body ?? String(error)));
        if (list && node === "code" && failed.includes("output_data.rows must be")) return; // servers up to v0.36
        expect(failed).toBe("");
      }
      if (list) expect(header(`${slug}-task`)).toEqual(header(`${slug}-code`));
      expect(tabled(`${slug}-task`)).toEqual(tabled(`${slug}-code`));
      expect(tabled(`${slug}-task`)).toHaveLength({ "no rows": 0, "an empty list": 0, values: 1 }[name] ?? 3);
    }, 60_000);
  }

  for (const node of ["code", "task"] as const) {
    test(`parameters arrive with their types in a ${node} node`, async () => {
      const declared = {
        price: parameter.number({ default: 1 }),
        day: { type: schema.timestamp(), required: true },
        big: { type: schema.int64(), required: true },
        raw: { type: schema.bytes(), required: true },
      };
      const fn = (_rows: Row[], { price, day, big, raw }: any) => ({
        columns: [],
        rows: [{ price: price * 2, day: day.toISOString(), big: typeof big, exact: String(big), raw: [...raw].join() }],
      });
      const day = new Date("2026-01-02T03:04:05.678Z");
      const given = { price: 1.5, day, big: 2n ** 60n, raw: new Uint8Array([0, 1, 254, 255]) };
      const name = `parameters-${node}`;
      const ran = run(name, (p, rows) => save(p, name, p.task("Step", rows, fn, { node: node as "task", parameters: declared as any })), given);
      const failed = await ran.then(() => "", (error) => JSON.stringify(error.body));
      if (node === "code" && failed.includes("does not give parameters")) return; // servers up to v0.36
      expect(failed).toBe("");
      expect(saved(name)).toEqual([{ price: 3, day: day.toISOString(), big: "bigint", exact: String(2n ** 60n), raw: "0,1,254,255" }]);
    });
  }

  test("a mapped task node runs once for each row", async () => {
    await run("mapped", (p, rows) => save(p, "mapped", p.task("One", undefined, (items) => [{ id: items[0]!.id, of: items.length }], { node: "task", map: { over: rows } })));
    expect(saved("mapped").sort((a: any, b: any) => a.id - b.id)).toEqual([{ id: "1", of: 1 }, { id: "2", of: 1 }, { id: "3", of: 1 }]);
  });

  test("a task node may be the first step", async () => {
    const started = run("first", (p) => save(p, "first", p.task("Make", undefined, () => [{ a: 1 }], { node: "task" })));
    const refused = await started.then(() => "", String);
    if (refused.includes("at least one source node")) return; // servers up to v0.31
    expect(refused).toBe("");
    expect(saved("first")).toEqual([{ a: 1 }]);
  });

  const outputs = {
    orders: output.rows(schema.record({ id: schema.int64(), amount: schema.float64() })),
    refunds: output.rows(),
    none: output.rows(undefined, { optional: true }),
    file: output.file(),
    count: output.value(schema.int64()),
  };
  test("named outputs go to named inputs", async () => {
    if (!ports) return;
    await run("ports", (p, rows) => {
      const parts = p.task("Split", rows, (all) => ({
        orders: all.filter((r) => r.kind === "order").map((r) => ({ id: Number(r.id), amount: Number(r.amount) })),
        refunds: { columns: ["id"], rows: all.filter((r) => r.kind === "refund") },
        none: null,
        file: `${all.length} rows`,
        count: all.length,
      }), { outputs });
      const report = p.task("Report", { paid: parts.orders, returned: parts.refunds, nothing: parts.none }, ({ paid, returned, nothing }) => [
        { paid: paid.length, returned: returned.length, nothing: nothing.length },
      ]);
      save(p, "report", report);
      save(p, "refunds", parts.refunds);
      save(p, "look", p.task("Look", { count: parts.count, file: parts.file }, ({ count, file }) => [{ count: Number(count) + 1, size: file.size_bytes }]));
      save(p, "alone", p.task("Alone", parts.count, (count) => [{ count }]));
    });
    expect(saved("report")).toEqual([{ paid: 2, returned: 1, nothing: 0 }]);
    expect(saved("refunds")).toEqual([{ id: "2" }]);
    expect(saved("look")).toEqual([{ count: 4, size: 6 }]);
    expect(saved("alone")).toEqual([{ count: 3 }]);
  });

  test("a task that returns other outputs fails and says which", async () => {
    if (!ports) return;
    for (const [value, says] of [
      [{ orders: [] }, "no value for its output 'refunds'"],
      [{ orders: [], refunds: [], more: [] }, "returned more, which is not an output"],
      [[], "declares the outputs orders, refunds and returned array"],
      [{ orders: [], refunds: null }, "output 'refunds'"],
    ] as const) {
      const failed = await run("wrong", (p, rows) => {
        p.task("Split", rows, (() => value) as any, { outputs: ["orders", "refunds"], helpers: { value } });
      }).catch((error) => error);
      expect(failed).toBeInstanceOf(APIError);
      expect(JSON.stringify(failed.body)).toContain(says);
    }
  });

  test("a compiled file is deployed when the server has the code", async () => {
    const build = (text: string) => {
      const p = new Pipeline("compiled", { pipelineId: `${TAG}-compiled` });
      const rows = p.sourceFile("In", { path: join(dir, "in.csv"), format: "csv" });
      save(p, "compiled", p.task("Say", rows, () => [{ text }], { node: "task", helpers: { text } }));
      const compiled = new Pipeline("compiled", { pipelineId: p.pipelineId });
      const ir = p.toJSON();
      compiled.toJSON = () => ir;
      return { p, compiled };
    };
    deployed.push(`${TAG}-compiled`);
    await client.deploy(build("there").p);
    await client.deploy(build("there").compiled);
    await expect(client.deploy(build("missing").compiled)).rejects.toThrow('does not have the code of the task "Say"');
  });

  test("a server without named ports is not given them", async () => {
    if (ports) return;
    const refused = run("old", (p, rows) => {
      const { a } = p.task("Split", rows, (all) => ({ a: all, b: all }), { outputs: ["a", "b"] });
      save(p, "old", a);
    });
    await expect(refused).rejects.toThrow("task-ports-v1");
  });
});
