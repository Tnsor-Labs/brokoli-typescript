/** sourceFile's pick and afterRead, map on sinks, and the server they need;
 * and deploy's one request to a server that can create or replace. */

import { describe, expect, test } from "bun:test";
import { Client } from "../src/client";
import { type NodeMap, Pipeline } from "../src/pipeline";
import { validatePipeline } from "../src/validate";
import { ACCEPTED, pipelineOf, REFUSED } from "./fileAndSinkCases";

function withRows(): { p: Pipeline; rows: ReturnType<Pipeline["sourceDb"]> } {
  const p = new Pipeline("s", { pipelineId: "s" });
  return { p, rows: p.sourceDb("Rows", { query: "SELECT 1", connId: "db" }) };
}

describe("what is written", () => {
  test("sourceFile without the options is unchanged", () => {
    const p = new Pipeline("f", { pipelineId: "f" });
    p.sourceFile("Read", { path: "a.csv" });
    expect(p.toJSON().nodes[0].config).toEqual({ path: "a.csv", format: "csv" });
  });

  test("a mapped sink has one edge, with or without its input", () => {
    const { p, rows } = withRows();
    p.sinkFile("One", rows, { path: "${item.region}.csv", map: { over: rows, groupBy: "region" } });
    p.sinkFile("Two", undefined, { path: "${item.region}.csv", map: { over: rows, groupBy: ["region", "day"] } });
    const [, one, two] = p.toJSON().nodes;
    expect(one.config.map).toEqual({ over: rows.nodeId, group_by: "region" });
    expect(two.config.map).toEqual({ over: rows.nodeId, group_by: ["region", "day"] });
    expect(p.toJSON().edges.map((e) => e.to)).toEqual([one.id, two.id]);
  });
});

describe("what is refused when written", () => {
  for (const groupBy of ["", [], ["a", "a"], ["a", 1], 3, null]) {
    test(`groupBy ${JSON.stringify(groupBy)}`, () => {
      const { p, rows } = withRows();
      const map = { over: rows, groupBy } as unknown as NodeMap;
      expect(() => p.sinkFile("W", rows, { path: "${item.a}", map })).toThrow(/groupBy/);
      expect(p.toJSON().nodes.length).toBe(1);
    });
  }

  test("groupBy with key, and on a node that is not a sink", () => {
    const { p, rows } = withRows();
    expect(() => p.sinkFile("W", rows, { path: "${item.a}", map: { over: rows, groupBy: "a", key: "a" } })).toThrow(/not both/);
    expect(() => p.code("C", rows, { script: "pass", map: { over: rows, groupBy: "a" } })).toThrow(/for sinks/);
  });

  test("a sink over another node than its input, or over two", () => {
    const { p, rows } = withRows();
    const other = p.sourceDb("Other", { query: "SELECT 1", connId: "db" });
    expect(() => p.sinkFile("W", rows, { path: "${item.a}", map: { over: other } })).toThrow(/same node as its input/);
    expect(() => p.sinkFile("W", undefined, { path: "${item.a}", map: { over: { a: rows, b: other } } })).toThrow(/one upstream node/);
  });

  test("afterRead inside a group", () => {
    const { p, rows } = withRows();
    expect(() =>
      p.group("Each", { map: { over: rows } }, (g) => {
        g.sourceFile("Read", { path: "a.csv", afterRead: { moveTo: "b/" } });
      }),
    ).toThrow(/inside a group/);
  });
});

describe("validation", () => {
  for (const [name, build] of Object.entries(REFUSED)) {
    test(`refuses ${name}`, () => expect(validatePipeline(pipelineOf(name, build)).valid).toBe(false));
  }
  for (const [name, build] of Object.entries(ACCEPTED)) {
    test(`accepts ${name}`, () => expect(validatePipeline(pipelineOf(name, build)).errors).toEqual([]));
  }
  test("refuses an afterRead that is not an object with moveTo", () => {
    for (const after of ["archive/", { move_to: "archive/", delete: true }, []]) {
      const p = pipelineOf("a", ACCEPTED.afterRead);
      const ir = p.toJSON();
      ir.nodes[0].config.after_read = after;
      p.toJSON = () => ir;
      expect(validatePipeline(p).valid).toBe(false);
    }
  });
});

const SERVER = {
  supported_ir_versions: ["2.0", "2.1", "2.2", "2.3"],
  supported_execution_features: ["node-map", "mapped-groups"],
  map_node_types: ["code", "source_db", "sink_file"],
  pipeline_upsert: true,
};

function serve(changes: Record<string, unknown> = {}, pipelines: unknown[] = []) {
  const requests: { method: string; path: string; body: any }[] = [];
  const client = new Client("http://server", {
    apiKey: "k",
    fetch: (async (input: string | URL | Request, init?: RequestInit) => {
      const path = new URL(String(input)).pathname;
      const method = init?.method ?? "GET";
      if (path === "/api/capabilities") return Response.json({ ...SERVER, ...changes });
      requests.push({ method, path, body: init?.body ? JSON.parse(String(init.body)) : undefined });
      return Response.json(method === "GET" ? pipelines : { id: "1" });
    }) as unknown as typeof fetch,
  });
  return { client, requests };
}

describe("the deploy gate", () => {
  for (const name of ["pick", "afterRead"]) {
    test(`a server that would ignore ${name}`, async () => {
      const p = pipelineOf(name, ACCEPTED[name]);
      await serve().client.preflight(p);
      await expect(serve({ pipeline_upsert: undefined }).client.preflight(p)).rejects.toThrow(new RegExp(`ignores ${name}.*0\\.29\\.0`));
    });
  }

  test("a group, which the server announces as a feature and not as a node type", async () => {
    const { p, rows } = withRows();
    p.group("Each", { map: { over: rows } }, (g) => {
      g.bash("Shell", undefined, { command: "true" });
    });
    const types = (names: string[]) => ({ node_type_capabilities: Object.fromEntries(names.map((n) => [n, []])) });
    await serve(types(["code", "source_db", "source_file", "bash"])).client.preflight(p);
    await expect(serve(types(["code", "source_db", "source_file"])).client.preflight(p)).rejects.toThrow(/does not know the bash node type/);
    await expect(serve({ disabled_node_types: ["bash"] }).client.preflight(p)).rejects.toThrow(/bash nodes are disabled/);
  });

  test("an option inside a group", async () => {
    const { p, rows } = withRows();
    p.group("Each", { map: { over: rows } }, (g) => {
      g.sourceFile("Read", { path: "a_*.csv", pick: "newest" });
    });
    await expect(serve({ pipeline_upsert: false }).client.preflight(p)).rejects.toThrow(/ignores pick/);
  });

  test("a migrate option that an older server ignores", async () => {
    const copy = { sourceConnId: "a", targetConnId: "b", query: "SELECT * FROM t", table: "t", mode: "upsert", keyColumns: ["id"] };
    const plain = new Pipeline("m", { pipelineId: "m" });
    plain.migrate("Copy", copy);
    await serve({ pipeline_upsert: false }).client.preflight(plain);
    const incremental = new Pipeline("i", { pipelineId: "i" });
    incremental.migrate("Copy", { ...copy, cursorColumn: "upd" });
    await serve().client.preflight(incremental);
    await expect(serve({ pipeline_upsert: false }).client.preflight(incremental)).rejects.toThrow(/ignores cursorColumn on migrate nodes.*0\.29\.0/);
  });

  test("a plain sourceFile needs nothing new", async () => {
    const p = new Pipeline("f", { pipelineId: "f" });
    p.sourceFile("Read", { path: "a.csv" });
    await serve({ pipeline_upsert: false }).client.preflight(p);
  });

  test("a server that cannot map sinks", async () => {
    const p = pipelineOf("sinkFile", ACCEPTED.sinkFile);
    await expect(serve({ map_node_types: ["code", "source_db"] }).client.preflight(p)).rejects.toThrow(/cannot map sink_file/);
  });
});

describe("deploy", () => {
  const p = new Pipeline("Plain", { pipelineId: "a/b" });
  p.sourceFile("Read", { path: "a.csv" });

  test("creates or replaces with one request", async () => {
    const { client, requests } = serve();
    expect(await client.deploy(p)).toEqual({ id: "1" });
    expect(requests).toEqual([{ method: "PUT", path: "/api/pipelines/by-pipeline-id/a%2Fb", body: p.toJSON() }]);
  });

  test("looks the pipeline up on a server that cannot", async () => {
    for (const pipeline_upsert of [undefined, "true"]) {
      const created = serve({ pipeline_upsert });
      await created.client.deploy(p);
      expect(created.requests.map((r) => `${r.method} ${r.path}`)).toEqual(["GET /api/pipelines", "POST /api/pipelines"]);
      const replaced = serve({ pipeline_upsert }, [{ id: "7", pipeline_id: "a/b" }]);
      await replaced.client.deploy(p);
      expect(replaced.requests.map((r) => `${r.method} ${r.path}`)).toEqual(["GET /api/pipelines", "PUT /api/pipelines/7"]);
    }
  });
});

test.each([
  ["out.json", undefined, true],
  ["out.JSON", "sql", true],
  ["out.json", "json", false],
  ["out.csv", undefined, false],
  ["out.txt", undefined, false],
  ["json", undefined, false],
] as const)("a file named %s written as %s warns: %p", (path, format, warned) => {
  const p = new Pipeline("p");
  p.sinkFile("Out", p.sourceFile("In", { path: "in.csv" }), { path, format });
  const { valid, warnings } = validatePipeline(p);
  expect({ valid, fields: warnings.filter((w) => w.nodeName === "Out").map((w) => w.field) }).toEqual({ valid: true, fields: warned ? ["format"] : [] });
});

describe("the size of a part", () => {
  const out = (options: Parameters<Pipeline["sinkFile"]>[2]) => {
    const { p, rows } = withRows();
    p.sinkFile("Out", rows, { path: "o.csv", ...options });
    return p;
  };
  const about = (list: { field: string }[]) => list.filter((e) => e.field === "part_size_mb").length;

  test("is in the document only when set", () => {
    expect(out({ connId: "s3", partSizeMb: 64 }).toJSON().nodes[1].config.part_size_mb).toBe(64);
    expect(out({ connId: "s3" }).toJSON().nodes[1].config).not.toHaveProperty("part_size_mb");
  });

  for (const [part, connId, errors, warnings] of [
    [5, "s3", 0, 0],
    [1024, "s3", 0, 0],
    [64, undefined, 0, 1],
    [4, "s3", 1, 0],
    [1025, "s3", 1, 0],
    [5.5, "s3", 1, 0],
  ] as const) {
    test(`${part} on ${connId ?? "the server's own disk"}`, () => {
      const result = validatePipeline(out({ connId, partSizeMb: part }));
      expect(about(result.errors)).toBe(errors);
      expect(about(result.warnings)).toBe(warnings);
    });
  }
});
