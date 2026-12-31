/** Connections and variables on the client, `call`, and the settings of an SQL
 * file. */

import { describe, expect, test } from "bun:test";
import { Client } from "../src/client";
import { requiredExecutionFeatures } from "../src/ir";
import { Pipeline } from "../src/pipeline";
import { validatePipeline } from "../src/validate";

type Sent = { method: string; path: string; body: any };

/** A client whose server knows the connections in `known`, or refuses with
 * `status`. */
function recorded(known: string[] = [], status = 404): { client: Client; sent: Sent[] } {
  const sent: Sent[] = [];
  const answer = async (url: any, init: any) => {
    const path = new URL(url).pathname;
    const body = JSON.parse(init.body);
    sent.push({ method: init.method, path, body });
    const missing = init.method === "PUT" && !known.includes(path.split("/").pop()!);
    return missing ? Response.json({ error: "refused" }, { status }) : Response.json(body);
  };
  return { client: new Client("http://x", { apiKey: "k", fetch: answer as typeof fetch }), sent };
}

describe("connections and variables", () => {
  test("a connection is replaced when it exists, and its password kept", async () => {
    const { client, sent } = recorded(["warehouse"]);
    await client.saveConnection("Warehouse", { type: "postgres", host: "db", port: 5432, extra: { sslmode: "require" } });
    expect(sent.map((s) => `${s.method} ${s.path}`)).toEqual(["PUT /api/connections/warehouse"]);
    expect(sent[0].body.conn_id).toBe("warehouse");
    expect(JSON.parse(sent[0].body.extra)).toEqual({ sslmode: "require" });
    expect(sent[0].body).not.toHaveProperty("password");
  });

  test("and created when it does not", async () => {
    const { client, sent } = recorded();
    await client.saveConnection("sftp", { type: "sftp", password: "pw", hostKey: "ssh-ed25519 AAAA" });
    expect(sent.map((s) => `${s.method} ${s.path}`)).toEqual(["PUT /api/connections/sftp", "POST /api/connections"]);
    expect(sent[1].body).toMatchObject({ password: "pw", host_key: "ssh-ed25519 AAAA" });
  });

  test("another refusal does not create a second connection", async () => {
    const { client, sent } = recorded([], 403);
    await expect(client.saveConnection("warehouse", { type: "postgres" })).rejects.toThrow("403");
    expect(sent).toHaveLength(1);
  });

  test.each([
    ["emea", undefined, "emea", "string"],
    [50, undefined, "50", "number"],
    [{ a: 1 }, undefined, '{"a":1}', "json"],
    [true, undefined, "true", "string"],
    ["s3cret", "secret", "s3cret", "secret"],
  ] as const)("the variable %j has the type of its value", async (value, type, text, kind) => {
    const { client, sent } = recorded();
    await client.setVariable("k", value, { type });
    expect(sent[0].body).toMatchObject({ value: text, type: kind });
  });

  test("a variable or a password without a value is an error", async () => {
    const { client, sent } = recorded();
    await expect(client.saveConnection("warehouse", { type: "postgres", password: undefined })).rejects.toThrow("no password");
    await expect(client.setVariable("api_key", undefined, { type: "secret" })).rejects.toThrow("no value");
    expect(sent).toEqual([]);
  });
});

describe("call", () => {
  test("takes a pipeline or its id, and sends its parameters as text", () => {
    const child = new Pipeline("Load regions", { pipelineId: "load-regions" });
    const p = new Pipeline("Nightly");
    p.call("Regions", child);
    p.call("Orders", "load-orders", { params: { day: 20261014, full: true, region: "${var.region}" } });
    const config = (name: string) => p.toJSON().nodes.find((n) => n.name === name)?.config;
    expect(config("Regions")).toEqual({ pipeline_id: "load-regions" });
    expect(config("Orders")?.params).toEqual({ day: "20261014", full: "true", region: "${var.region}" });
    expect(validatePipeline(p).errors).toEqual([]);
    expect(requiredExecutionFeatures(p.toJSON())).toContain("call");
  });

  test("can be tried again", () => {
    const p = new Pipeline("p");
    p.call("Orders", "load-orders", { retries: 2, retryBackoff: "fixed", retryDelay: 5000 });
    expect(p.toJSON().nodes[0]?.config).toEqual({ pipeline_id: "load-orders", max_retries: 2, retry_backoff: "fixed", retry_delay: 5000 });
    expect(validatePipeline(p).errors).toEqual([]);
  });

  test("needs a pipeline", () => {
    const empty = new Pipeline("p");
    empty.call("Nothing", "");
    expect(validatePipeline(empty).errors.map((e) => e.field)).toEqual(["pipeline_id"]);
  });

  test("can be ordered, or stand alone", () => {
    const p = new Pipeline("p");
    const first = p.call("Regions", "load-regions");
    const second = p.call("Orders", "load-orders", { after: first });
    p.call("Report", "build-report", { after: [first, second] });
    p.call("Apart", "clean-up");
    expect(validatePipeline(p).errors).toEqual([]);
    expect(p.toJSON().edges).toEqual([
      { from: "regions_1", to: "orders_1" },
      { from: "regions_1", to: "report_1" },
      { from: "orders_1", to: "report_1" },
    ]);
  });
});

test("the settings of an SQL file are warned about on another file", () => {
  const file = (path: string, format: string) => {
    const p = new Pipeline("p");
    p.sinkFile("Out", p.sourceFile("In", { path: "a.csv" }), { path, format, table: "t", batchSize: 50 });
    return validatePipeline(p).warnings.map((w) => w.field);
  };
  expect(file("seed.sql", "sql")).toEqual([]);
  expect(file("out.csv", "csv")).toEqual(["table", "batch_size"]);
});
