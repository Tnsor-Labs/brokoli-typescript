/** Dependencies on other pipelines, nodes from plugins, and pausing. What they
 * compile to is compared with the Python SDK in tests/differential. */

import { describe, expect, test } from "bun:test";
import { Client } from "../src/client";
import { Pipeline } from "../src/pipeline";
import { validatePipeline } from "../src/validate";

describe("dependencies", () => {
  test("without rules, params or a pause the document is what it was", () => {
    const ir = new Pipeline("Report", { dependsOn: ["customers"] }).toJSON();
    expect(ir.depends_on).toEqual(["customers"]);
    expect(ir).not.toHaveProperty("dependency_rules");
    expect(ir).not.toHaveProperty("params");
    expect(ir.enabled).toBe(true);
  });

  test.each([
    [{ pipeline: "a", state: "success" }, "must be one of"],
    [{ pipeline: "a", whenPaused: true }, "needs trigger"],
    [{ pipeline: "a", within: 1.5 }, "whole number of seconds"],
    [{ pipeline: "a", trigger: true, within: 60 }, "no effect with trigger"],
    [{ pipeline: "" }, "a pipelineId or a Pipeline"],
    [7, "a pipelineId or a Pipeline"],
    [null, "a pipelineId or a Pipeline"],
  ])("%p is refused", (dependency, message) => {
    expect(() => new Pipeline("p", { dependsOn: [dependency as never] })).toThrow(message);
  });

  test.each([
    [["orders", "orders"]],
    [["orders", { pipeline: "orders", trigger: true }]],
    [[{ pipeline: "orders" }, { pipeline: new Pipeline("Orders"), trigger: true }]],
  ])("a pipeline named twice is refused: %j", (dependsOn) => {
    expect(() => new Pipeline("Report", { dependsOn })).toThrow('depends on "orders" more than once');
  });
});

describe("plugin nodes", () => {
  test("a source has its role, so the pipeline has one", () => {
    const pipeline = new Pipeline("Hello");
    pipeline.sinkFile("Out", pipeline.plugin("In", "acme_orders", { stream: "orders", kind: "source" }), { path: "/data/x.csv" });
    expect(validatePipeline(pipeline)).toMatchObject({ errors: [], warnings: [] });
  });

  test("a pipeline can start with an action", () => {
    const pipeline = new Pipeline("Refresh");
    pipeline.plugin("Refresh", "acme_refresh", { kind: "action", config: { conn_id: "acme" } });
    expect(validatePipeline(pipeline)).toMatchObject({ errors: [], warnings: [] });
  });

  test.each([
    ["", {}, "that the plugin declares"],
    ["source_db", { stream: "s" }, "a node type of Brokoli"],
    ["sink_acme", {}, "a sink needs stream"],
  ])("%p with %p is refused", (type, options, message) => {
    expect(() => new Pipeline("p").plugin("In", type, options)).toThrow(message);
  });
});

/** A client whose server has the pipeline "orders", knows `types`, and answers
 * a bulk change with `errors`. */
function serving(types: string[] = [], errors?: unknown[]): { client: Client; sent: string[] } {
  const sent: string[] = [];
  const answer = async (url: any, init: any = {}) => {
    const path = new URL(url).pathname;
    if (path === "/api/capabilities") {
      return Response.json({
        supported_ir_versions: ["2.0"], supported_execution_features: [], pipeline_upsert: true,
        node_type_capabilities: Object.fromEntries(types.map((type) => [type, []])),
      });
    }
    if (path === "/api/pipelines" && (init.method ?? "GET") === "GET") return Response.json([{ id: "id-1", pipeline_id: "orders" }]);
    sent.push(`${init.method} ${path} ${init.body ?? ""}`);
    return Response.json({ errors });
  };
  return { client: new Client("http://x", { apiKey: "k", fetch: answer as typeof fetch }), sent };
}

describe("on the server", () => {
  test("a pipeline is paused, enabled and deleted by name", async () => {
    const { client, sent } = serving();
    await client.disablePipeline("orders");
    await client.enablePipeline("orders");
    await client.deletePipeline("orders");
    expect(sent).toEqual([
      'POST /api/pipelines/bulk {"action":"disable","ids":["id-1"]}',
      'POST /api/pipelines/bulk {"action":"enable","ids":["id-1"]}',
      "DELETE /api/pipelines/id-1 ",
    ]);
  });

  test("a refused pause says why", async () => {
    const { client } = serving([], [{ id: "id-1", error: "managed by Git" }]);
    await expect(client.disablePipeline("orders")).rejects.toThrow("Cannot disable the pipeline: managed by Git");
  });

  test("a plugin's type is for the server to know, and its own types are not", async () => {
    const pipeline = new Pipeline("Hello");
    pipeline.sinkFile("Out", pipeline.plugin("In", "source_acme", { stream: "s" }), { path: "/data/x.csv" });
    await serving(["sink_file"]).client.deploy(pipeline);
    await expect(serving(["source_file"]).client.deploy(pipeline)).rejects.toThrow("does not know the sink_file node type");
  });
});
