/** applyPipelines: the node that makes a pipeline a generator. */

import { describe, expect, test } from "bun:test";
import { requiredExecutionFeatures } from "../src/ir";
import { Pipeline, type ApplyPipelinesOptions } from "../src/pipeline";
import { validatePipeline } from "../src/validate";

function generator(options?: ApplyPipelinesOptions): Pipeline {
  const p = new Pipeline("Shops");
  p.applyPipelines("Apply", p.sourceFile("Definitions", { path: "/data/p.json", format: "json" }), options);
  return p;
}
const messages = (p: Pipeline) => validatePipeline(p).errors.map((e) => e.message).join("\n");

describe("applyPipelines", () => {
  test("compiles its settings, and reviews unless told otherwise", () => {
    const configOf = (p: Pipeline) => p.toJSON().nodes.find((n) => n.type === "apply_pipelines")?.config;
    expect(configOf(generator())).toEqual({ apply: "review" });
    expect(configOf(generator({ apply: "auto", maxPipelines: 200, maxNodes: 20, allowEmpty: true, runOnInputChange: true })))
      .toEqual({ apply: "auto", max_pipelines: 200, max_nodes: 20, allow_empty: true, run_on_input_change: true });
    expect(messages(generator())).toBe("");
  });

  test("needs a server that can save pipelines", () => {
    expect(requiredExecutionFeatures(generator().toJSON())).toContain("pipeline-generators");
  });

  test.each([
    [{ apply: "yes" }, 'use "review" or "auto"'],
    [{ maxPipelines: 0 }, "from 1 to 1000"],
    [{ maxPipelines: 1001 }, "from 1 to 1000"],
    [{ maxNodes: 1.5 }, "from 1 to 500"],
    [{ maxNodes: 501 }, "from 1 to 500"],
    [{ allowEmpty: "no" }, "allow_empty must be true or false"],
    [{ runOnInputChange: 1 }, "run_on_input_change must be true or false"],
  ])("refuses %j", (options, message) => {
    expect(messages(generator(options as ApplyPipelinesOptions))).toContain(message);
  });

  test("takes exactly one input", () => {
    const p = new Pipeline("Shops");
    const applied = p.applyPipelines("Apply", p.sourceFile("One", { path: "/data/p.json" }));
    p.edge(p.sourceFile("Two", { path: "/data/q.json" }), applied);
    expect(messages(p)).toContain("exactly 1 input, got 2");
  });

  test("is used once per pipeline", () => {
    const p = generator();
    p.applyPipelines("Again", p.sourceFile("More", { path: "/data/q.json" }));
    expect(messages(p)).toContain("one apply_pipelines node");
  });
});
