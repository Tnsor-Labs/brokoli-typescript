import { describe, expect, test } from "bun:test";
import { Pipeline, validatePipeline } from "../src/index";

const warnings = (p: Pipeline): string[] => validatePipeline(p).warnings.filter((w) => w.field === "capabilities").map((w) => w.message);

describe("what a pipeline starts with", () => {
  const starts: Record<string, (p: Pipeline) => unknown> = {
    code: (p) => p.code("Start", undefined, { language: "python", script: "output_data = rows" }),
    bash: (p) => p.bash("Start", undefined, { command: "echo ready" }),
    wait: (p) => p.wait("Start", { condition: "file_exists", path: "/in/ready" }),
  };

  for (const [type, start] of Object.entries(starts)) {
    test(`a ${type} can start one, which old servers refuse`, () => {
      const p = new Pipeline("t");
      start(p);
      expect(warnings(p)).toEqual(["Pipeline has no source node: servers up to v0.31 refuse it"]);
    });
  }

  test("a node that needs an input cannot, nor can the code it feeds", () => {
    const p = new Pipeline("t");
    const clean = p.transform("Clean", undefined, { rules: [] });
    p.code("Score", clean, { language: "python", script: "output_data = rows" });
    expect(warnings(p)).toEqual(["Pipeline has no source node: every node needs an input, so nothing can start it"]);
  });

  test("a source gives no warning", () => {
    const p = new Pipeline("t");
    p.sourceDb("Orders", { query: "SELECT 1", connId: "pg" });
    expect(warnings(p)).toEqual([]);
  });
});
