/** Mapped groups in the TypeScript SDK (ADR-050 phase 2, IR 2.3).
 *
 * `pipeline.group(name, { map, collect }, build)` runs the subgraph built in
 * `build` once per item of the collection its map ranges over, the per-item
 * outputs combined by collect. These tests pin the emitted IR shape against
 * core's contract, the structural rules the SDK enforces locally, and the
 * execution-feature gate. Cross-SDK byte-parity with the Python SDK is the
 * differential oracle's job (tests/differential/fixtures/group.*).
 */

import { describe, expect, test } from "bun:test";
import Ajv2020 from "ajv/dist/2020";
import pipelineSchema23 from "../schema/pipeline-ir-2.3.json";
import pipelineSchema22 from "../schema/pipeline-ir-2.2.json";
import taskInterfaceSchema from "../schema/task-interface-v1.json";
import { requiredExecutionFeatures } from "../src/ir";
import type { IRNode } from "../src/ir";
import { Pipeline } from "../src/pipeline";
import { PipelineError } from "../src/errors";
import { validatePipeline } from "../src/validate";

const ajv = new Ajv2020({ allErrors: true, strict: true, strictRequired: false });
ajv.addSchema(taskInterfaceSchema);
const validate23 = ajv.compile(pipelineSchema23);
const validate22 = ajv.compile(pipelineSchema22);

function flatGroupPipeline(): Pipeline {
  const p = new Pipeline("per-table", { pipelineId: "per-table" });
  const tables = p.sourceDb("List tables", { query: "SELECT 1", connId: "warehouse", nodeKey: "tables" });
  const perTable = p.group(
    "Per table",
    { map: { over: tables, key: "table_name", onItemFailure: "continue" }, collect: "union", nodeKey: "per_table" },
    (g) => {
      const read = g.code("Read", undefined, { script: "output_data = {'columns': ['c'], 'rows': rows}", nodeKey: "read" });
      g.transform("Shape", read, { rules: [], nodeKey: "shape" });
    },
  );
  p.sinkDb("Write", perTable, { table: "t", connId: "warehouse", nodeKey: "sink" });
  return p;
}

describe("group IR shape", () => {
  test("emits core's contract shape", () => {
    const ir = flatGroupPipeline().toJSON();
    expect(ir.ir_version).toBe("2.3");
    expect(ir.nodes.map((n) => [n.id, n.type])).toEqual([
      ["tables", "source_db"],
      ["per_table", "group"],
      ["sink", "sink_db"],
    ]);
    expect(ir.edges.map((e) => [e.from, e.to]).sort()).toEqual([
      ["per_table", "sink"],
      ["tables", "per_table"],
    ]);

    const grp = ir.nodes.find((n) => n.type === "group") as IRNode;
    expect(grp.collect).toBe("union");
    expect(grp.config.map).toEqual({ over: "tables", key: "table_name", on_item_failure: "continue" });
    expect(grp.capabilities).toEqual(["compute", "dataset-output"]);
    expect(grp.nodes!.map((n) => [n.id, n.type])).toEqual([
      ["read", "code"],
      ["shape", "transform"],
    ]);
    expect(grp.edges!.map((e) => [e.from, e.to])).toEqual([["read", "shape"]]);
  });

  test("inner nodes do not leak to the top level", () => {
    const ir = flatGroupPipeline().toJSON();
    const topIds = ir.nodes.map((n) => n.id);
    expect(topIds).not.toContain("read");
    expect(topIds).not.toContain("shape");
    expect(ir.edges.some((e) => e.from === "read" && e.to === "shape")).toBe(false);
  });

  test("passes local validation", () => {
    expect(validatePipeline(flatGroupPipeline()).errors).toEqual([]);
  });

  test("validates against the 2.3 schema and is rejected by 2.2", () => {
    const ir = flatGroupPipeline().toJSON();
    expect(validate23(ir)).toBe(true);
    // A group node is not expressible in 2.2 (no nodes/edges/collect on a
    // node), so the version bump is load-bearing.
    expect(validate22(ir)).toBe(false);
  });

  test.each(["union", "none", "list"] as const)("collect mode %s round-trips", (mode) => {
    const p = new Pipeline("p");
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    const grp = p.group("G", { map: { over: t, key: "k" }, collect: mode }, (g) => {
      g.code("C", undefined, { script: "output_data = {'columns': [], 'rows': rows}" });
    });
    p.sinkDb("S", grp, { table: "t", connId: "w" });
    expect((p.toJSON().nodes.find((n) => n.type === "group") as IRNode).collect).toBe(mode);
  });

  test("collect defaults to union", () => {
    const p = new Pipeline("p");
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    p.group("G", { map: { over: t, key: "k" } }, (g) => {
      g.code("C", undefined, { script: "output_data = {'columns': [], 'rows': rows}" });
    });
    expect((p.toJSON().nodes.find((n) => n.type === "group") as IRNode).collect).toBe("union");
  });
});

describe("nested groups", () => {
  test("a group nests inside another group's subgraph", () => {
    const p = new Pipeline("nested");
    const tables = p.sourceDb("Tables", { query: "SELECT 1", connId: "w", nodeKey: "tables" });
    const outer = p.group("Per table", { map: { over: tables, key: "tn" }, collect: "list", nodeKey: "outer" }, (g) => {
      const parts = g.sourceDb("Parts", { query: "SELECT 1", connId: "w", nodeKey: "parts" });
      g.group("Per part", { map: { over: parts, key: "pn" }, collect: "union", nodeKey: "inner" }, (g2) => {
        g2.code("Load", undefined, { script: "output_data = {'columns': [], 'rows': rows}", nodeKey: "load" });
      });
    });
    p.sinkDb("Sink", outer, { table: "t", connId: "w" });

    const ir = p.toJSON();
    expect(validate23(ir)).toBe(true);
    const outerNode = ir.nodes.find((n) => n.id === "outer") as IRNode;
    expect(outerNode.collect).toBe("list");
    const innerNode = outerNode.nodes!.find((n) => n.id === "inner") as IRNode;
    expect(innerNode.type).toBe("group");
    expect(innerNode.collect).toBe("union");
    expect(outerNode.edges!.map((e) => [e.from, e.to])).toEqual([["parts", "inner"]]);
    expect(innerNode.nodes!.map((n) => n.id)).toEqual(["load"]);
  });
});

describe("per-item conditions", () => {
  test("a condition inside a group routes each item", () => {
    const p = new Pipeline("cond");
    const t = p.sourceDb("Tables", { query: "SELECT 1", connId: "w", nodeKey: "t" });
    const grp = p.group("Per table", { map: { over: t, key: "tn" }, collect: "none", nodeKey: "g" }, (g) => {
      const read = g.code("Read", undefined, { script: "output_data = {'columns': ['c'], 'rows': rows}", nodeKey: "read" });
      const gate = g.conditionNode("Gate", read, "row_count > 0", "gate");
      const keep = g.transform("Keep", undefined, { rules: [], nodeKey: "keep" });
      const skip = g.transform("Skip", undefined, { rules: [], nodeKey: "skip" });
      gate.when(keep);
      gate.otherwise(skip);
      g.union("Both", keep, skip);
    });
    p.sinkDb("Sink", grp, { table: "t", connId: "w" });

    const ir = p.toJSON();
    expect(validate23(ir)).toBe(true);
    const grpNode = ir.nodes.find((n) => n.id === "g") as IRNode;
    const conditional = grpNode.edges!.filter((e) => e.condition !== undefined);
    expect(conditional.map((e) => [e.from, e.to, e.condition]).sort()).toEqual([
      ["gate", "keep", true],
      ["gate", "skip", false],
    ]);
  });
});

describe("a condition's inputs", () => {
  const start = () => {
    const p = new Pipeline("cond");
    return { p, t: p.sourceDb("Tables", { query: "SELECT 1", connId: "w", nodeKey: "t" }) };
  };

  test("a group can start with a condition", () => {
    const { p, t } = start();
    p.group("Per table", { map: { over: t }, collect: "none", nodeKey: "g" }, (g) => {
      const gate = g.conditionNode("Gate", undefined, "row_count > 0", "gate");
      const keep = g.transform("Keep", undefined, { rules: [], nodeKey: "keep" });
      const skip = g.transform("Skip", undefined, { rules: [], nodeKey: "skip" });
      gate.when(keep);
      gate.otherwise(skip);
      g.union("Both", keep, skip);
    });
    const ir = p.toJSON();
    expect(validate23(ir)).toBe(true);
    const routed = ir.nodes.find((n) => n.id === "g")!.edges!.filter((e) => e.condition !== undefined);
    expect(routed.map((e) => [e.from, e.to, e.condition])).toEqual([
      ["gate", "keep", true],
      ["gate", "skip", false],
    ]);
  });

  test("in a group it still takes only one", () => {
    const { p, t } = start();
    expect(() =>
      p.group("Per table", { map: { over: t } }, (g) => {
        const read = g.code("Read", undefined, { script: "output_data = rows" });
        const gate = g.conditionNode("Gate", g.transform("Left", read, { rules: [] }), "row_count > 0");
        g.transform("Right", read, { rules: [] }).then(gate);
        gate.when(g.transform("Keep", undefined, { rules: [] }));
      }),
    ).toThrow("exactly one input");
  });

  test("outside the group it needs one", () => {
    const { p, t } = start();
    const gate = p.conditionNode("Gate", undefined, "row_count > 0");
    p.group("Per table", { map: { over: t } }, (g) => void g.code("Read", undefined, { script: "output_data = rows" }));
    expect(() => gate.when(p.transform("Keep", undefined, { rules: [] }))).toThrow("exactly one input");
  });
});

describe("execution-feature gate", () => {
  test("a group requires mapped-groups, not node-map", () => {
    const features = requiredExecutionFeatures(flatGroupPipeline().toJSON());
    expect(features).toContain("mapped-groups");
    expect(features).not.toContain("node-map");
  });

  test("the gate recurses into the subgraph", () => {
    const p = new Pipeline("cond");
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    const grp = p.group("G", { map: { over: t, key: "k" }, collect: "none" }, (g) => {
      const read = g.code("Read", undefined, { script: "output_data = {'columns': ['c'], 'rows': rows}" });
      const gate = g.conditionNode("Gate", read, "row_count > 0");
      const keep = g.transform("Keep", undefined, { rules: [] });
      const skip = g.transform("Skip", undefined, { rules: [] });
      gate.when(keep);
      gate.otherwise(skip);
      g.union("Both", keep, skip);
    });
    p.sinkDb("S", grp, { table: "t", connId: "w" });
    const features = requiredExecutionFeatures(p.toJSON());
    expect(features).toContain("mapped-groups");
    expect(features).toContain("conditional-routing");
  });
});

describe("local structural validation", () => {
  test("a missing map is refused", () => {
    const p = new Pipeline("p");
    // @ts-expect-error -- map is required
    expect(() => p.group("G", {}, () => {})).toThrow("map");
  });

  test("a bad collect is refused", () => {
    const p = new Pipeline("p");
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    // @ts-expect-error -- "concat" is not a CollectMode
    expect(() => p.group("G", { map: { over: t, key: "k" }, collect: "concat" }, (g) => g.code("C", undefined, { script: "x" }))).toThrow("collect");
  });

  test("an empty group is refused", () => {
    const p = new Pipeline("p");
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    expect(() => p.group("G", { map: { over: t, key: "k" } }, () => {})).toThrow("no inner nodes");
  });

  test("two terminals are refused", () => {
    const p = new Pipeline("p");
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    expect(() =>
      p.group("G", { map: { over: t, key: "k" } }, (g) => {
        const read = g.code("Read", undefined, { script: "output_data = {'columns': [], 'rows': rows}" });
        g.transform("A", read, { rules: [] });
        g.transform("B", read, { rules: [] });
      }),
    ).toThrow("exactly one terminal");
  });

  test("two entries are refused", () => {
    const p = new Pipeline("p");
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    expect(() =>
      p.group("G", { map: { over: t, key: "k" } }, (g) => {
        const a = g.code("A", undefined, { script: "output_data = {'columns': [], 'rows': rows}" });
        const b = g.code("B", undefined, { script: "output_data = {'columns': [], 'rows': rows}" });
        g.union("Join", a, b);
      }),
    ).toThrow("exactly one entry");
  });

  test("an inner non-group may not map", () => {
    const p = new Pipeline("p");
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    expect(() =>
      p.group("G", { map: { over: t, key: "k" } }, (g) => {
        const items = g.sourceDb("Items", { query: "SELECT 1", connId: "w" });
        g.sourceDb("Rows", { query: "SELECT 1", connId: "w", map: { over: items, key: "id" } });
      }),
    ).toThrow("only a nested group maps");
  });

  test("an edge across the group boundary is refused", () => {
    const p = new Pipeline("p");
    const outside = p.sourceDb("Outside", { query: "SELECT 1", connId: "w" });
    const t = p.sourceDb("T", { query: "SELECT 1", connId: "w" });
    expect(() =>
      p.group("G", { map: { over: t, key: "k" } }, (g) => {
        const inner = g.code("Inner", undefined, { script: "output_data = {'columns': [], 'rows': rows}" });
        outside.then(inner);
      }),
    ).toThrow("crosses a group boundary");
  });

  test("a failed group body leaves the pipeline unchanged and usable", () => {
    const p = new Pipeline("p");
    const src = p.sourceDb("Src", { query: "SELECT 1", connId: "w", nodeKey: "src" });
    const before = p.toJSON();
    expect(() =>
      p.group("G", { map: { over: src, key: "k" } }, (g) => {
        g.code("C", undefined, { script: "output_data = {'columns': [], 'rows': rows}" });
        throw new PipelineError("boom from user code");
      }),
    ).toThrow("boom");
    expect(p.toJSON().nodes.map((n) => n.id)).toEqual(before.nodes.map((n) => n.id));
    expect(p.toJSON().edges).toEqual(before.edges);
    // Still usable.
    p.sinkDb("S", src, { table: "t", connId: "w" });
    expect(p.toJSON().ir_version).toBe("2.0");
  });
});
