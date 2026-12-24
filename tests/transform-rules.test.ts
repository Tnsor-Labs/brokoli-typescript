import { expect, test } from "bun:test";
import { Pipeline, validatePipeline } from "../src/index.js";

test.each([
  [{ type: "select_columns", columns: ["a"] }, 'no transform rule "select_columns"'],
  [{ type: "toString" }, 'no transform rule "toString"'],
  ["drop_null(id)", "no transform rule"],
  [{ type: "sort", column: "a" }, "rule 1 (sort) requires columns"],
  [{ type: "sort", columns: "a" }, "columns must be a list"],
  [{ type: "rename", mapping: {} }, "requires mapping"],
  [{ type: "aggregate", group_by: ["a"] }, "requires agg_fields"],
  [{ type: "agg", group_by: ["a"], aggregations: [{ column: "b", function: "sum" }] }, undefined],
  [{ type: "sort", columns: ["a"], ascending: true }, undefined],
])("a transform rule is checked as the server does: %j", (rule, problem) => {
  const p = new Pipeline("rules");
  p.transform("Shape", p.sourceApi("Rows", { url: "https://example.com/rows" }), { rules: [rule] });
  const errors = validatePipeline(p).errors.map((e) => String(e.message));
  if (problem === undefined) expect(errors).toEqual([]);
  else {
    expect(errors).toHaveLength(1);
    expect(errors[0]).toContain(problem);
  }
});
