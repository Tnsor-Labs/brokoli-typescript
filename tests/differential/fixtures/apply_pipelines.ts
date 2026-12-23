import { Pipeline } from "../../../src/pipeline";

export function build(): Pipeline {
  const pipeline = new Pipeline("Shop loads", { pipelineId: "shops" });
  const rows = pipeline.sourceFile("Definitions", { path: "/data/pipelines.json", format: "json" });
  pipeline.applyPipelines("Apply", rows, { apply: "auto", maxPipelines: 200, maxNodes: 20, allowEmpty: false, runOnInputChange: true });
  return pipeline;
}
