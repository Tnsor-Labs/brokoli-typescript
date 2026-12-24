import { Pipeline } from "../../../src/pipeline";

export function build(): Pipeline {
  const pipeline = new Pipeline("Report", {
    pipelineId: "report",
    enabled: false,
    params: { region: "emea", day: 20261014, full: true },
    dependsOn: [
      "customers",
      new Pipeline("Orders", { pipelineId: "orders" }),
      { pipeline: "stock", trigger: true, whenPaused: true },
      { pipeline: "rates", state: "completed", within: 3600 },
    ],
  });
  const rows = pipeline.plugin("Read", "source_acme", { stream: "orders", config: { region: "${param.region}" } });
  const clean = pipeline.plugin("Clean", "acme_clean", { input: rows });
  pipeline.sinkFile("Save", clean, { path: "/data/report.csv", format: "csv" });
  return pipeline;
}
