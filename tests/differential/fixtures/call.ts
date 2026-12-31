import { Pipeline } from "../../../src/pipeline";

export function build(): Pipeline {
  const pipeline = new Pipeline("Nightly", { pipelineId: "nightly", hooks: { on_node_failure: "https://hooks.example/node" } });
  const result = pipeline.call("Orders", "load-orders", { params: { day: "${run.date}", batch: 20261014, full: true }, retries: 2, retryDelay: 5000 });
  pipeline.sinkFile("Seed", result, {
    path: "/data/seed.sql", format: "sql", table: "runs", dialect: "postgres", createTable: true, batchSize: 50,
  });
  return pipeline;
}
