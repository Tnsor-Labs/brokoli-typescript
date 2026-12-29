import { Pipeline } from "../../../src/pipeline";

export function build(): Pipeline {
  const pipeline = new Pipeline("Copy changes", { pipelineId: "copy-changes" });
  pipeline.migrate("New orders", {
    sourceConnId: "crm",
    targetConnId: "dwh",
    query: "SELECT * FROM orders",
    table: "orders",
    mode: "upsert",
    keyColumns: ["id"],
    createTable: true,
    cursorColumn: "updated_at",
    cursorNullPolicy: "stop",
    driftPolicy: "fail",
    routeRejects: true,
    dedupPolicy: "latest",
  });
  pipeline.migrate("Follow customers", {
    sourceConnId: "crm",
    targetConnId: "dwh",
    table: "customers",
    keyColumns: ["id"],
    cdc: true,
    sourceTable: "public.customers",
    cdcMaxBatch: 500,
    deletePolicy: "soft_delete",
  });
  return pipeline;
}
