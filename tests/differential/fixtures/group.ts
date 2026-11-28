import { Pipeline } from "../../../src/pipeline";

export function build(): Pipeline {
  const pipeline = new Pipeline("Mapped groups", { pipelineId: "mapped-groups" });

  const tables = pipeline.sourceDb("Tables", { query: "SELECT table_name FROM information_schema.tables", connId: "warehouse" });
  const perTable = pipeline.group("Per table", { map: { over: tables, key: "table_name", onItemFailure: "continue" }, collect: "union" }, (g) => {
    const read = g.code("Read", undefined, { script: "output_data = {'columns': ['table_name'], 'rows': rows}" });
    g.transform("Shape", read, { rules: [{ type: "rename", mapping: { a: "b" } }] });
  });
  pipeline.sinkDb("Sink one", perTable, { table: "all_tables", connId: "warehouse" });

  const parts = pipeline.sourceDb("Parts", { query: "SELECT part FROM parts", connId: "warehouse" });
  const perPart = pipeline.group("Per partition", { map: { over: parts, key: "part" }, collect: "list" }, (g) => {
    g.code("Load", undefined, { script: "output_data = {'columns': ['part'], 'rows': rows}" });
  });
  pipeline.sinkDb("Sink two", perPart, { table: "all_parts", connId: "warehouse" });

  return pipeline;
}
