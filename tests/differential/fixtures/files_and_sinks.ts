import { Pipeline } from "../../../src/pipeline";

export function build(): Pipeline {
  const pipeline = new Pipeline("Files and sinks", { pipelineId: "files-and-sinks" });
  const orders = pipeline.sourceFile("Orders", {
    path: "inbound/orders_*.csv",
    connId: "partner",
    pick: "newest",
    afterRead: { moveTo: "archive/" },
  });
  pipeline.sinkFile("Per day", orders, {
    path: "orders/${item.region}/${item.day}.csv",
    map: { over: orders, groupBy: ["region", "day"], maxParallel: 8 },
  });
  pipeline.sinkApi("Per region", orders, { url: "https://api.example.com/${item.region}", map: { over: orders, groupBy: "region" } });
  pipeline.sinkDb("Upsert", orders, { table: "orders", connId: "db", mode: "upsert", keyColumns: ["id"], map: { over: orders, key: "id" } });
  return pipeline;
}
