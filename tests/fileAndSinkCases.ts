/** Pipelines a v0.29.0 server refuses when they are saved, and ones it takes.
 * file-and-sink-options.test.ts checks them against validatePipeline, and the
 * integration tests against a server, so the two cannot drift apart. */

import { type NodeMap, type NodeRef, Pipeline } from "../src/pipeline";

type Build = (p: Pipeline) => unknown;
type FileOptions = NonNullable<Parameters<Pipeline["sourceFile"]>[1]>;
type Sink = (p: Pipeline, rows: NodeRef, map: NodeMap) => unknown;

const file = (options: Record<string, unknown>): Build => (p) =>
  p.sourceFile("Read", { path: "inbound/a.csv", ...options } as FileOptions);
const sink = (build: Sink, groupBy: NodeMap["groupBy"] = "region"): Build => (p) => {
  const rows = p.sourceDb("Rows", { query: "SELECT 1", connId: "db" });
  build(p, rows, { over: rows, groupBy });
};
const upsert = (options: Record<string, unknown> = {}): Build =>
  sink((p, rows, map) => p.sinkDb("Write", rows, { table: "t", connId: "db", mode: "upsert", keyColumns: ["id"], map, ...options }));

export const REFUSED: Record<string, Build> = {
  "pick of another kind": file({ pick: "oldest" }),
  "pattern in a directory": file({ pick: "newest", path: "in*/a.csv" }),
  "pattern without a file name": file({ pick: "newest", path: "inbound/" }),
  "moveTo without a directory": file({ afterRead: { moveTo: " " } }),
  "moveTo above": file({ afterRead: { moveTo: "../archive" } }),
  "moveTo the same directory": file({ afterRead: { moveTo: "./inbound//" } }),
  "moveTo the directory of a bare name": file({ path: "a.csv", afterRead: { moveTo: "./" } }),
  "moveTo the root it is read from": file({ path: "//a.csv", afterRead: { moveTo: "/" } }),
  "sinkFile with one path": sink((p, rows, map) => p.sinkFile("Write", rows, { path: "a.csv", map })),
  "sinkFile value outside the path": sink((p, rows, map) =>
    p.sinkFile("Write", rows, { path: "${item.region}.csv", connId: "${item.region}", map })),
  "sinkFile value without a map": sink((p, rows) => p.sinkFile("Write", rows, { path: "${item.region}.csv" })),
  "sinkApi value without a map": sink((p, rows) => p.sinkApi("Write", rows, { url: "https://a.example/${item.region}" })),
  "sinkApi value in a header name": sink((p, rows) =>
    p.sinkApi("Write", rows, { url: "https://a.example", headers: { "X-${item.region}": "1" } })),
  "sinkDb append": upsert({ mode: "append" }),
  "sinkDb createTable": upsert({ createTable: true }),
  "sinkDb truncate": upsert({ truncate: true }),
  "sinkDb value in the table": upsert({ table: "t_${item.region}" }),
};

export const ACCEPTED: Record<string, Build> = {
  pick: file({ pick: "newest", path: "inbound/a_*.csv" }),
  "pick with a variable": file({ pick: "newest", path: "*_${interval.start|date:YYYY/MM}.csv" }),
  "pattern characters without pick": file({ path: "in*/a[1].csv" }),
  afterRead: file({ afterRead: { moveTo: "archive/" } }),
  "afterRead below": file({ afterRead: { moveTo: "inbound/done" } }),
  sinkFile: sink((p, rows, map) => p.sinkFile("Write", rows, { path: "${item.region}/${item.day}.csv", map }), ["region", "day"]),
  "sinkFile by row": (p) => {
    const rows = p.sourceDb("Rows", { query: "SELECT 1", connId: "db" });
    p.sinkFile("Write", rows, { path: "${item.id}.csv", map: { over: rows } });
  },
  sinkApi: sink((p, rows, map) => p.sinkApi("Write", rows, { url: "https://a.example/${item.region}", map })),
  sinkDb: upsert(),
  "sinkDb createTable off": upsert({ createTable: false }),
};

export function pipelineOf(name: string, build: Build, prefix = "case"): Pipeline {
  const p = new Pipeline(name, { pipelineId: `${prefix}-${name.replaceAll(" ", "-").toLowerCase()}` });
  build(p);
  return p;
}
