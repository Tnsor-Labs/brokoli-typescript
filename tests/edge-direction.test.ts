import { describe, expect, test } from "bun:test";
import { Pipeline, validatePipeline } from "../src/index";
import type { ValidationIssue } from "../src/validate";

// Parity with brokoli-sdk#129: the server refuses an incoming edge to a
// source-capable node (source_*, dbt, migrate, @source) and an outgoing edge
// from a sink/notify/migrate node (core engine/validate.go,
// validateEdgeSemantics). validatePipeline must refuse them too, at build time.
describe("edge direction validation", () => {
  const edgeErrors = (p: Pipeline): ValidationIssue[] =>
    validatePipeline(p).errors.filter((e) => e.field === "edges");

  const hasError = (errors: ValidationIssue[], nodeName: string, fragment: string): boolean =>
    errors.some((e) => e.nodeName === nodeName && e.message.includes(fragment));

  test("an incoming edge into a source_db is refused", () => {
    const p = new Pipeline("t");
    const a = p.sourceDb("A", { query: "SELECT 1", connId: "pg" });
    const b = p.sourceDb("B", { query: "SELECT 2", connId: "pg" });
    a.then(b);
    expect(hasError(edgeErrors(p), "B", "cannot receive incoming edges")).toBe(true);
  });

  test("an incoming edge into a dbt node is refused", () => {
    const p = new Pipeline("t");
    const raw = p.sourceDb("Raw", { query: "SELECT 1", connId: "w" });
    p.dbt("Models", { command: "build", projectDir: "/app", input: raw });
    expect(hasError(edgeErrors(p), "Models", "(type dbt) cannot receive incoming edges")).toBe(true);
  });

  test("an incoming edge into a migrate node is refused", () => {
    const p = new Pipeline("t");
    const src = p.sourceDb("Src", { query: "SELECT 1", connId: "w" });
    const mig = p.migrate("Mig", { sourceConnId: "a", targetConnId: "b", query: "SELECT 1", table: "t" });
    src.then(mig);
    expect(hasError(edgeErrors(p), "Mig", "cannot receive incoming edges")).toBe(true);
  });

  test("an outgoing edge from a sink_db is refused", () => {
    const p = new Pipeline("t");
    const src = p.sourceDb("Src", { query: "SELECT 1", connId: "w" });
    const sink = p.sinkDb("Sink", src, { table: "t", connId: "w" });
    sink.then(p.notify("Done", undefined, { notifyType: "webhook", webhookUrl: "https://x" }));
    expect(hasError(edgeErrors(p), "Sink", "(type sink_db) cannot have outgoing edges")).toBe(true);
  });

  test("an outgoing edge from a sink_file is refused", () => {
    const p = new Pipeline("t");
    const src = p.sourceDb("Src", { query: "SELECT 1", connId: "w" });
    const sink = p.sinkFile("Sink", src, { path: "/out.csv" });
    sink.then(p.notify("Done", undefined, { notifyType: "webhook", webhookUrl: "https://x" }));
    expect(hasError(edgeErrors(p), "Sink", "cannot have outgoing edges")).toBe(true);
  });

  test("an outgoing edge from a sink_api is refused", () => {
    const p = new Pipeline("t");
    const src = p.sourceDb("Src", { query: "SELECT 1", connId: "w" });
    const sink = p.sinkApi("Sink", src, { url: "https://x" });
    sink.then(p.notify("Done", undefined, { notifyType: "webhook", webhookUrl: "https://x" }));
    expect(hasError(edgeErrors(p), "Sink", "cannot have outgoing edges")).toBe(true);
  });

  test("an outgoing edge from a notify node is refused", () => {
    const p = new Pipeline("t");
    const src = p.sourceDb("Src", { query: "SELECT 1", connId: "w" });
    const note = p.notify("Note", src, { notifyType: "webhook", webhookUrl: "https://x" });
    note.then(p.sinkDb("Sink", undefined, { table: "t", connId: "w" }));
    expect(hasError(edgeErrors(p), "Note", "(type notify) cannot have outgoing edges")).toBe(true);
  });

  test("an outgoing edge from a migrate node is refused", () => {
    const p = new Pipeline("t");
    const mig = p.migrate("Mig", { sourceConnId: "a", targetConnId: "b", query: "SELECT 1", table: "t" });
    mig.then(p.sinkDb("Sink", undefined, { table: "t", connId: "w" }));
    expect(hasError(edgeErrors(p), "Mig", "(type migrate) cannot have outgoing edges")).toBe(true);
  });

  test("the map-over edge into a mapped source is allowed", () => {
    // A mapped node runs once per item of an upstream collection, and that
    // single map-over edge is the one incoming edge a source may have.
    const p = new Pipeline("t");
    const customers = p.sourceDb("Customers", { query: "SELECT id FROM customers", connId: "shop" });
    const orders = p.sourceDb("Orders", {
      query: "SELECT * FROM orders WHERE customer_id = ${item.id}",
      connId: "shop",
      map: { over: customers, key: "id" },
    });
    orders.then(p.sinkDb("Out", undefined, { table: "o", connId: "shop" }));
    expect(validatePipeline(p).valid).toBe(true);
  });

  test("a non-map-over edge into a mapped source is still refused", () => {
    const p = new Pipeline("t");
    const customers = p.sourceDb("Customers", { query: "SELECT id FROM customers", connId: "shop" });
    const other = p.sourceDb("Other", { query: "SELECT 1", connId: "shop" });
    const orders = p.sourceDb("Orders", {
      query: "SELECT * FROM orders WHERE customer_id = ${item.id}",
      connId: "shop",
      map: { over: customers, key: "id" },
    });
    other.then(orders);
    expect(hasError(edgeErrors(p), "Orders", "cannot receive incoming edges")).toBe(true);
  });

  test("a source to sink pipeline has no edge-direction error", () => {
    const p = new Pipeline("t");
    const src = p.sourceDb("Src", { query: "SELECT 1", connId: "w" });
    src.then(p.sinkDb("Sink", undefined, { table: "t", connId: "w" }));
    expect(edgeErrors(p)).toEqual([]);
  });
});
