import { describe, expect, test } from "bun:test";
import { Pipeline, validatePipeline } from "../src/index";

// brokoli-typescript#34: a sink_api body that never references {{rows}} drops
// every row of each batch, so the server refuses it; validatePipeline must too.
describe("sink_api body_template validation", () => {
  const validateWithBody = (body: unknown) => {
    const p = new Pipeline("Sink body");
    const src = p.sourceFile("In", { path: "in.csv" });
    p.sinkApi("Hook", src, { url: "https://api.example/ingest", body });
    return validatePipeline(p);
  };

  test("an absent body is valid: the rows array is the whole request body", () => {
    const p = new Pipeline("Sink body");
    const src = p.sourceFile("In", { path: "in.csv" });
    p.sinkApi("Hook", src, { url: "https://api.example/ingest" });
    expect(validatePipeline(p).valid).toBe(true);
  });

  test("a top-level {{rows}} placeholder is valid", () => {
    expect(validateWithBody("{{rows}}").valid).toBe(true);
  });

  test("the placeholder nested in an object value is valid", () => {
    expect(validateWithBody({ records: "{{rows}}" }).valid).toBe(true);
  });

  test("the placeholder nested in an array element is valid", () => {
    expect(validateWithBody({ batch: { items: ["{{rows}}"] } }).valid).toBe(true);
  });

  test("a body that never references {{rows}} is refused", () => {
    const errors = validateWithBody({ records: "data" }).errors;
    expect(errors).toContainEqual(expect.objectContaining({ field: "body_template" }));
    expect(errors.some((e) => e.message.includes("{{rows}}"))).toBe(true);
  });

  test("a non-placeholder scalar body is refused", () => {
    expect(validateWithBody("data").errors).toContainEqual(
      expect.objectContaining({ field: "body_template" }),
    );
  });

  test("the placeholder as an object key does not count", () => {
    expect(validateWithBody({ "{{rows}}": "data" }).errors).toContainEqual(
      expect.objectContaining({ field: "body_template" }),
    );
  });
});
