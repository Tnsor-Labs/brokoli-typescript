import { describe, expect, test } from "bun:test";
import { Client } from "../src/client";
import { irDigest } from "../src/ir";
import { Pipeline } from "../src/pipeline";

describe("overlap", () => {
  test("is in the IR, but for the default", () => {
    expect(new Pipeline("P", { overlap: "wait" }).toJSON().overlap).toBe("wait");
    expect(new Pipeline("P", { overlap: "skip" }).toJSON().overlap).toBe("skip");
    expect(new Pipeline("P", { overlap: "allow" }).toJSON()).not.toHaveProperty("overlap");
    expect(new Pipeline("P").toJSON()).not.toHaveProperty("overlap");
  });

  test("the default is no part of the digest, however a server writes it", () => {
    const ir = new Pipeline("P").toJSON();
    for (const overlap of ["allow", ""]) expect(irDigest({ ...ir, overlap: overlap as never })).toBe(irDigest(ir));
    expect(irDigest({ ...ir, overlap: "wait" })).not.toBe(irDigest(ir));
  });

  test("another value is refused", () => {
    for (const overlap of ["sometimes", ""]) {
      expect(() => new Pipeline("P", { overlap: overlap as never })).toThrow(/one of allow, wait, skip/);
    }
  });

  test("a server that would ignore it is refused", async () => {
    for (const features of [["union"], undefined]) {
      const fetcher = (async () => new Response(JSON.stringify({
        supported_ir_versions: ["2.0"],
        supported_execution_features: features,
      }))) as unknown as typeof fetch;
      const client = new Client("http://server", { fetch: fetcher });
      await expect(client.preflight(new Pipeline("P", { overlap: "wait" }))).rejects.toThrow(/run-overlap/);
      await client.preflight(new Pipeline("P"));
    }
  });
});
