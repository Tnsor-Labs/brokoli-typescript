import { output, Pipeline, schema } from "../../../src";
import type { PipelineIR } from "../../../src";

export function build(): Pipeline {
  const p = new Pipeline("Task ports", { pipelineId: "task-ports" });
  const payments = p.sourceFile("Payments", { path: "/data/payments.csv" });
  const outputs = {
    result: output.rows(schema.record({ id: schema.int64(), amount: schema.nullable(schema.float64()) })),
    refunds: output.rows(),
    rejected: output.rows(undefined, { optional: true }),
    archive: output.file(),
    count: output.value(schema.int64()),
  };
  const parts = p.task("Split", payments, () => ({ result: [], refunds: [], archive: "", count: 0 }), { outputs, retries: 2 });
  p.task("Report", { paid: parts.result, returned: parts.refunds, count: parts.count, file: parts.archive }, () => [], {
    parameters: { limit: { type: schema.int64(), required: false, default: 5 } },
  });
  p.task("Count", parts.rejected, () => [], { node: "task" });
  p.sinkFile("Refunds", parts.refunds, { path: "/data/refunds.csv", format: "csv" });

  const ir: PipelineIR = p.toJSON();
  for (const { config } of ir.nodes) {
    if (config.task_bundle) config.task_bundle = { ...config.task_bundle as object, digest: `sha256:${"0".repeat(64)}` };
  }
  p.toJSON = () => ir;
  return p;
}
