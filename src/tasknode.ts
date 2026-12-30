/** A task as a `task` node: its ports, its interface and its bundle.
 *
 * A `code` node is a script with one input and one output, both of them rows. A
 * `task` node (ADR-033) is a function in a bundle, with an interface that names
 * what goes in and what comes out. Several inputs, several outputs, and outputs
 * other than rows need one. */

import type { TaskBundle } from "./bundle";
import { nodeBundle, sha256 } from "./bundle";
import type { Helpers, OutputRows, Row, TaskOutput } from "./code";
import { functionSource, helpersPreamble } from "./code";
import { PipelineError } from "./errors";
import { canonicalJSON, codePointCompare } from "./ir";
import { NodeRef } from "./noderef";
import type { BptdType, TaskInterface, TaskPort } from "./schema";

/** The ports of a step that names none (ADR-032 section 6). */
export const INPUT = "input";
export const RESULT = "result";

/** Rows, as a list or an iterable, or with the columns to keep. */
export type TaskRows = TaskOutput | OutputRows;

/** Where a file is that a task returned. */
export type FileInfo = { uri: string; media_type: string; size_bytes: number; checksum: string };

declare const returned: unique symbol;
declare const received: unique symbol;
/** One output of a task, from `output`: the task returns a `T` for it, and
 * another task whose input it is gets a `G`. */
export type OutputPort<T = unknown, G = unknown> = TaskPort & { readonly [returned]?: T; readonly [received]?: G };

/** The outputs of a task: names, for rows, or `output` for each name. */
export type TaskOutputs = readonly string[] | Readonly<Record<string, OutputPort<any, any>>>;
type OutputName<O> = O extends readonly (infer N extends string)[] ? N : keyof O & string;

type ReturnedFor<P> = P extends { readonly [returned]?: infer T } ? T : never;
type OptionalNames<O> = { [N in keyof O]: O[N] extends { cardinality: "optional" } ? N : never }[keyof O];
/** What a task with the outputs `O` returns: a value for each. */
export type NamedResult<O> = O extends readonly string[]
  ? { [N in OutputName<O>]: TaskRows }
  : { [N in Exclude<keyof O, OptionalNames<O>>]: ReturnedFor<O[N]> } & { [N in OptionalNames<O>]?: ReturnedFor<O[N]> | null };

/** One output of a task as a step to connect. A task that it goes into gets a
 * `G`. */
export class OutputRef<G = Row[]> extends NodeRef {
  declare readonly [received]: G;
}
export type OutputRefs<O> = {
  [N in OutputName<O>]: O extends readonly string[] ? OutputRef : N extends keyof O ? (O[N] extends { readonly [received]?: infer G } ? OutputRef<G> : never) : never;
};
/** What a task gets for a step that is its input. */
export type InputOf<R> = R extends OutputRef<infer G> ? G : Row[];

type OptionalPort<T, G> = OutputPort<T, G> & { cardinality: "optional" };

function port(value: TaskPort["value"], optional?: boolean): TaskPort {
  return { value, ...(optional ? { cardinality: "optional" } : {}) };
}

function rows(row?: BptdType): OutputPort<TaskRows, Row[]>;
function rows(row: BptdType | undefined, options: { optional: true }): OptionalPort<TaskRows, Row[]>;
function rows(row?: BptdType, options: { optional?: boolean } = {}): TaskPort {
  return port({ kind: "dataset", row: row ?? { kind: "unknown" } }, options.optional);
}

function file(): OutputPort<Uint8Array | string, FileInfo>;
function file(options: { optional: true }): OptionalPort<Uint8Array | string, FileInfo | null>;
function file(options: { optional?: boolean } = {}): TaskPort {
  return port({ kind: "artifact" }, options.optional);
}

function value(type: BptdType): OutputPort<unknown, unknown>;
function value(type: BptdType, options: { optional: true }): OptionalPort<unknown, unknown>;
function value(type: BptdType, options: { optional?: boolean } = {}): TaskPort {
  return port({ kind: "scalar", type }, options.optional);
}

/** What one output of a task is: `rows`, which the server checks against a
 * schema when you give one; the bytes of a `file`; or one `value`, such as
 * `output.value(schema.int64())`. An `optional` one may be left out. */
export const output = { rows, file, value };

const PORT_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;

function outputPorts(task: string, outputs: TaskOutputs): Record<string, TaskPort> {
  const named = Array.isArray(outputs);
  const names = named ? (outputs as readonly string[]) : Object.keys(outputs);
  if (!names.length || new Set(names).size !== names.length) {
    throw new PipelineError(`Task ${JSON.stringify(task)}: outputs needs one or more different names`);
  }
  return Object.fromEntries(
    names.map((name) => {
      if (typeof name !== "string" || !PORT_NAME.test(name)) {
        throw new PipelineError(
          `Task ${JSON.stringify(task)}: ${JSON.stringify(name)} cannot be the name of an output. ` +
            "A name has letters, digits and _, and does not start with a digit",
        );
      }
      const declared = named ? rows() : (outputs as Record<string, OutputPort>)[name];
      if (!declared?.value?.kind) {
        throw new PipelineError(`Task ${JSON.stringify(task)}: the output ${name} needs output.rows(), output.file() or output.value(type)`);
      }
      return [name, declared];
    }),
  );
}

/** The interface of a task. `inputs` has what goes into each port. */
export function taskInterface(
  task: string,
  inputs: Readonly<Record<string, TaskPort["value"]>>,
  outputs: { named?: TaskOutputs; row?: BptdType },
): TaskInterface {
  for (const name of Object.keys(inputs)) {
    if (!PORT_NAME.test(name)) throw new PipelineError(`Task ${JSON.stringify(task)}: ${JSON.stringify(name)} cannot be the name of an input`);
  }
  return {
    contract: "brokoli.task-interface/v1",
    inputs: Object.fromEntries(Object.entries(inputs).map(([name, value]) => [name, { value }])),
    outputs: outputs.named ? outputPorts(task, outputs.named) : { [RESULT]: rows(outputs.row) },
  };
}

/** The semantic digest of an interface (task-interface-canonicalization.md
 * section 5): the order of a record's fields is not part of it. */
export function interfaceDigest(declared: TaskInterface): string {
  const inOrder = (value: unknown): unknown => {
    if (Array.isArray(value)) return value.map(inOrder);
    if (value === null || typeof value !== "object") return value;
    const copy = Object.fromEntries(Object.entries(value).map(([key, item]) => [key, inOrder(item)]));
    if (copy.kind === "record" && Array.isArray(copy.fields)) {
      copy.fields = [...copy.fields].sort((a, b) => codePointCompare(a.name, b.name));
    }
    return copy;
  };
  return `sha256:${sha256(canonicalJSON(inOrder(declared)))}`;
}

const MODULE = "brokoli_entry";
const SYMBOL = "brokoli_task";

/** What the server calls, after `params`, the helpers and the task itself.
 * `params` and `sleep` are what a code node has under these names. */
const ENTRY = `
const __brokoli_revive = (value) => {
  if (value === null || typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map(__brokoli_revive);
  switch (value.$bptd) {
    case "int64": return BigInt(value.value);
    case "decimal": return value.value;
    case "timestamp": return new Date(value.value);
    case "bytes": return Uint8Array.from(Buffer.from(value.value, "base64"));
  }
  return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, __brokoli_revive(item)]));
};

const __brokoli_rows = (value) => {
  if (!Array.isArray(value?.columns) || !("rows" in value)) return value;
  const { columns, rows } = value;
  if (columns.length === 0) return rows;
  const kept = (row) => Object.fromEntries(columns.map((column) => [column, row[column] ?? null]));
  if (Array.isArray(rows)) return rows.map(kept);
  return (async function* () {
    for await (const row of rows) yield kept(row);
  })();
};

export async function ${SYMBOL}(given) {
  const inputs = {};
  for (const [name, value] of Object.entries(given)) {
    const kind = __brokoli_ports.inputs[name];
    if (!kind) params[name] = __brokoli_revive(value);
    else if (kind === "dataset") inputs[name] = value;
    else {
      // One value, or where a file is, is the only row. None was left out.
      const row = value[0] ?? null;
      inputs[name] = row && kind === "scalar" ? __brokoli_revive(Object.values(row)[0]) : row;
    }
  }
  const returned = await __brokoli_task(__brokoli_ports.named ? inputs : "${INPUT}" in inputs ? inputs.${INPUT} : [], params);
  const { outputs } = __brokoli_ports;
  if (!outputs) return __brokoli_rows(returned);
  if (returned === null || typeof returned !== "object" || Array.isArray(returned)) return returned;
  return Object.fromEntries(
    Object.entries(returned)
      .filter(([name, value]) => value !== null || !outputs[name]?.optional)
      .map(([name, value]) => [name, outputs[name]?.rows ? __brokoli_rows(value) : value]),
  );
}
`;

/** The bundle of a task: its function, its helpers, and what is above. A task
 * with `named` inputs gets them as one object, and another one its rows. */
export function taskBundle(name: string, fn: Function, declared: TaskInterface, named: boolean, helpers?: Helpers): TaskBundle {
  const outputs = Object.entries(declared.outputs);
  const ports = {
    inputs: Object.fromEntries(Object.entries(declared.inputs).map(([input, { value }]) => [input, value.kind])),
    named,
    outputs: outputs.some(([output]) => output !== RESULT)
      ? Object.fromEntries(
          outputs.map(([output, { value, cardinality }]) => [
            output,
            { rows: value.kind === "dataset", optional: cardinality === "optional" },
          ]),
        )
      : undefined,
  };
  const source = [
    "const params = {};",
    "const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));",
    `${helpersPreamble(helpers)}const __brokoli_task = (${functionSource(fn)});`,
    `const __brokoli_ports = ${JSON.stringify(ports)};`,
    ENTRY,
  ].join("\n");
  return nodeBundle(
    { name, interfaceDigest: interfaceDigest(declared), module: MODULE, symbol: SYMBOL },
    { [`${MODULE}.mjs`]: source },
  );
}

