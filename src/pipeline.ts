/**
 * Pipeline authoring: the builder, node references, and the factory
 * catalog. Compiles to the IR in ./ir; parity with the Python SDK's
 * emissions is enforced by the differential suite.
 */

import { PipelineError } from "./errors";
import { MAPPABLE_SINKS } from "./nodeRules";
import {
  filterScript,
  helpersPreamble,
  mapScript,
  sensorScript,
  sinkScript,
  sourceScript,
  taskScript,
  validateScript,
} from "./code";
import type {
  Helpers,
  Row,
  RowMapper,
  RowPredicate,
  SensorFunction,
  SinkFunction,
  SourceFunction,
  TaskFunction,
  TaskParams,
  TaskRows,
  ValidateFunction,
} from "./code";
import type { Capability, CollectMode, Config, Edge, IRNode, PipelineIR } from "./ir";
import { compileDependencies } from "./dependencies";
import type { Dependency, DependencyRule, PipelineReference } from "./dependencies";
import { NODE_TYPES, NODE_TYPE_CAPABILITIES, irDigest, renderIR } from "./ir";
import { PaginationStrategy } from "./pagination";
import type { Connection } from "./resources";
import { joinDatasetSchema, projectDatasetSchema, typedValue } from "./schema";
import type { BptdType, DatasetSchema, ParameterDeclaration, TaskInterface, TaskPort } from "./schema";
import { buildTaskInterface } from "./schema";
import type { Expression } from "./expression";
import { BUNDLE_FORMAT } from "./bundle";
import type { TaskBundle } from "./bundle";
import { NodeRef } from "./noderef";
import { INPUT, OutputRef, RESULT, taskBundle, taskInterface } from "./tasknode";
import type { InputOf, NamedResult, OutputRefs, TaskOutputs } from "./tasknode";

/** The engine's generic per-node retry and timeout knobs. `retryDelay`
 * is in milliseconds and `timeout` in seconds, as the editor labels them. */
export type RetryOptions = {
  retries?: number;
  retryBackoff?: string;
  retryDelay?: number;
  timeout?: number;
};

/** `pool` puts a node in a named concurrency pool on the server; without
 * it a node joins the pool of its `connId`. */
export type PoolOption = { pool?: string };

function retryConfig(options: RetryOptions): Config {
  return {
    max_retries: options.retries,
    retry_backoff: options.retries === undefined ? undefined : options.retryBackoff || "exponential",
    retry_delay: options.retryDelay,
    timeout: options.timeout,
  };
}

export type BashOptions = RetryOptions & PoolOption & {
  command?: string;
  workingDir?: string;
  env?: Record<string, string>;
  maxMemoryMb?: number;
  maxCpuSeconds?: number;
  nodeKey?: string;
};

/** Which row an upsert writes when several have the same key. */
export type DedupPolicy = "latest" | "first" | "fail";

/** A migrate partition: ranges of one column copied in parallel, each
 * retried on its own. Dates are RFC3339 strings or Date objects. */
export type MigratePartition = {
  column: string;
  strategy: "numeric" | "date";
  boundaries: Array<number | string | Date>;
  maxParallel?: number;
};

export type ApplyPipelinesOptions = {
  apply?: "review" | "auto";
  /** The run fails when more are returned. The server's default is 100, and its limit 1000. */
  maxPipelines?: number;
  /** The most nodes in each pipeline, up to 500. */
  maxNodes?: number;
  /** Accept an input without rows, which retires every pipeline this one made. Otherwise the run fails. */
  allowEmpty?: boolean;
  /** Also run after another pipeline in the workspace writes a file or table that this one reads. */
  runOnInputChange?: boolean;
  nodeKey?: string;
};

export type WaitCondition = "file_exists" | "http" | "interval_elapsed" | "pipeline";

/** A wait duration: a Go duration string such as "90s" or "2h30m", or a
 * number of seconds. */
export type Duration = string | number;

function goDuration(value: Duration | undefined): string | undefined {
  if (value === undefined || typeof value === "string") return value;
  return Number.isInteger(value) ? `${value}s` : `${Math.round(value * 1000)}ms`;
}

/** An actually-fine contract: its IR, or an object that produces it
 * (actually-fine's TypeScript `Contract`). */
export type ContractInput = Record<string, unknown> | { toIR(): unknown };

function contractIR(contract: ContractInput | undefined): unknown {
  if (contract && typeof (contract as { toIR?: unknown }).toIR === "function") {
    return (contract as { toIR(): unknown }).toIR();
  }
  return contract === undefined ? undefined : structuredClone(contract);
}

/** JSON with object keys sorted at every level and no whitespace: the
 * same string the Python SDK's json.dumps(sort_keys=True,
 * separators=(",", ":")) produces for the same value. */
function stableJSON(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJSON).join(",")}]`;
  if (value && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>)
      .filter(([, child]) => child !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return `{${entries.map(([key, child]) => `${JSON.stringify(key)}:${stableJSON(child)}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

/** Node id base: lowercase, [a-z0-9_] only, max 20 chars, "node" fallback
 * — must match the Python SDK's allocator for cross-SDK id parity. */
// Mirrors the Python SDK's _make_id exactly: lowercase, spaces become
// underscores, every remaining non-alphanumeric is dropped (Python's
// str.isalnum is Unicode-aware, hence \p{L}\p{N}), truncate to 20 code
// points. "Read A" -> "read_a", not "reada".
function cleanName(name: string): string {
  const kept = Array.from(name.toLowerCase().replaceAll(" ", "_"))
    .filter((ch) => /[\p{L}\p{N}_]/u.test(ch))
    .slice(0, 20)
    .join("");
  return kept || "node";
}

/** What Python's `str.title()` gives: a letter is a capital unless the one
 * before it has upper and lower case, so `load2db` is `Load2Db`. */
function titleCase(words: string): string {
  let previousHasCase = false;
  return Array.from(words, (letter) => {
    const inWord = previousHasCase;
    previousHasCase = /\p{Cased}/u.test(letter);
    if (inWord) return letter.toLowerCase();
    // Georgian has capitals only for text written in capitals.
    return /\p{Script=Georgian}/u.test(letter) ? letter : letter.toUpperCase();
  }).join("");
}

/** Derive a display name from a function's own declared name, mirroring
 * the Python SDK's `func.__name__.replace("_", " ").title()` for the
 * fn.name-only overloads of task()/map() (ADR-034 item 4). Only function
 * declarations and named function expressions qualify: fn.name is
 * unreliable for arrow functions and is destroyed by bundler
 * minification either way, so anything else must still pass an explicit
 * name — this never guesses. */
function deriveNodeName(fn: Function): string {
  const source = Function.prototype.toString.call(fn).trim();
  if (!/^(?:async\s+)?function\b/.test(source) || !fn.name) {
    throw new PipelineError(
      "task(fn)/map(fn) can only derive a name from a function declaration or named function expression; " +
        "pass an explicit name for arrow functions, anonymous functions, or minified builds.",
    );
  }
  return titleCase(
    fn.name
      .replace(/([\p{Lowercase}\p{Nd}])(?=\p{Uppercase})/gu, "$1 ")
      .replace(/(\p{Uppercase})(?=\p{Uppercase}\p{Lowercase})/gu, "$1 ")
      .replaceAll("_", " "),
  );
}

// Mirrors the Python SDK's _generate_pipeline_id: lowercase, spaces to
// hyphens, strip everything outside [a-z0-9-], collapse hyphen runs,
// trim leading/trailing hyphens.
function slugify(name: string): string {
  return name
    .toLowerCase()
    .replaceAll(" ", "-")
    .replace(/[^a-z0-9-]/g, "")
    .replace(/-+/g, "-")
    .replace(/^-+|-+$/g, "");
}

/** Unwrap ResourceRef/InterpolationRef values anywhere in a config tree. */
function wireValue(value: unknown): unknown {
  if (value && typeof value === "object" && "irValue" in value && typeof (value as { irValue: unknown }).irValue === "function") {
    return (value as { irValue: () => unknown }).irValue();
  }
  if (Array.isArray(value)) return value.map(wireValue);
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>).map(([key, child]) => [key, wireValue(child)]),
    );
  }
  return value;
}

/** Build a config object, dropping null/undefined values — the SDK never
 * emits a key it has nothing to say about (fail-closed decoders reject
 * unknowns, and absent beats null everywhere in the IR). */
function buildConfig(entries: Record<string, unknown>): Config {
  const config: Config = {};
  for (const [key, value] of Object.entries(entries)) {
    if (value !== undefined && value !== null) config[key] = wireValue(value);
  }
  return config;
}

export type TaskOptions = {
  retries?: number;
  retryBackoff?: string;
  timeout?: number;
  maxMemoryMb?: number;
  maxCpuSeconds?: number;
  nodeKey?: string;
  helpers?: Helpers;
  /** ADR-032 rollout step 3: this task's input/output row schema,
   * built with `schema.record(...)` -- explicit, since TypeScript
   * cannot recover erased generic types at runtime. Omit either side
   * to leave it unknown; omit both for no interface at all. */
  input?: BptdType;
  output?: BptdType;
  /** ADR-032 rollout step 3: typed pipeline parameters this task reads,
   * built with `parameter.number(...)`/`parameter.string(...)`/etc.
   * Merged onto the owning Pipeline -- two task() calls sharing a name
   * must declare it identically, or Pipeline throws naming the
   * conflict. */
  parameters?: Record<string, ParameterDeclaration>;
  /** Run the task once per item of an upstream collection (ADR-050):
   * each run's `rows` holds that one row. See `NodeMap`. */
  map?: NodeMap;
};

/** The options of a task that is a `task` node: a bundle that runs in a Node.js
 * process of its own, with an interface that the server checks on both sides. */
export type TaskNodeOptions<O extends TaskOutputs | undefined = TaskOutputs | undefined> = TaskOptions & {
  /** The names of the outputs, for a task with several. It returns an object
   * with a value for each: rows, or what `output` says for the name. */
  outputs?: O;
  /** The schema of the rows of each input, for a task with named inputs. */
  inputs?: Record<string, BptdType>;
  /** `"task"` makes a task with one input and one output a `task` node too.
   * One with named inputs or outputs always is. */
  node?: "code" | "task";
};

export type MapOptions = { columns?: string[]; nodeKey?: string; helpers?: Helpers };

/** ADR-050: run a node once per item of an upstream collection, instead
 * of once over its whole input. The `map` option of `code()`,
 * `sourceDb()`, `sourceApi()`, `task()` and the sinks, compiled to the node's `map`
 * block. Not to be confused with `pipeline.map(fn)`, which applies a
 * function to each row inside one node: this runs the whole node once per
 * row, each row its own instance with its own status.
 *
 * The server sets the defaults and ceilings of `maxItems` and
 * `maxParallel`, and refuses at save what it cannot honour. */
export type NodeMap = {
  /** The node whose output rows are the items, or a record of name to
   * node to zip several collections item by item (each item is that
   * position's row from each, merged). */
  over: NodeRef | Record<string, NodeRef>;
  /** The item column whose value identifies the item. Values must be
   * present and unique. Without it, items are identified by position. */
  key?: string;
  /** For sinks only: the column, or columns, whose values split the input
   * into items, each of which writes all of its rows. Without it every row
   * is an item. Not with `key`: the values are the key. */
  groupBy?: string | string[];
  /** The most items the node may fan out into; more fail the node. */
  maxItems?: number;
  /** How many items run at once. */
  maxParallel?: number;
  /** "fail" (default) stops at the first failed item, "continue" runs
   * every item and then fails if any did, "skip" leaves failed items out. */
  onItemFailure?: "fail" | "continue" | "skip";
};

const ON_ITEM_FAILURE = ["fail", "continue", "skip"];
const COLLECT_MODES: CollectMode[] = ["union", "none", "list"];

function positiveInt(name: string, value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isInteger(value) || value < 1) {
    throw new PipelineError(`map.${name} must be a whole number of at least 1, got ${JSON.stringify(value)}`);
  }
  return value;
}

/** The IR `map` block for `spec`, and the upstream nodes that need an
 * edge to the mapped node (the server requires one from each). Checked
 * before the node is registered, so a bad spec leaves nothing behind. */
function mapBlock(spec: NodeMap): { block: Config; refs: NodeRef[] } {
  if (!spec || typeof spec !== "object") throw new PipelineError("map must be an object with over");
  let over: string | Record<string, string>;
  let refs: NodeRef[];
  if (spec.over instanceof NodeRef) {
    over = spec.over.nodeId;
    refs = [spec.over];
  } else if (spec.over && typeof spec.over === "object") {
    const entries = Object.entries(spec.over);
    if (!entries.length) throw new PipelineError("map.over needs at least one collection");
    for (const [name, ref] of entries) {
      if (!name) throw new PipelineError("map.over collection names must be non-empty");
      if (!(ref instanceof NodeRef)) throw new PipelineError(`map.over.${name} must be an upstream node`);
    }
    over = Object.fromEntries(entries.map(([name, ref]) => [name, ref.nodeId]));
    refs = entries.map(([, ref]) => ref);
  } else {
    throw new PipelineError("map.over must be an upstream node or a record of name to node");
  }
  if (spec.key !== undefined && (typeof spec.key !== "string" || !spec.key.trim())) {
    throw new PipelineError(`map.key must be a column name, got ${JSON.stringify(spec.key)}`);
  }
  if (spec.onItemFailure !== undefined && !ON_ITEM_FAILURE.includes(spec.onItemFailure)) {
    throw new PipelineError(`map.onItemFailure must be one of ${ON_ITEM_FAILURE.join(", ")}, got ${JSON.stringify(spec.onItemFailure)}`);
  }
  if (spec.groupBy !== undefined) {
    const columns = typeof spec.groupBy === "string" ? [spec.groupBy] : spec.groupBy;
    if (
      !Array.isArray(columns) || !columns.length ||
      columns.some((c) => typeof c !== "string" || !c.trim()) || new Set(columns).size !== columns.length
    ) {
      throw new PipelineError(`map.groupBy must be a column name or a list of them, each once, got ${JSON.stringify(spec.groupBy)}`);
    }
    if (spec.key !== undefined) throw new PipelineError("map takes key or groupBy, not both: the groupBy values are the key");
  }
  const block: Config = { over };
  if (spec.key !== undefined) block.key = spec.key;
  if (spec.groupBy !== undefined) block.group_by = spec.groupBy;
  const maxItems = positiveInt("maxItems", spec.maxItems);
  if (maxItems !== undefined) block.max_items = maxItems;
  const maxParallel = positiveInt("maxParallel", spec.maxParallel);
  if (maxParallel !== undefined) block.max_parallel = maxParallel;
  if (spec.onItemFailure !== undefined) block.on_item_failure = spec.onItemFailure;
  return { block, refs };
}

export { NodeRef };
export class DatasetRef extends NodeRef {}
export class ScalarRef extends NodeRef {}
export class ArtifactRef extends NodeRef {}
export class CollectionRef extends NodeRef {
  collect(name = `${this.nodeId} (Collected)`): DatasetRef {
    return this.pipeline.union(name, this);
  }
}

export class ConditionRef extends NodeRef {
  /** The true branch. */
  when<T extends NodeRef>(target: T): T {
    this.pipeline.branch(this, target, true);
    return target;
  }
  /** The false branch. */
  otherwise<T extends NodeRef>(target: T): T {
    this.pipeline.branch(this, target, false);
    return target;
  }
}

const REF_KINDS: Record<string, new (id: string, p: Pipeline, kind: string) => NodeRef> = {
  node: NodeRef,
  dataset: DatasetRef,
  scalar: ScalarRef,
  artifact: ArtifactRef,
  condition: ConditionRef,
  collection: CollectionRef,
};

const HOOK_TYPES = ["webhook", "slack", "email"] as const;
const HOOK_NAMES = ["on_start", "on_success", "on_failure", "on_node_failure"] as const;

export type Hook = {
  type: (typeof HOOK_TYPES)[number];
  url: string;
  enabled: boolean;
  extra?: Record<string, unknown>;
};

/** What authors may pass: a bare URL (becomes an enabled webhook, as in
 * the Python SDK's _coerce_hook) or a partial hook object. */
export type HookInput = string | { type?: string; url: string; enabled?: boolean; extra?: Record<string, unknown> };

function coerceHook(name: string, value: HookInput): Hook {
  if (typeof value === "string") {
    return { type: "webhook", url: value, enabled: true };
  }
  const type = value.type ?? "webhook";
  if (!(HOOK_TYPES as readonly string[]).includes(type) || !value.url) {
    throw new PipelineError(`hooks.${name} needs a url and a type in ${HOOK_TYPES.join("/")}`);
  }
  const out: Hook = { type: type as Hook["type"], url: value.url, enabled: value.enabled ?? true };
  if (value.extra && Object.keys(value.extra).length) out.extra = value.extra;
  return out;
}

/** `params` as the text that `${param.name}` reads. */
function textParams(params: Record<string, unknown> = {}): Record<string, string> {
  return Object.fromEntries(
    Object.entries(params)
      .filter(([, value]) => value !== undefined)
      .map(([key, value]) => [key, typeof value === "string" ? value : JSON.stringify(value)]),
  );
}

type PluginKind = "source" | "sink" | "transform" | "action";

const PLUGIN_CAPABILITIES: Record<PluginKind, Capability[]> = {
  source: ["source", "dataset-output"],
  sink: ["sink"],
  transform: ["compute", "dataset-output"],
  action: ["compute", "dataset-output"],
};

export type PluginOptions = {
  stream?: string;
  config?: Config;
  input?: NodeRef;
  kind?: PluginKind;
  nodeKey?: string;
};

const OVERLAPS = ["allow", "wait", "skip"] as const;
export type Overlap = (typeof OVERLAPS)[number];

export type PipelineOptions = {
  pipelineId?: string;
  description?: string;
  schedule?: string;
  scheduleTimezone?: string;
  /** Replay missed schedule intervals after downtime (server v0.10.78+;
   * deploy preflight requires the data_intervals feature). */
  catchUp?: boolean;
  /** What a new run does while another one of this pipeline has not ended:
   * start as well (`allow`, the default), `wait` for it, or `skip`, in which
   * case the new run is in the history as blocked. */
  overlap?: Overlap;
  tags?: string[];
  /** Pipelines whose last run must have succeeded, or a rule for each. */
  dependsOn?: Array<PipelineReference | Dependency>;
  /** The defaults of `${param.name}`, which are text. */
  params?: Record<string, unknown>;
  /** `false` deploys the pipeline paused. Default: `true`. */
  enabled?: boolean;
  /** "HH:MM" or "HH:MM Zone" — must complete by this time daily. */
  sla?: string;
  webhook?: boolean;
  hooks?: Partial<Record<(typeof HOOK_NAMES)[number], HookInput>>;
};

export class Pipeline {
  readonly pipelineId: string;
  readonly description: string;
  readonly schedule: string;
  readonly scheduleTimezone: string;
  readonly catchUp: boolean;
  readonly overlap: Overlap;
  readonly tags: string[];
  readonly dependsOn: string[];
  readonly dependencyRules: DependencyRule[];
  readonly params: Record<string, string>;
  readonly enabled: boolean;
  readonly sla: string;
  readonly webhook: boolean;
  readonly hooks?: Record<string, Hook>;
  readonly nodes: IRNode[] = [];
  readonly edges: Edge[] = [];
  /** What `deploy()` uploads before the pipeline: the bundles of its tasks. */
  readonly bundles: TaskBundle[] = [];
  /** ADR-032 rollout step 3: pipeline-level parameter declarations from
   * task()'s `parameters` option, keyed by name. Distinct from any
   * node's own interface -- this is what toJSON() serializes as the
   * pipeline's top-level `parameters`. */
  readonly parameters: Record<string, ParameterDeclaration> = {};
  private counters = new Map<string, number>();
  /** Mapped groups (ADR-050 phase 2, IR 2.3). Nodes and edges are kept flat
   * in `nodes`/`edges` so every existing path -- wiring, ownership checks,
   * conditional-routing -- applies to inner nodes unchanged; membership is
   * recorded here and the subgraph is nested back under its group node only
   * at toJSON(). `groupStack` is the groups open during a `group(...)` call
   * (innermost last), `nodeGroup` maps a node to its immediate enclosing
   * group, and `groupCollect` holds each group node's collect mode. */
  private groupStack: string[] = [];
  private nodeGroup = new Map<string, string>();
  private groupCollect = new Map<string, CollectMode>();

  constructor(
    readonly name: string,
    options: PipelineOptions = {},
  ) {
    this.pipelineId = options.pipelineId || slugify(name);
    this.description = options.description || "";
    this.schedule = options.schedule || "";
    this.scheduleTimezone = options.scheduleTimezone || "";
    this.catchUp = options.catchUp || false;
    this.overlap = options.overlap ?? "allow";
    if (!OVERLAPS.includes(this.overlap)) {
      throw new PipelineError(`overlap must be one of ${OVERLAPS.join(", ")}, got ${JSON.stringify(this.overlap)}`);
    }
    this.tags = options.tags ? [...options.tags] : [];
    const dependencies = compileDependencies(name, options.dependsOn ?? []);
    this.dependsOn = dependencies.ids;
    this.dependencyRules = dependencies.rules;
    this.params = textParams(options.params);
    this.enabled = options.enabled ?? true;
    this.sla = options.sla || "";
    this.webhook = options.webhook || false;
    if (options.hooks) {
      const hooks: Record<string, Hook> = {};
      for (const [hookName, value] of Object.entries(options.hooks)) {
        if (!(HOOK_NAMES as readonly string[]).includes(hookName)) {
          throw new PipelineError(`Unknown hook ${hookName}; supported: ${HOOK_NAMES.join(", ")}`);
        }
        if (value !== undefined) hooks[hookName] = coerceHook(hookName, value);
      }
      if (Object.keys(hooks).length) this.hooks = hooks;
    }
    if (this.catchUp && !this.schedule) {
      throw new PipelineError(
        "catchUp needs a schedule: catch-up replays missed schedule intervals, and without a schedule there is no interval grid to replay",
      );
    }
  }

  private allocateId(name: string, nodeKey?: string): string {
    if (nodeKey) {
      if (!/^[a-z][a-z0-9_-]{0,63}$/.test(nodeKey) || this.nodes.some((n) => n.id === nodeKey)) {
        throw new PipelineError(`Invalid or duplicate node_key ${nodeKey}`);
      }
      return nodeKey;
    }
    const base = cleanName(name);
    let n = this.counters.get(base) || 0;
    let id: string;
    do {
      n++;
      id = `${base}_${n}`;
    } while (this.nodes.some((node) => node.id === id));
    this.counters.set(base, n);
    return id;
  }

  private assertOwn(ref: NodeRef): void {
    if (ref.pipeline !== this || !this.nodes.some((n) => n.id === ref.nodeId)) {
      throw new PipelineError("Node belongs to another pipeline");
    }
  }

  /** Register a pipeline-level parameter (ADR-032 rollout step 3), or
   * confirm an identical re-declaration from a second task() reusing the
   * same name. A same-name/different-declaration collision across two
   * tasks is almost certainly two unrelated concepts sharing a name by
   * accident -- raise rather than silently keep whichever came first. */
  private mergeParameter(name: string, declared: ParameterDeclaration): void {
    const declaration = declared.default === undefined ? declared : { ...declared, default: typedValue(declared.default) };
    const existing = this.parameters[name];
    if (existing !== undefined && JSON.stringify(existing) !== JSON.stringify(declaration)) {
      throw new PipelineError(
        `Parameter ${name} was declared with two different declarations ` +
          `(${JSON.stringify(existing)} vs ${JSON.stringify(declaration)}) from different task() calls. ` +
          "Give the parameters different names.",
      );
    }
    this.parameters[name] = declaration;
  }

  /** Low-level node registration; the factories below are the API. */
  register<T extends NodeRef = NodeRef>(
    type: string,
    name: string,
    config: Config,
    inputs: NodeRef[],
    options: { nodeKey?: string; kind?: string; capabilities?: Capability[]; taskInterface?: TaskInterface; map?: NodeMap } = {},
  ): T {
    for (const input of inputs) this.assertOwn(input);
    let mapRefs: NodeRef[] = [];
    if (options.map !== undefined) {
      if (config.expansion !== undefined) throw new PipelineError("A node may have map or expansion, not both");
      // Inside a group, only a nested group may map: core refuses a non-group
      // inner node that carries a map block (ADR-050 phase 2). Refuse it here,
      // naming the node, rather than let the server do it.
      if (this.groupStack.length && type !== "group") {
        throw new PipelineError(
          `Node ${JSON.stringify(name)} is inside a group and has a map option, but only a nested group maps in this version. ` +
            "Map the whole group instead, or move this node out of the group.",
        );
      }
      const { block, refs } = mapBlock(options.map);
      for (const ref of refs) this.assertOwn(ref);
      if (MAPPABLE_SINKS.has(type)) {
        if (refs.length !== 1) throw new PipelineError(`A sink maps over one upstream node, got ${refs.length}`);
        // The server writes only the rows of the node the map is over.
        if (inputs.some((input) => input.nodeId !== refs[0].nodeId)) {
          throw new PipelineError("A mapped sink writes the rows of map.over: give the same node as its input");
        }
      } else if (block.group_by !== undefined) {
        throw new PipelineError("map.groupBy is for sinks; other nodes map over rows");
      }
      config = { ...config, map: block };
      mapRefs = refs;
    }
    if (this.groupStack.length && config.after_read !== undefined) {
      throw new PipelineError(
        `Node ${JSON.stringify(name)} is inside a group and has afterRead: each item of the group would move the file. Read it outside the group.`,
      );
    }
    const id = this.allocateId(name, options.nodeKey);
    if (this.groupStack.length) this.nodeGroup.set(id, this.groupStack[this.groupStack.length - 1]);
    this.nodes.push({
      id,
      type,
      name,
      config: structuredClone(config),
      capabilities: [...(options.capabilities || NODE_TYPE_CAPABILITIES[type] || (["compute"] as Capability[]))],
      ...(options.taskInterface ? { interface: structuredClone(options.taskInterface) } : {}),
    });
    const Ref = REF_KINDS[options.kind || "node"] || NodeRef;
    const ref = new Ref(id, this, options.kind || "node") as T;
    for (const input of inputs) this.edge(input, ref);
    for (const from of mapRefs) this.edge(from, ref);
    return ref;
  }

  edge(from: NodeRef, to: NodeRef, condition?: boolean, toPort = ""): void {
    this.assertOwn(from);
    this.assertOwn(to);
    // An edge must stay within one scope: both endpoints in the same group,
    // or both at the top level. A group node is the only boundary between a
    // subgraph and the rest -- its inner nodes reach the outside only through
    // it (ADR-050 phase 2). This catches wiring a node inside a group to one
    // outside it, which would otherwise produce an edge that belongs to
    // neither graph.
    if (this.nodeGroup.get(from.nodeId) !== this.nodeGroup.get(to.nodeId)) {
      throw new PipelineError(
        `Edge ${from.nodeId} -> ${to.nodeId} crosses a group boundary. A node inside a group connects to the ` +
          "outside only through the group itself; wire the group's input (its map over) and consume the group's output downstream.",
      );
    }
    const existing = this.edges.find(
      (e) => e.from === from.nodeId && e.to === to.nodeId && (e.from_port ?? "") === from.port && (e.to_port ?? "") === toPort,
    );
    if (existing) {
      if (existing.condition !== condition) throw new PipelineError("Edge cannot belong to multiple branches");
      return;
    }
    this.checkPorts(from, to, toPort);
    this.edges.push({
      from: from.nodeId,
      to: to.nodeId,
      ...(condition === undefined ? {} : { condition }),
      ...(from.port ? { from_port: from.port } : {}),
      ...(toPort ? { to_port: toPort } : {}),
    });
  }

  /** Refuse an edge that leaves open which output or input it is of. */
  private checkPorts(from: NodeRef, to: NodeRef, toPort: string): void {
    const ports = (id: string, side: "inputs" | "outputs") => {
      const node = this.nodes.find((n) => n.id === id)!;
      return node.type === "task" ? Object.keys(node.interface?.[side] ?? {}) : undefined;
    };
    const outputs = ports(from.nodeId, "outputs");
    if (outputs && !outputs.includes(from.port || RESULT)) {
      throw new PipelineError(`Node ${from.nodeId} has the outputs ${outputs.join(", ")}. Say which one goes to ${to.nodeId}`);
    }
    const inputs = ports(to.nodeId, "inputs");
    if (!inputs) return;
    const port = toPort || INPUT;
    if (!inputs.includes(port)) {
      throw new PipelineError(
        `Node ${to.nodeId} has ${inputs.length ? `the inputs ${inputs.join(", ")}` : "no input"}. Give them to task(), such as { ${inputs[0] ?? "orders"}: ${from.nodeId} }`,
      );
    }
    const mapped = this.nodes.find((n) => n.id === to.nodeId)!.config.map !== undefined;
    if (!mapped && this.edges.some((e) => e.to === to.nodeId && (e.to_port || INPUT) === port)) {
      throw new PipelineError(
        `Two nodes go into the input ${port} of ${to.nodeId}, which takes one. Use union() to make one of them, or a task with an input for each`,
      );
    }
  }

  branch(from: ConditionRef, to: NodeRef, condition: boolean): void {
    const inputs = this.edges.filter((e) => e.to === from.nodeId).length;
    // The first node of a group reads the item, and no edge says so.
    if (inputs !== 1 && !(inputs === 0 && this.nodeGroup.has(from.nodeId))) {
      throw new PipelineError("Condition must have exactly one input");
    }
    // The chain footgun (brokoli-sdk#81, same shape here): then() returns
    // its target, so when(a.then(b)) hands us b -- the branch edge would
    // land on the chain's tail and leave a with no input, silently. A
    // branch target that already has inputs is never what the author
    // meant, so refuse anything fed by nodes other than this gate.
    const fedFrom = [...new Set(this.edges.filter((e) => e.to === to.nodeId && e.from !== from.nodeId).map((e) => e.from))].sort();
    if (fedFrom.length) {
      throw new PipelineError(
        `Condition branch target ${to.nodeId} already has input(s) from ${fedFrom.join(", ")}. ` +
          "If you passed a then() chain to when()/otherwise(), note that then() returns its target, " +
          "so the branch would route to the chain's tail and leave its head unconnected. " +
          "Route to the branch's entry node and chain from it instead: " +
          "gate.when(shaped); shaped.then(sink).",
      );
    }
    this.edge(from, to, condition);
  }

  // ── Mapped groups (ADR-050 phase 2, IR 2.3) ───────────────────────

  /** Build a named subgraph that runs once per item of an upstream
   * collection. The `build` callback receives this pipeline; every node it
   * creates belongs to the group, which runs that subgraph once per item of
   * the collection its `map` ranges over, the per-item outputs combined by
   * `collect`. Returns the group node, consumed downstream like any node:
   *
   * ```ts
   * const tables = p.sourceDb("List tables", { query: "...", connId: "warehouse" });
   * const perTable = p.group("Per table", { map: { over: tables, key: "table_name" }, collect: "union" }, (g) => {
   *   const read = g.code("Read one table", undefined, { script: "..." });
   *   g.transform("Shape", read, { rules: [] });
   * });
   * p.sinkDb("Write all", { table: "all_tables", connId: "warehouse" }, perTable);
   * ```
   *
   * The subgraph must have exactly one entry node (its per-item input) and
   * one terminal (its output); a malformed group -- no inner nodes, two
   * entries or terminals, an inner non-group that maps, or an edge across
   * the boundary -- is refused with a message naming the fault. Groups nest,
   * and `conditionNode()` inside a group routes each item on its own. Deploy
   * requires the `mapped-groups` execution feature. */
  group(
    name: string,
    options: { map: NodeMap; collect?: CollectMode; nodeKey?: string },
    build: (group: this) => void,
  ): NodeRef {
    if (!options || options.map === undefined) {
      throw new PipelineError("group requires a map option: a group that does not map is not supported in this version");
    }
    const collect = options.collect ?? "union";
    if (!COLLECT_MODES.includes(collect)) {
      throw new PipelineError(`group collect must be one of ${COLLECT_MODES.join(", ")}, got ${JSON.stringify(collect)}`);
    }
    // Validate the map and its over refs before opening, so a bad spec leaves
    // nothing behind.
    const { block, refs: overRefs } = mapBlock(options.map);
    for (const ref of overRefs) this.assertOwn(ref);

    const snapshot = this.snapshotGraph();
    // Register the group node (tagged with its parent group, if any, because
    // the new group's id is pushed only after this returns). The map block is
    // put straight in config; the over edges are wired after the subgraph is
    // known good.
    const groupRef = this.register("group", name, { map: block }, [], { nodeKey: options.nodeKey });
    this.groupCollect.set(groupRef.nodeId, collect);
    this.groupStack.push(groupRef.nodeId);
    try {
      build(this);
    } catch (err) {
      this.restoreGraph(snapshot);
      throw err;
    } finally {
      if (this.groupStack[this.groupStack.length - 1] === groupRef.nodeId) this.groupStack.pop();
    }
    this.finalizeGroup(groupRef, overRefs);
    return groupRef;
  }

  private finalizeGroup(groupRef: NodeRef, overRefs: NodeRef[]): void {
    const gid = groupRef.nodeId;
    const name = this.nodes.find((n) => n.id === gid)?.name ?? gid;
    const members = this.nodes.filter((n) => this.nodeGroup.get(n.id) === gid).map((n) => n.id);
    if (!members.length) {
      throw new PipelineError(`Group ${JSON.stringify(name)} has no inner nodes; a group needs at least one. Build its body in the callback.`);
    }
    const incoming = new Map<string, number>(members.map((id) => [id, 0]));
    const outgoing = new Map<string, number>(members.map((id) => [id, 0]));
    for (const e of this.edges) {
      if (this.nodeGroup.get(e.from) === gid && this.nodeGroup.get(e.to) === gid) {
        outgoing.set(e.from, (outgoing.get(e.from) || 0) + 1);
        incoming.set(e.to, (incoming.get(e.to) || 0) + 1);
      }
    }
    const entries = members.filter((id) => incoming.get(id) === 0);
    const terminals = members.filter((id) => outgoing.get(id) === 0);
    const nameOf = (id: string) => JSON.stringify(this.nodes.find((n) => n.id === id)?.name ?? id);
    if (entries.length !== 1) {
      throw new PipelineError(
        `Group ${JSON.stringify(name)} must have exactly one entry node -- one inner node with no input from inside the group, ` +
          `which receives each item -- got ${entries.length} (${entries.map(nameOf).join(", ") || "none"}). ` +
          "Wire the group's inner nodes into a single chain so one is the entry.",
      );
    }
    if (terminals.length !== 1) {
      throw new PipelineError(
        `Group ${JSON.stringify(name)} must have exactly one terminal node -- the inner node whose output becomes the group's output -- ` +
          `got ${terminals.length} (${terminals.map(nameOf).join(", ") || "none"}). Converge the group's inner nodes to a single output.`,
      );
    }
    for (const ref of overRefs) this.edge(ref, groupRef);
  }

  /** A shallow snapshot of the graph state a `group(...)` body may touch, so
   * an exception inside it leaves the pipeline unchanged. register() and
   * edge() only ever append, so truncating by length restores them. */
  private snapshotGraph() {
    return {
      nodesLen: this.nodes.length,
      edgesLen: this.edges.length,
      counters: new Map(this.counters),
      nodeGroup: new Map(this.nodeGroup),
      groupCollect: new Map(this.groupCollect),
      groupStackLen: this.groupStack.length,
      parameters: { ...this.parameters },
    };
  }

  private restoreGraph(s: ReturnType<Pipeline["snapshotGraph"]>): void {
    this.nodes.length = s.nodesLen;
    this.edges.length = s.edgesLen;
    this.counters.clear();
    for (const [k, v] of s.counters) this.counters.set(k, v);
    this.nodeGroup.clear();
    for (const [k, v] of s.nodeGroup) this.nodeGroup.set(k, v);
    this.groupCollect.clear();
    for (const [k, v] of s.groupCollect) this.groupCollect.set(k, v);
    this.groupStack.length = s.groupStackLen;
    for (const k of Object.keys(this.parameters)) delete this.parameters[k];
    Object.assign(this.parameters, s.parameters);
  }

  // ── Node factories ────────────────────────────────────────────────

  /** `pick: "newest"` makes the file name in `path` a pattern and reads the
   * most recently modified match; the run fails when nothing matches.
   * `afterRead: { moveTo: "archive/" }` moves the file that was read to that
   * directory once every node of the run has succeeded, so the next run does
   * not read it again. Deploy refuses a server older than 0.29.0, which would
   * ignore both. */
  sourceFile(name: string, options: RetryOptions & PoolOption & {
    path?: string; format?: string; schema?: DatasetSchema; connId?: string | Connection; nodeKey?: string;
    pick?: "newest"; afterRead?: { moveTo: string };
  } = {}): DatasetRef {
    return this.register("source_file", name, buildConfig({
      path: options.path || "",
      format: options.format || "csv",
      schema: options.schema,
      conn_id: options.connId,
      pick: options.pick,
      after_read: options.afterRead && { move_to: options.afterRead.moveTo },
      ...retryConfig(options),
      pool: options.pool,
    }), [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  sourceDb(
    name: string,
    options: RetryOptions & PoolOption & { query?: string; connId?: string | Connection; uri?: string; schema?: DatasetSchema; nodeKey?: string; map?: NodeMap } = {},
  ): DatasetRef {
    const config = buildConfig({
      query: options.query || "",
      conn_id: options.connId,
      uri: options.uri,
      ...retryConfig(options),
      schema: options.schema,
      pool: options.pool,
    });
    // Parity anchor: the reference SDK annotates source schema hints,
    // and they survive normalization into the digest.
    if (config.query) config._schema_hint = "query_result";
    return this.register("source_db", name, config, [], { nodeKey: options.nodeKey, kind: "dataset", map: options.map });
  }

  sourceApi(
    name: string,
    options: {
      url?: string; method?: string; headers?: Config; body?: unknown; connId?: string | Connection;
      params?: Config; response?: "dataset" | "scalar" | "artifact"; records?: string; valuePath?: string;
      pagination?: Config | PaginationStrategy; profile?: Config; executionProfile?: Config; retries?: number; retryBackoff?: string; retryDelay?: number;
      timeout?: number; schema?: DatasetSchema; nodeKey?: string;
      /** The fetcher: "rest" (default) or another the server registers. */
      sourceType?: string;
      pool?: string;
      /** Make the request once per item (ADR-050); `${item.column}` in
       * the url, params, headers or body is that item's value. */
      map?: NodeMap;
    } = {},
  ): NodeRef {
    const response = options.response || "dataset";
    if (options.schema && response !== "dataset") {
      throw new PipelineError("sourceApi schema is only valid when response='dataset'");
    }
    const pagination = options.pagination instanceof PaginationStrategy ? options.pagination.toConfig() : options.pagination;
    const execution = options.pagination instanceof PaginationStrategy ? options.pagination.executionConfig() : undefined;
    if (options.profile && options.executionProfile) throw new PipelineError("sourceApi accepts only one of profile or executionProfile");
    const profile = options.executionProfile || options.profile ? { ...(options.executionProfile || options.profile) } : undefined;
    const profileExecution = profile ? { ...profile } : undefined;
    for (const key of ["timeout", "max_retries", "retry_backoff", "retry_delay"]) {
      if (profileExecution && key in profileExecution) delete profileExecution[key];
    }
    const config = buildConfig({
      url: options.url || "",
      method: options.method || "GET",
      response,
      headers: options.headers,
      body: options.body,
      conn_id: options.connId,
      params: options.params,
      records: options.records,
      value_path: options.valuePath,
      pagination,
      execution: profileExecution ? { ...profileExecution, ...execution } : execution,
      max_retries: options.retries,
      retry_backoff: options.retries === undefined ? undefined : options.retryBackoff || "exponential",
      retry_delay: options.retryDelay,
      timeout: options.timeout,
      schema: options.schema,
      source_type: options.sourceType,
      pool: options.pool,
    });
    if (profile) {
      for (const [sourceKey, configKey] of [["timeout", "timeout"], ["max_retries", "max_retries"], ["retry_backoff", "retry_backoff"], ["retry_delay", "retry_delay"]] as const) {
        if (profile[sourceKey] !== undefined && config[configKey] === undefined) config[configKey] = profile[sourceKey];
      }
    }
    config._schema_hint = "api_response";
    return this.register("source_api", name, config, [], { nodeKey: options.nodeKey, kind: response, map: options.map });
  }

  transform(name: string, input?: NodeRef, options: { rules?: unknown[]; nodeKey?: string } = {}): DatasetRef {
    return this.register("transform", name, options.rules?.length ? { rules: structuredClone(options.rules) } : {}, input ? [input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  project(name: string, input: NodeRef | undefined, columns: Record<string, Expression>, options: { nodeKey?: string } = {}): DatasetRef {
    const projections = Object.entries(columns).map(([column, expr]) => {
      if (!column || !expr || typeof expr !== "object" || !("op" in expr)) throw new PipelineError("project columns require named expressions");
      return { name: column, expr: structuredClone(expr) };
    });
    if (!projections.length) throw new PipelineError("project requires a non-empty columns object");
    const inputSchema = input ? this.nodes.find((node) => node.id === input.nodeId)?.config.schema as DatasetSchema | undefined : undefined;
    return this.register("project", name, {
      expression_version: 1,
      projections,
      schema: projectDatasetSchema(inputSchema, projections),
    }, input ? [input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  aggregate(name: string, input: NodeRef | undefined, options: {
    groupBy: string[];
    aggregations: { column: string; function: string; alias?: string }[];
    nodeKey?: string;
  }): DatasetRef {
    if (!options.groupBy.length) throw new PipelineError("aggregate requires a non-empty groupBy array");
    if (!options.aggregations.length) throw new PipelineError("aggregate requires a non-empty aggregations array");
    return this.register("aggregate", name, { expression_version: 1, group_by: [...options.groupBy], agg_fields: structuredClone(options.aggregations) }, input ? [input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  filterRows(name: string, input: NodeRef | undefined, predicate: Expression, options: { nodeKey?: string } = {}): DatasetRef {
    if (!predicate || typeof predicate !== "object" || !("op" in predicate)) throw new PipelineError("filter requires a predicate expression");
    return this.register("filter", name, { expression_version: 1, predicate: structuredClone(predicate) }, input ? [input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  join(name: string, left?: NodeRef, right?: NodeRef, options: {
    on?: string;
    leftKey?: string;
    rightKey?: string;
    how?: string;
    nodeKey?: string;
    collisionPolicy?: "error" | "prefix" | "alias";
    rightAlias?: string;
  } = {}): DatasetRef {
    const leftKey = options.leftKey || options.on || "";
    const rightKey = options.rightKey || leftKey;
    const collisionPolicy = options.collisionPolicy || "prefix";
    if (collisionPolicy !== "error" && collisionPolicy !== "prefix" && collisionPolicy !== "alias") {
      throw new PipelineError(`join collisionPolicy must be 'error', 'prefix', or 'alias' (got ${String(collisionPolicy)})`);
    }
    if (collisionPolicy === "alias" && !options.rightAlias?.trim()) {
      throw new PipelineError("join collisionPolicy='alias' requires rightAlias");
    }
    if (collisionPolicy !== "alias" && options.rightAlias) {
      throw new PipelineError("join rightAlias is only valid with collisionPolicy='alias'");
    }
    const leftSchema = left ? this.nodes.find((node) => node.id === left.nodeId)?.config.schema as DatasetSchema | undefined : undefined;
    const rightSchema = right ? this.nodes.find((node) => node.id === right.nodeId)?.config.schema as DatasetSchema | undefined : undefined;
    const derivedSchema = joinDatasetSchema(leftSchema, rightSchema, leftKey, rightKey, collisionPolicy, options.rightAlias || "");
    return this.register("join", name, buildConfig({
      join_type: options.how || "inner",
      left_key: leftKey,
      right_key: rightKey,
      collision_policy: collisionPolicy,
      right_alias: options.rightAlias,
      schema: derivedSchema,
    }), [left, right].filter((r): r is NodeRef => !!r), { nodeKey: options.nodeKey, kind: "dataset" });
  }

  qualityCheck(name: string, input?: NodeRef, options: { rules?: unknown[]; nodeKey?: string } = {}): NodeRef {
    return this.register("quality_check", name, options.rules?.length ? { rules: structuredClone(options.rules) } : {}, input ? [input] : [], { nodeKey: options.nodeKey });
  }

  /** With `map: { over: input, groupBy }` it writes one file per item, and
   * `path` has to use the item's values: "reports/${item.region}.csv".
   *
   * With `format: "sql"` the file has INSERT statements: `table` is the table
   * they insert into (the file's name when unset), `dialect` decides the
   * quoting ("postgres", "mysql", ...), `createTable` writes a CREATE TABLE
   * first, and `batchSize` is how many rows go in one statement (100).
   *
   * A file on S3 or Azure goes up in parts, and those stores accept 10,000 and
   * 50,000 of them. `partSizeMb` is the size of one, from 5 to 1024 MiB (16).
   * A file of more than 156 GiB on S3, or 781 GiB on Azure, needs a larger one. */
  sinkFile(name: string, input?: NodeRef, options: RetryOptions & PoolOption & { path?: string; format?: string; compress?: string; connId?: string | Connection; table?: string; dialect?: string; createTable?: boolean; batchSize?: number; partSizeMb?: number; nodeKey?: string; map?: NodeMap } = {}): NodeRef {
    return this.register("sink_file", name, buildConfig({
      path: options.path || "",
      format: options.format || "csv",
      conn_id: options.connId,
      compress: options.compress,
      table: options.table,
      dialect: options.dialect,
      create_table: options.createTable,
      batch_size: options.batchSize,
      part_size_mb: options.partSizeMb,
      ...retryConfig(options),
      pool: options.pool,
    }), input ? [input] : [], { nodeKey: options.nodeKey, map: options.map });
  }

  /** `createTable` creates the table from the input's columns when it
   * does not exist; `tableEngine` sets the engine of a table created on
   * ClickHouse ("MergeTree" when unset). With `map` each item commits on its
   * own, so it needs mode "upsert" and neither `createTable` nor `truncate`.
   *
   * `dedupPolicy` says which row an "upsert" writes when several rows of the
   * input have the same `keyColumns`: the "latest" (default), the "first", or
   * "fail" to stop the run before anything is written. SQLite only knows
   * "latest". It needs server 0.34.2. */
  sinkDb(name: string, input?: NodeRef, options: RetryOptions & PoolOption & { table?: string; mode?: string; connId?: string | Connection; uri?: string; keyColumns?: string[]; truncate?: boolean; createTable?: boolean; tableEngine?: string; dedupPolicy?: DedupPolicy; nodeKey?: string; map?: NodeMap } = {}): NodeRef {
    return this.register("sink_db", name, buildConfig({
      table: options.table || "",
      mode: options.mode || "append",
      conn_id: options.connId,
      uri: options.uri,
      key_columns: options.keyColumns,
      truncate: options.truncate,
      ...retryConfig(options),
      create_table: options.createTable,
      table_engine: options.tableEngine,
      dedup_policy: options.dedupPolicy,
      pool: options.pool,
    }), input ? [input] : [], { nodeKey: options.nodeKey, map: options.map });
  }

  /** With `map` each item's rows go in requests of their own, and
   * `${item.column}` may be in the url's path or query, a header's value and
   * the `body`. */
  sinkApi(name: string, input?: NodeRef, options: RetryOptions & PoolOption & { url?: string; method?: string; body?: unknown; headers?: Config; connId?: string | Connection; nodeKey?: string; map?: NodeMap } = {}): NodeRef {
    return this.register("sink_api", name, buildConfig({
      url: options.url || "",
      method: options.method || "POST",
      body_template: options.body,
      headers: options.headers,
      conn_id: options.connId,
      ...retryConfig(options),
      pool: options.pool,
    }), input ? [input] : [], { nodeKey: options.nodeKey, map: options.map });
  }

  /**
   * Copy rows from one database to another. `mode` "upsert" needs
   * `keyColumns`. `partition` splits the copy into ranges of one column
   * that run in parallel and retry independently; a partitioned copy must
   * be an upsert whose `keyColumns` include the partition column, into a
   * table that already exists.
   *
   * `cursorColumn` makes the copy incremental: after a first full copy, each
   * run reads the rows at or past the largest value it has seen in that
   * column. It needs `mode` "upsert". `cursorNullPolicy` says what to do when
   * rows have no value there, which a later run never reads.
   *
   * `cdc` follows a PostgreSQL table through its change log, deletes included,
   * after a first full copy. It needs `sourceTable` and `keyColumns`; without
   * a `query` the first run copies the whole table.
   *
   * `driftPolicy` says what to do with a column the source gained, with
   * `createTable`. `deletePolicy` "soft_delete" marks the rows that left the
   * source in `__brokoli_deleted_at`. `routeRejects` writes the rows that the
   * target refuses to `<table>_rejects` and goes on.
   *
   * The options from `cursorColumn` on need server 0.29.0 or newer.
   *
   * `dedupPolicy` is for `mode` "upsert" and works as in `sinkDb`.
   */
  migrate(name: string, options: RetryOptions & PoolOption & {
    sourceUri?: string; targetUri?: string; query?: string; table?: string; mode?: string;
    keyColumns?: string[]; sourceConnId?: string | Connection; targetConnId?: string | Connection;
    dialect?: string; chunkSize?: number; createTable?: boolean; partition?: MigratePartition;
    cursorColumn?: string; cursorNullPolicy?: "stop" | "warn"; driftPolicy?: "add" | "fail" | "ignore";
    deletePolicy?: "soft_delete"; routeRejects?: boolean;
    cdc?: boolean; sourceTable?: string; cdcMaxBatch?: number;
    dedupPolicy?: DedupPolicy;
    nodeKey?: string;
  } = {}): DatasetRef {
    const partition = options.partition && buildConfig({
      column: options.partition.column,
      strategy: options.partition.strategy,
      boundaries: options.partition.boundaries.map((b) => (b instanceof Date ? b.toISOString() : b)),
      max_parallel: options.partition.maxParallel,
    });
    return this.register("migrate", name, buildConfig({
      source_uri: options.sourceUri || "",
      dest_uri: options.targetUri || "",
      source_query: options.query || (options.cdc && options.sourceTable ? `SELECT * FROM ${options.sourceTable}` : ""),
      dest_table: options.table || "",
      mode: options.mode || "append",
      source_conn_id: options.sourceConnId,
      dest_conn_id: options.targetConnId,
      key_columns: options.keyColumns,
      dialect: options.dialect,
      chunk_size: options.chunkSize,
      create_table: options.createTable,
      incremental: options.cursorColumn ? true : undefined,
      cursor_column: options.cursorColumn,
      cursor_null_policy: options.cursorNullPolicy,
      drift_policy: options.driftPolicy,
      delete_policy: options.deletePolicy,
      route_rejects: options.routeRejects,
      cdc: options.cdc,
      source_table: options.sourceTable,
      cdc_max_batch: options.cdcMaxBatch,
      dedup_policy: options.dedupPolicy,
      ...retryConfig(options),
      partition,
      pool: options.pool,
    }), [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  /**
   * Run dbt. `vars` goes to `--vars`: an object is sent as compact JSON
   * with sorted keys (the server reads a string), a string as written.
   * `connId` generates the dbt profile from a Brokoli connection
   * (`profilesDir` still wins), `targetSchema` sets that profile's schema,
   * and `outputModel` names the model whose table this node hands on.
   */
  dbt(name: string, options: RetryOptions & PoolOption & {
    command?: string; projectDir?: string; target?: string; select?: string; profilesDir?: string;
    vars?: Config | string; connId?: string | Connection; targetSchema?: string; outputModel?: string;
    input?: NodeRef; nodeKey?: string;
  } = {}): DatasetRef {
    return this.register("dbt", name, buildConfig({
      command: options.command || "run",
      project_dir: options.projectDir,
      target: options.target,
      select: options.select,
      profiles_dir: options.profilesDir,
      vars: options.vars === undefined || typeof options.vars === "string" ? options.vars : stableJSON(wireValue(options.vars)),
      conn_id: options.connId,
      target_schema: options.targetSchema,
      output_model: options.outputModel,
      ...retryConfig(options),
      pool: options.pool,
    }), options.input ? [options.input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  notify(name: string, input?: NodeRef, options: RetryOptions & { notifyType?: string; webhookUrl?: string; message?: string; channel?: string; nodeKey?: string } = {}): NodeRef {
    return this.register("notify", name, buildConfig({
      notify_type: options.notifyType || "webhook",
      webhook_url: options.webhookUrl || "",
      message: options.message,
      channel: options.channel,
      ...retryConfig(options),
    }), input ? [input] : [], { nodeKey: options.nodeKey });
  }

  /** Enforce an actually-fine data contract: cleared records flow on,
   * quarantined ones are dropped, and a breach of a reject or halt rule
   * fails the node after its evidence is recorded. */
  contractGate(name: string, input: NodeRef | undefined, options: RetryOptions & { contract?: ContractInput; nodeKey?: string } = {}): DatasetRef {
    return this.register("contract_gate", name, buildConfig({
      contract: contractIR(options.contract),
      ...retryConfig(options),
    }), input ? [input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  conditionNode(name: string, input: NodeRef | undefined, expression: string, nodeKey?: string): ConditionRef {
    return this.register("condition", name, { expression }, input ? [input] : [], { nodeKey, kind: "condition" });
  }

  /** Deferrable wait (server v0.10.79+): parks the run, holding no
   * worker slot, until the declarative condition fires. */
  /**
   * Park the run until `condition` holds, without holding a concurrency
   * slot. The server re-checks every `pollInterval` (default 30s) and
   * fails the node after `timeout` (default 6h); `input`, if any, passes
   * through. Durations are Go duration strings ("90s", "2h30m") or
   * seconds.
   */
  wait(
    name: string,
    options: {
      condition?: WaitCondition; path?: string; url?: string; expectStatus?: number; offset?: Duration;
      pipelineId?: string; pollInterval?: Duration; timeout?: Duration; input?: NodeRef; nodeKey?: string;
    } = {},
  ): DatasetRef {
    return this.register("wait", name, buildConfig({
      condition: options.condition || "",
      path: options.path,
      url: options.url,
      expect_status: options.expectStatus,
      offset: goDuration(options.offset),
      pipeline_id: options.pipelineId,
      poll_interval: goDuration(options.pollInterval),
      timeout: goDuration(options.timeout),
    }), options.input ? [options.input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  /**
   * Run another pipeline as a step, and continue when it has succeeded.
   *
   * `pipeline` is its `pipelineId`, or the Pipeline itself. It must be in the
   * same workspace. `params` are the text values that its `${param.name}`
   * references read.
   *
   * The called pipeline has a run of its own. This node fails when that run
   * fails, is cancelled, or has not finished after 24 hours. It returns one row
   * with `child_run_id`, `pipeline_id` and `status`, and not the data of the
   * run.
   *
   * `retries` runs the pipeline again when its run fails, each time as a new
   * run with 24 hours of its own. The retries of a call need server 0.37: an
   * older one looks at the failed run again.
   *
   * `after` names the nodes that must have succeeded first. Nothing of theirs is
   * passed on. It needs server 0.32, and so do several calls without any edge.
   */
  call(name: string, pipeline: string | Pipeline, options: Omit<RetryOptions, "timeout"> & { params?: Record<string, unknown>; after?: NodeRef | NodeRef[]; nodeKey?: string } = {}): DatasetRef {
    // As text: a server before 0.32 writes a large number as 2.0261014e+07.
    const params = textParams(options.params);
    return this.register("call", name, buildConfig({
      pipeline_id: typeof pipeline === "string" ? pipeline : pipeline.pipelineId,
      params: Object.keys(params).length ? params : undefined,
      ...retryConfig(options),
    }), [options.after ?? []].flat(), { nodeKey: options.nodeKey, kind: "dataset" });
  }

  /**
   * Run a node that a plugin on the server provides.
   *
   * `type` is the node type that the plugin declares, such as
   * `"source_example_hello"`. A source or a sink also needs `stream`, the one of
   * the plugin's streams to read or write. `config` holds the plugin's own
   * settings. The plugin must be installed on the server before the deploy.
   *
   * `kind` is as the plugin declares. Leave it out when `type` starts with
   * `source_` or `sink_`, or is a transform. An `action` does something, with
   * or without an `input`, so a pipeline can start with one.
   *
   * A node type that uses saved connections gets the ones that `config` names
   * in `conn_id` or in the list `connections`.
   */
  plugin(name: string, type: string, options: PluginOptions = {}): DatasetRef {
    if (!type) throw new PipelineError(`plugin(${JSON.stringify(name)}): type is the node type that the plugin declares`);
    if (NODE_TYPES.has(type)) throw new PipelineError(`plugin(${JSON.stringify(name)}): ${type} is a node type of Brokoli, not of a plugin`);
    const prefix = type.split("_")[0];
    const kind = options.kind ?? (prefix === "source" || prefix === "sink" ? prefix : "transform");
    if ((kind === "source" || kind === "sink") && !options.stream) throw new PipelineError(`plugin(${JSON.stringify(name)}): a ${kind} needs stream`);
    return this.register(type, name, buildConfig({ ...options.config, stream: options.stream }), options.input ? [options.input] : [], {
      nodeKey: options.nodeKey, kind: "dataset", capabilities: PLUGIN_CAPABILITIES[kind],
    });
  }

  /**
   * Create, update and retire pipelines to match the definitions in `input`,
   * which makes this pipeline a generator. `input` has one row for each
   * pipeline: a `key` that names it from one run to the next, and its
   * definition in `pipeline`, in the form `Pipeline.toJSON()` returns. A
   * pipeline whose key is no longer returned is paused and kept.
   *
   * With `apply: "review"`, the default, new pipelines start paused and later
   * changes wait as change requests; `"auto"` applies them. A run acts with
   * the permissions of whoever last saved the generator.
   *
   * The result has a row for each pipeline, saying what was done.
   */
  applyPipelines(name: string, input: NodeRef, options: ApplyPipelinesOptions = {}): DatasetRef {
    return this.register("apply_pipelines", name, buildConfig({
      apply: options.apply ?? "review",
      max_pipelines: options.maxPipelines,
      max_nodes: options.maxNodes,
      allow_empty: options.allowEmpty,
      run_on_input_change: options.runOnInputChange,
    }), [input], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  code(name: string, input?: NodeRef, options: RetryOptions & PoolOption & { language?: "python" | "typescript"; script?: string; helpers?: Helpers; pythonPath?: string; nodePath?: string; maxMemoryMb?: number; maxCpuSeconds?: number; outputSchema?: DatasetSchema; nodeKey?: string; map?: NodeMap } = {}): NodeRef {
    return this.register("code", name, buildConfig({
      language: options.language || "python",
      script: `${helpersPreamble(options.helpers)}${options.script || ""}`,
      python_path: options.pythonPath,
      node_path: options.nodePath,
      ...retryConfig(options),
      max_memory_mb: options.maxMemoryMb,
      max_cpu_seconds: options.maxCpuSeconds,
      output_schema: options.outputSchema,
      pool: options.pool,
    }), input ? [input] : [], { nodeKey: options.nodeKey, map: options.map });
  }

  /** Run a trusted Bash command and pass the input dataset through unchanged. */
  bash(name: string, input?: NodeRef, options: BashOptions = {}): NodeRef {
    return this.register("bash", name, buildConfig({
      command: options.command || "",
      working_dir: options.workingDir,
      env: options.env,
      ...retryConfig(options),
      max_memory_mb: options.maxMemoryMb,
      max_cpu_seconds: options.maxCpuSeconds,
      pool: options.pool,
    }), input ? [input] : [], { nodeKey: options.nodeKey });
  }

  /** Run a self-contained function over the rows of `input`.
   *
   * With an object of steps as the input, the function gets an object with the
   * rows of each. With `outputs` it returns an object with a value for each,
   * and so does this method, with a step to connect for each:
   *
   * ```ts
   * const { orders, refunds } = p.task("Split", payments, split, { outputs: ["orders", "refunds"] });
   * p.task("Report", { paid: orders, returned: refunds }, ({ paid, returned }) => [
   *   { paid: paid.length, returned: returned.length },
   * ]);
   * ```
   *
   * Such a task is a `task` node, which needs a server with `task-ports-v1`. */
  task(fn: TaskFunction, input?: NodeRef, options?: TaskOptions & { node?: "code" }): DatasetRef;
  task<R extends NodeRef | undefined, const O extends TaskOutputs>(
    name: string,
    input: R,
    fn: (input: InputOf<R>, params: TaskParams) => NamedResult<O> | Promise<NamedResult<O>>,
    options: TaskNodeOptions<O> & { outputs: O },
  ): OutputRefs<O>;
  task<I extends Record<string, NodeRef>, const O extends TaskOutputs>(
    name: string,
    inputs: I,
    fn: (inputs: { [N in keyof I]: InputOf<I[N]> }, params: TaskParams) => NamedResult<O> | Promise<NamedResult<O>>,
    options: TaskNodeOptions<O> & { outputs: O },
  ): OutputRefs<O>;
  task<G>(
    name: string,
    input: OutputRef<G>,
    fn: (input: G, params: TaskParams) => TaskRows | Promise<TaskRows>,
    options?: TaskNodeOptions<undefined>,
  ): DatasetRef;
  task(name: string, input: NodeRef | undefined, fn: TaskFunction, options?: TaskOptions & { node?: "code" }): DatasetRef;
  task(
    name: string,
    input: NodeRef | undefined,
    fn: (rows: Row[], params: TaskParams) => TaskRows | Promise<TaskRows>,
    options: TaskNodeOptions<undefined> & { node: "task" },
  ): DatasetRef;
  task<I extends Record<string, NodeRef>>(
    name: string,
    inputs: I,
    fn: (inputs: { [N in keyof I]: InputOf<I[N]> }, params: TaskParams) => TaskRows | Promise<TaskRows>,
    options?: TaskNodeOptions<undefined>,
  ): DatasetRef;
  task(
    nameOrFn: string | TaskFunction,
    inputOrFn?: NodeRef | Record<string, NodeRef>,
    fnOrOptions?: Function | TaskNodeOptions,
    maybeOptions: TaskNodeOptions = {},
  ): DatasetRef | Record<string, NodeRef> {
    const derived = typeof nameOrFn === "function";
    const fn = (derived ? nameOrFn : fnOrOptions) as TaskFunction;
    const options = derived ? ((fnOrOptions as TaskNodeOptions) ?? {}) : maybeOptions;
    const name = derived ? deriveNodeName(fn) : nameOrFn;
    const common = buildConfig({
      max_retries: options.retries,
      retry_backoff: options.retries === undefined ? undefined : options.retryBackoff || "exponential",
      timeout: options.timeout,
      max_memory_mb: options.maxMemoryMb,
      max_cpu_seconds: options.maxCpuSeconds,
    });
    const plain = inputOrFn === undefined || (inputOrFn instanceof NodeRef && !(inputOrFn instanceof OutputRef));
    if (!plain || options.outputs || options.node === "task") {
      return this.taskNode(name, inputOrFn, fn, common, options);
    }
    if (options.inputs) throw new PipelineError(`Task ${JSON.stringify(name)}: inputs is for a task with named inputs; use input`);
    for (const [paramName, declaration] of Object.entries(options.parameters ?? {})) this.mergeParameter(paramName, declaration);
    // Another task may declare a parameter that this one reads.
    const params = fn.length > 1 || Object.keys(options.parameters ?? {}).length > 0;
    return this.register("code", name, { language: "typescript", script: taskScript(fn, options.helpers, params), ...common }, inputOrFn ? [inputOrFn as NodeRef] : [], {
      nodeKey: options.nodeKey,
      kind: "dataset",
      taskInterface: buildTaskInterface(options.input, options.output),
      map: options.map,
    });
  }

  /** Register a task as a `task` node (see ./tasknode). */
  private taskNode(
    name: string,
    given: NodeRef | Record<string, NodeRef> | undefined,
    fn: Function,
    config: Config,
    options: TaskNodeOptions,
  ): DatasetRef | Record<string, NodeRef> {
    const quoted = JSON.stringify(name);
    const named = given !== undefined && !(given instanceof NodeRef);
    const mapped = options.map && given === options.map.over; // the item comes in through its own edge
    const inputs = named ? given : given && !mapped ? { [INPUT]: given } : {};
    for (const [port, ref] of Object.entries(inputs)) {
      if (!(ref instanceof NodeRef)) throw new PipelineError(`Task ${quoted}: the input ${port} must be a step of the pipeline`);
      this.assertOwn(ref);
    }
    if (options.map && Object.keys(inputs).length) throw new PipelineError(`Task ${quoted} is mapped, so it has one input: the item`);
    if (options.outputs && (options.map || this.groupStack.length)) {
      throw new PipelineError(
        `Task ${quoted} is ${options.map ? "mapped" : "inside a group"} and names its outputs. A step that runs once for each item has ` +
          "one result: name the outputs in a task after it",
      );
    }
    if (options.output && options.outputs) throw new PipelineError(`Task ${quoted}: output and outputs exclude each other`);
    // An item comes in without an input: no edge says so inside a group.
    const ports = Object.keys(inputs).length || !(options.map || this.groupStack.length) ? Object.keys(inputs) : [INPUT];
    const schemas = named ? options.inputs : options.input && { [INPUT]: options.input };
    if (named ? options.input : options.inputs) {
      throw new PipelineError(`Task ${quoted}: use ${named ? "inputs, with a schema for each name" : "input, for a task with one input"}`);
    }
    for (const port of Object.keys(schemas ?? {})) {
      if (!ports.includes(port)) throw new PipelineError(`Task ${quoted} has no input ${JSON.stringify(port)}`);
    }
    const declared = taskInterface(
      name,
      Object.fromEntries(
        ports.map((port) => [port, this.valueOf(inputs[port]) ?? { kind: "dataset", row: schemas?.[port] ?? { kind: "unknown" } }]),
      ),
      { named: options.outputs, row: options.output },
    );
    const bundle = taskBundle(name, fn, declared, named, options.helpers);
    for (const [paramName, declaration] of Object.entries(options.parameters ?? {})) this.mergeParameter(paramName, declaration);
    const ref = this.register("task", name, { task_bundle: { digest: bundle.digest, format: BUNDLE_FORMAT }, ...config }, [], {
      nodeKey: options.nodeKey,
      kind: "dataset",
      taskInterface: declared,
      map: options.map,
    });
    for (const [port, from] of Object.entries(inputs)) this.edge(from, ref, undefined, port === INPUT ? "" : port);
    if (!this.bundles.some(({ digest }) => digest === bundle.digest)) this.bundles.push(bundle);
    if (!options.outputs) return ref as DatasetRef;
    return Object.fromEntries(
      Object.entries(declared.outputs).map(([port, { value }]) => [port, new OutputRef(ref.nodeId, this, value.kind, port)]),
    );
  }

  /** What `ref` stands for, if that is one value or a file of a task. */
  private valueOf(ref: NodeRef | undefined): TaskPort["value"] | undefined {
    if (!(ref instanceof OutputRef)) return undefined;
    const value = this.nodes.find((n) => n.id === ref.nodeId)?.interface?.outputs[ref.port]?.value;
    return value?.kind === "dataset" ? undefined : structuredClone(value);
  }

  source(name: string, fn: SourceFunction, options: { retries?: number; timeout?: number; nodeKey?: string; helpers?: Helpers } = {}): DatasetRef {
    return this.register("code", name, buildConfig({ language: "typescript", script: sourceScript(fn, options.helpers), max_retries: options.retries, timeout: options.timeout }), [], {
      nodeKey: options.nodeKey,
      kind: "dataset",
      capabilities: ["source", "dataset-output"],
    });
  }

  sink(name: string, input: NodeRef | undefined, fn: SinkFunction, options: { retries?: number; timeout?: number; nodeKey?: string; helpers?: Helpers } = {}): NodeRef {
    return this.register("code", name, buildConfig({ language: "typescript", script: sinkScript(fn, options.helpers), max_retries: options.retries, timeout: options.timeout }), input ? [input] : [], {
      nodeKey: options.nodeKey,
      capabilities: ["sink"],
    });
  }

  filter(name: string, input: NodeRef | undefined, fn: RowPredicate, options: { nodeKey?: string; helpers?: Helpers } = {}): DatasetRef {
    return this.register("code", name, { language: "typescript", script: filterScript(fn, options.helpers) }, input ? [input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  map(fn: RowMapper, input?: NodeRef, options?: MapOptions): DatasetRef;
  map(name: string, input: NodeRef | undefined, fn: RowMapper, options?: MapOptions): DatasetRef;
  map(
    nameOrFn: string | RowMapper,
    inputOrFn?: NodeRef | RowMapper,
    fnOrOptions?: RowMapper | MapOptions,
    maybeOptions: MapOptions = {},
  ): DatasetRef {
    let name: string;
    let input: NodeRef | undefined;
    let fn: RowMapper;
    let options: MapOptions;
    if (typeof nameOrFn === "function") {
      fn = nameOrFn;
      input = inputOrFn as NodeRef | undefined;
      options = (fnOrOptions as MapOptions) ?? {};
      name = deriveNodeName(fn);
    } else {
      name = nameOrFn;
      input = inputOrFn as NodeRef | undefined;
      fn = fnOrOptions as RowMapper;
      options = maybeOptions;
    }
    return this.register("code", name, { language: "typescript", script: mapScript(fn, options.columns, options.helpers) }, input ? [input] : [], { nodeKey: options.nodeKey, kind: "dataset" });
  }

  validate(name: string, input: NodeRef | undefined, fn: ValidateFunction, options: { onFailure?: "block" | "warn"; nodeKey?: string; helpers?: Helpers } = {}): NodeRef {
    return this.register("code", name, { language: "typescript", script: validateScript(fn, options.onFailure || "block", options.helpers) }, input ? [input] : [], { nodeKey: options.nodeKey });
  }

  sensor(name: string, fn: SensorFunction, options: { pollInterval?: number; timeout?: number; nodeKey?: string; helpers?: Helpers } = {}): NodeRef {
    return this.register("code", name, buildConfig({ language: "typescript", script: sensorScript(fn, options.pollInterval ?? 60, options.helpers), timeout: options.timeout ?? 3600 }), [], { nodeKey: options.nodeKey });
  }

  union(name: string, ...refs: NodeRef[]): DatasetRef {
    return this.register("union", name, { mode: "union" }, refs, { kind: "dataset" });
  }

  parallel(...nodes: NodeRef[]): NodeRef[] {
    for (const node of nodes) this.assertOwn(node);
    return nodes;
  }

  // ── Compilation ───────────────────────────────────────────────────

  /** Compile to IR. Key emission follows the parity anchors in the
   * canonicalization spec: optional top-level fields appear only when
   * set, and catchup only ever as `true`. */
  toJSON(): PipelineIR {
    const usesTaskInterfaces = Object.keys(this.parameters).length > 0 || this.nodes.some((n) => n.interface !== undefined);
    const hasGroup = this.nodes.some((n) => n.type === "group");

    // Group members (ADR-050 phase 2) are kept flat; nest them back under
    // their group node here, so only top-level nodes appear at the top and
    // each group carries its own nodes/edges/collect.
    const membersByGroup = new Map<string, IRNode[]>();
    for (const node of this.nodes) {
      const gid = this.nodeGroup.get(node.id);
      if (gid !== undefined) {
        const list = membersByGroup.get(gid) ?? [];
        list.push(node);
        membersByGroup.set(gid, list);
      }
    }
    const serializeNode = (node: IRNode): IRNode => {
      const copy = structuredClone(node);
      if (node.type === "group") {
        copy.collect = this.groupCollect.get(node.id) ?? "union";
        copy.nodes = (membersByGroup.get(node.id) ?? []).map(serializeNode);
        copy.edges = this.edges
          .filter((e) => this.nodeGroup.get(e.from) === node.id && this.nodeGroup.get(e.to) === node.id)
          .map((e) => structuredClone(e));
      }
      return copy;
    };

    const ir: PipelineIR = {
      pipeline_id: this.pipelineId,
      name: this.name,
      description: this.description,
      schedule: this.schedule,
      enabled: this.enabled,
      ir_version: hasGroup ? "2.3" : usesTaskInterfaces ? "2.2" : this.edges.some((e) => e.condition !== undefined) ? "2.1" : "2.0",
      nodes: this.nodes.filter((n) => !this.nodeGroup.has(n.id)).map(serializeNode),
      edges: this.edges.filter((e) => !this.nodeGroup.has(e.from) && !this.nodeGroup.has(e.to)).map((e) => structuredClone(e)),
      tags: [...this.tags],
      depends_on: [...this.dependsOn],
    };
    if (this.dependencyRules.length) ir.dependency_rules = structuredClone(this.dependencyRules);
    if (Object.keys(this.params).length) ir.params = { ...this.params };
    if (this.scheduleTimezone) ir.schedule_timezone = this.scheduleTimezone;
    if (this.catchUp) ir.catchup = true;
    if (this.overlap !== "allow") ir.overlap = this.overlap;
    if (this.sla) {
      const separator = this.sla.indexOf(" ");
      ir.sla_deadline = separator < 0 ? this.sla : this.sla.slice(0, separator);
      ir.sla_timezone = separator < 0 ? "UTC" : this.sla.slice(separator + 1);
    }
    if (this.hooks && Object.keys(this.hooks).length) ir.hooks = structuredClone(this.hooks);
    // ADR-032 rollout step 3: pipeline-level parameters from task()'s
    // `parameters` option. Omitted unless non-empty, matching every
    // other optional field here -- a pipeline that never used typed
    // task parameters compiles identically to before.
    if (Object.keys(this.parameters).length) ir.parameters = structuredClone(this.parameters);
    if (this.webhook) ir.webhook_token = "";
    return ir;
  }

  compile(): PipelineIR {
    return this.toJSON();
  }

  render(): string {
    return renderIR(this.toJSON());
  }

  digest(): string {
    return irDigest(this.toJSON());
  }
}
