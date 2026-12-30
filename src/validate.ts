/** Local structural validation — the checks that need no server. */

import Ajv2020 from "ajv/dist/2020";
import pipelineSchema from "../schema/pipeline-ir-2.3.json";
import taskInterfaceSchema from "../schema/task-interface-v1.json";
import { MAPPABLE_SINKS, mappedSinkProblems, sourceFileProblems } from "./nodeRules";
import { NODE_TYPES, type IRNode } from "./ir";
import type { Pipeline } from "./pipeline";

const platformReference = /\$\{(interval|env|param|secret|var|run)\.[^}]*\}/;
const paramReference = /\$\{param\.[^}]*\}/;
const bashEnvName = /^[A-Za-z_][A-Za-z0-9_]*$/;
// A Go time.ParseDuration string, which is what the server parses wait
// durations with.
const goDuration = /^-?([0-9]+(\.[0-9]*)?|\.[0-9]+)(ns|us|\u00b5s|ms|s|m|h)(([0-9]+(\.[0-9]*)?|\.[0-9]+)(ns|us|\u00b5s|ms|s|m|h))*$/;
const waitRequires: Record<string, string> = { file_exists: "path", http: "url", pipeline: "pipeline_id" };
const columnName = /^[A-Za-z_][A-Za-z0-9_]*$/;
// What each transform rule needs, as the server's transformRuleRequirements
// (engine/transform_requirements.go) has it. "a|b" is either of the two.
const transformRules: Record<string, string[]> = {
  rename_columns: ["mapping"],
  rename: ["mapping"],
  add_column: ["name", "expression"],
  project: ["projections", "expression_version"],
  projection: ["projections", "expression_version"],
  filter_rows: ["condition"],
  filter: ["condition"],
  filter_native: ["predicate", "expression_version"],
  apply_function: ["column", "function"],
  function: ["column", "function"],
  replace_values: ["column", "mapping"],
  replace: ["column", "mapping"],
  drop_columns: ["columns"],
  drop: ["columns"],
  sort: ["columns"],
  deduplicate: ["columns"],
  dedup: ["columns"],
  aggregate: ["group_by", "agg_fields|aggregations"],
  agg: ["group_by", "agg_fields|aggregations"],
};

function isEmpty(value: unknown): boolean {
  return !value || (typeof value === "object" && Object.keys(value).length === 0);
}

function transformRuleProblems(rules: unknown): string[] {
  if (!Array.isArray(rules)) return [];
  return rules.flatMap((rule: Record<string, unknown> | null, i) => {
    const kind = String(rule?.type);
    if (!rule || !Object.hasOwn(transformRules, kind)) {
      return [`rule ${i + 1}: the server has no transform rule "${kind}". It has ${Object.keys(transformRules).sort().join(", ")}`];
    }
    const missing = transformRules[kind]!
      .filter((need) => need.split("|").every((field) => isEmpty(rule[field])))
      .map((need) => `rule ${i + 1} (${kind}) requires ${need.split("|")[0]}`);
    const single = ["columns", "group_by"]
      .filter((field) => typeof rule[field] === "string")
      .map((field) => `rule ${i + 1} (${kind}): ${field} must be a list`);
    return [...missing, ...single];
  });
}

const contractIrKeys = ["ir_version", "contract", "input", "rules"];
const sinkRowsPlaceholder = "{{rows}}";

// Node types the server refuses an outgoing edge from (core
// engine/validate.go, validateEdgeSemantics): a sink writes the data out and
// a notify/migrate node is terminal, so none produces anything a downstream
// node could consume. A type set, matching the server's own switch; a
// decorator sink (type "code") is deliberately not included, as the server
// leaves it out too.
const noOutgoingEdgeTypes = new Set(["sink_file", "sink_db", "sink_api", "notify", "migrate"]);

function isPositiveNumber(value: unknown): boolean {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
}

/** Whether a sink_api body_template names the rows placeholder anywhere,
 * recursing through object values and array elements. Object keys do not
 * count, and a scalar counts only when it is exactly "{{rows}}". Mirrors
 * core's templateReferencesRows (engine/node_handlers.go) so the SDK refuses
 * the same templates the server does. */
function referencesRows(template: unknown): boolean {
  if (typeof template === "string") return template === sinkRowsPlaceholder;
  if (Array.isArray(template)) return template.some(referencesRows);
  if (template !== null && typeof template === "object") {
    return Object.values(template as Record<string, unknown>).some(referencesRows);
  }
  return false;
}

/** Upstream node ids feeding a node's `map` block: the one incoming edge a
 * source-capable node is allowed, since a mapped node runs once per item of
 * that collection. Mirrors core's mapOverEdge/parseMapConfig
 * (engine/expansion.go, engine/map_source.go): `map.over` is either a single
 * upstream node id or a record of parameter name to upstream node id. The
 * legacy `expansion` block carries no such exemption server-side, so it is
 * not consulted here. */
function mapOverSources(config: unknown): Set<string> {
  if (!config || typeof config !== "object" || Array.isArray(config)) return new Set();
  const block = (config as Record<string, unknown>).map;
  if (!block || typeof block !== "object" || Array.isArray(block)) return new Set();
  const over = (block as Record<string, unknown>).over;
  if (typeof over === "string") return over ? new Set([over]) : new Set<string>();
  if (over && typeof over === "object" && !Array.isArray(over)) {
    return new Set(
      Object.values(over as Record<string, unknown>).filter(
        (value): value is string => typeof value === "string" && value.length > 0,
      ),
    );
  }
  return new Set<string>();
}

// The settings of an SQL file: the option, and its key in the document.
const SQL_FILE_OPTIONS = [
  ["table", "table"],
  ["dialect", "dialect"],
  ["createTable", "create_table"],
  ["batchSize", "batch_size"],
] as const;

/** Whether `nodes`, or a group among them, holds a node of `type`. */
function containsType(nodes: IRNode[] | undefined, type: string): boolean {
  return (nodes || []).some((n) => n.type === type || containsType(n.nodes, type));
}

/** Whether the server substitutes something in the value when the node runs. */
const isReference = (value: unknown) => typeof value === "string" && value.includes("${");

/** Why a migrate partition spec is one the server refuses, or "" if it is
 * not. Mirrors the server's parseMigratePartitionConfig. */
function partitionError(partition: unknown): string {
  if (!partition || typeof partition !== "object" || Array.isArray(partition)) return "partition must be an object";
  const p = partition as Record<string, unknown>;
  if (typeof p.column !== "string" || !columnName.test(p.column)) return "partition.column must be a simple SQL identifier";
  const strategy = String(p.strategy ?? "").trim().toLowerCase();
  if (strategy !== "numeric" && strategy !== "date") return "partition.strategy must be numeric or date";
  const boundaries = p.boundaries;
  if (!Array.isArray(boundaries) || boundaries.length < 2) return "partition.boundaries must contain at least two values";
  const keys: number[] = [];
  for (const [i, boundary] of boundaries.entries()) {
    if (strategy === "numeric") {
      if (typeof boundary !== "number" || !Number.isFinite(boundary)) return `partition.boundaries[${i}] must be a finite number`;
      keys.push(boundary);
    } else {
      const parsed = typeof boundary === "string" && /T/.test(boundary) && /(Z|[+-]\d{2}:\d{2})$/.test(boundary) ? Date.parse(boundary) : NaN;
      if (Number.isNaN(parsed)) return `partition.boundaries[${i}] must be an RFC3339 timestamp string`;
      keys.push(parsed);
    }
  }
  if (keys.some((key, i) => i > 0 && keys[i - 1] >= key)) return "partition.boundaries must be strictly increasing";
  if ("max_parallel" in p) {
    const max = p.max_parallel;
    if (typeof max !== "number" || !Number.isInteger(max) || max < 1 || max > 64) return "partition.max_parallel must be between 1 and 64";
  }
  return "";
}

// pipeline-ir-2.3.json's "interface"/"parameters" fields $ref into
// task-interface-v1.json by its own declared absolute $id -- register
// it first so Ajv can resolve that relative "task-interface-v1.json#/..."
// ref into the same https:// URL-space both schemas' $id declare (the
// same cross-file resolution the core Go test suite needs; see
// models/ir_schema_contract_test.go there). 2.3 is a strict superset of
// the versions before it (a document without groups is a valid one), so
// this is the one schema every pipeline validates against regardless of
// which ir_version it actually compiles to.
// strictRequired: false -- task-interface-v1.json's parameter_declaration
// enforces "required:true and default are mutually exclusive" with a
// `not: { required: [...] }` clause naming a property outside that
// sub-schema's own `properties` block (a deliberate, well-formed
// construct also used by the core repo's Go validator and the Python
// SDK's own schema tests); Ajv's strict mode alone flags this pattern
// as suspicious even though it isn't.
const ajv = new Ajv2020({ allErrors: true, strict: true, strictRequired: false });
ajv.addSchema(taskInterfaceSchema);
const validateSchema = ajv.compile(pipelineSchema);

export type ValidationIssue = {
  nodeName: string;
  field: string;
  message: string;
  severity: "error" | "warning";
};

export type ValidationResult = {
  errors: ValidationIssue[];
  warnings: ValidationIssue[];
  valid: boolean;
};

export function validatePipeline(pipeline: Pipeline): ValidationResult {
  const data = pipeline.toJSON();
  const errors: ValidationIssue[] = [];
  const warnings: ValidationIssue[] = [];
  const error = (nodeName: string, field: string, message: string) =>
    errors.push({ nodeName, field, message, severity: "error" });
  const warning = (nodeName: string, field: string, message: string) =>
    warnings.push({ nodeName, field, message, severity: "warning" });
  const dedupPolicy = (nodeName: string, config: Record<string, unknown>) => {
    const policy = config.dedup_policy;
    if (!policy) return;
    if (!isReference(policy) && !["latest", "first", "fail"].includes(String(policy))) {
      error(nodeName, "dedup_policy", `dedupPolicy is ${JSON.stringify(policy)}; it must be latest, first or fail`);
    }
    if (config.mode !== "upsert") warning(nodeName, "dedup_policy", "dedupPolicy is only used with mode 'upsert'");
  };

  if (!validateSchema(data)) {
    for (const issue of validateSchema.errors || []) {
      const field = issue.instancePath || issue.params.missingProperty || "schema";
      error("", String(field), `IR schema ${issue.message || "validation failed"}`);
    }
  }

  if (!data.name) error("", "name", "Pipeline name is required");
  if (!data.nodes.length) error("", "nodes", "Pipeline must have at least one node");

  const ids = new Set(data.nodes.map((n) => n.id));
  const nodeById = new Map(data.nodes.map((n) => [n.id, n]));
  const indegree = new Map<string, number>(data.nodes.map((n) => [n.id, 0]));
  for (const edge of data.edges) {
    if (!ids.has(edge.from)) error("", "edge", `Edge references unknown source node: ${edge.from}`);
    if (!ids.has(edge.to)) error("", "edge", `Edge references unknown target node: ${edge.to}`);
    if (ids.has(edge.to)) indegree.set(edge.to, (indegree.get(edge.to) || 0) + 1);

    // Edge direction, mirroring validateEdgeSemantics (engine/validate.go): a
    // sink/notify/migrate node produces nothing, so it cannot have an outgoing
    // edge; a source-capable node produces data from scratch, so it cannot
    // receive an incoming edge -- except the single map-over edge that feeds a
    // mapped node its items. Source-capability is read from the node's declared
    // capabilities, which is exactly what the server evaluates.
    const from = nodeById.get(edge.from);
    if (from && noOutgoingEdgeTypes.has(from.type)) {
      error(from.name, "edges", `Invalid connection: node ${JSON.stringify(from.name)} (type ${from.type}) cannot have outgoing edges`);
    }
    const to = nodeById.get(edge.to);
    // An edge into a call orders it, since server 0.32.
    if (to && to.type !== "call" && to.capabilities.includes("source") && !mapOverSources(to.config).has(edge.from)) {
      error(to.name, "edges", `Invalid connection: node ${JSON.stringify(to.name)} (type ${to.type}) cannot receive incoming edges`);
    }
  }

  for (const node of data.nodes) {
    const c = node.config || {};
    if (MAPPABLE_SINKS.has(node.type)) {
      for (const [field, message] of mappedSinkProblems(node.type, c)) error(node.name, field, message);
    }
    switch (node.type) {
      case "source_file":
        if (!c.path) error(node.name, "path", "Source File requires a 'path'");
        for (const [field, message] of sourceFileProblems(c)) error(node.name, field, message);
        break;
      case "source_db":
        if (!c.query || (!c.conn_id && !c.uri)) error(node.name, "config", "Source DB requires query and conn_id or uri");
        break;
      case "source_api":
        if (!c.url) error(node.name, "url", "Source API requires a 'url'");
        const execution = c.execution as Record<string, any> | undefined;
        if (execution?.profile) {
          const profile = execution.profile;
          if (profile === null || typeof profile !== "object" || profile.version !== 1 || typeof profile.name !== "string" || typeof profile.strict !== "boolean") {
            error(node.name, "execution.profile", "Execution profile must be a version 1 object with name and strict fields");
          }
          for (const field of ["max_concurrency", "requests_per_second", "retry_scope", "checkpoint_every", "page_max_retries", "page_retry_backoff"]) {
            if (!(field in execution)) error(node.name, `execution.${field}`, `Profile must expand execution.${field} explicitly`);
          }
          for (const field of ["timeout", "max_retries", "retry_backoff", "retry_delay"]) {
            if (!(field in c)) error(node.name, field, `Profile must expand ${field} explicitly`);
          }
          const pagination = c.pagination as Record<string, any> | undefined;
          const strategy = pagination?.strategy;
          if (profile.strict && ["cursor", "next_link", "link_header"].includes(strategy) && execution.max_concurrency > 1) {
            error(node.name, "execution.max_concurrency", `Strict profile cannot request concurrency for sequential pagination strategy ${strategy}`);
          }
        }
        break;
      case "sink_file":
        if (!c.path) error(node.name, "path", "Sink File requires a 'path'");
        {
          const extension = /[^/]\.(csv|json|sql)$/i.exec(String(c.path ?? ""))?.[1]?.toLowerCase();
          // Without a format the server goes by the extension.
          if (c.format && extension && extension !== c.format) {
            warning(node.name, "format", `The file is named .${extension} and ${c.format} is written to it`);
          }
          const written = c.format || extension;
          if (written && written !== "sql") {
            for (const [option, key] of SQL_FILE_OPTIONS) {
              if (key in c) warning(node.name, key, `${option} is only used with format "sql"`);
            }
          }
          const part = c.part_size_mb;
          if (typeof part === "number" && !(Number.isInteger(part) && part >= 5 && part <= 1024)) {
            error(node.name, "part_size_mb", `partSizeMb is ${part}; it must be a whole number from 5 to 1024`);
          }
          if (part !== undefined && !c.conn_id) {
            warning(node.name, "part_size_mb", "partSizeMb is only used with a connId of S3 or Azure");
          }
        }
        break;
      case "call":
        if (!c.pipeline_id) error(node.name, "pipeline_id", "call requires the pipeline to run");
        break;
      case "sink_db":
        if (!c.table || (!c.conn_id && !c.uri)) error(node.name, "config", "Sink DB requires table and conn_id or uri");
        if (c.mode === "upsert" && !(Array.isArray(c.key_columns) && c.key_columns.length)) {
          error(node.name, "key_columns", "Upsert requires key_columns naming a unique index");
        }
        dedupPolicy(node.name, c);
        break;
      case "transform":
        transformRuleProblems(c.rules).forEach((problem) => error(node.name, "rules", problem));
        break;
      case "quality_check":
        if (!c.rules) error(node.name, "rules", "Quality Check requires at least one rule");
        break;
      case "condition":
        if (!c.expression) error(node.name, "expression", "Condition node requires an 'expression'");
        if (indegree.get(node.id) !== 1) error(node.name, "inputs", `condition requires exactly 1 input, got ${indegree.get(node.id)}`);
        break;
      case "join":
        if (indegree.get(node.id) !== 2) error(node.name, "inputs", `join requires exactly 2 inputs, got ${indegree.get(node.id)}`);
        break;
      case "wait": {
        // Mirrors the server's parseWaitCondition (engine/wait.go).
        const condition = String(c.condition || "");
        if (!condition) {
          error(node.name, "condition", "Wait requires a condition (file_exists, http, interval_elapsed, pipeline)");
          break;
        }
        if (!(condition in waitRequires) && condition !== "interval_elapsed") {
          error(node.name, "condition", `Unknown wait condition ${JSON.stringify(condition)} (known: file_exists, http, interval_elapsed, pipeline)`);
          break;
        }
        const required = waitRequires[condition];
        if (required && !c[required]) error(node.name, required, `Wait condition ${condition} needs a ${required}`);
        for (const key of ["poll_interval", "timeout", "offset"]) {
          const value = c[key];
          if (value === undefined || value === "") continue;
          if (typeof value !== "string" || !goDuration.test(value)) {
            error(node.name, key, `Wait ${key} ${JSON.stringify(value)} is not a duration such as '30s' or '2h'`);
          } else if (key !== "offset" && (value.startsWith("-") || !/[1-9]/.test(value))) {
            error(node.name, key, `Wait ${key} ${JSON.stringify(value)} must be a positive duration`);
          }
        }
        break;
      }
      case "apply_pipelines":
        // Mirrors the server's parseApplyPipelinesConfig (engine/apply_pipelines.go).
        if (indegree.get(node.id) !== 1) error(node.name, "inputs", `apply_pipelines requires exactly 1 input, got ${indegree.get(node.id)}`);
        if (c.apply !== undefined && c.apply !== "review" && c.apply !== "auto") {
          error(node.name, "apply", `apply is ${JSON.stringify(c.apply)}; use "review" or "auto"`);
        }
        for (const [key, limit] of [["max_pipelines", 1000], ["max_nodes", 500]] as const) {
          const value = c[key];
          if (value !== undefined && !(Number.isInteger(value) && Number(value) >= 1 && Number(value) <= limit)) {
            error(node.name, key, `${key} is ${JSON.stringify(value)}; use a whole number from 1 to ${limit}`);
          }
        }
        for (const key of ["allow_empty", "run_on_input_change"]) {
          if (c[key] !== undefined && typeof c[key] !== "boolean") error(node.name, key, `${key} must be true or false`);
        }
        break;
      case "contract_gate": {
        const contract = c.contract;
        if (contract === undefined) {
          error(node.name, "contract", "contract_gate requires a 'contract'");
        } else if (!contract || typeof contract !== "object" || Array.isArray(contract)) {
          error(node.name, "contract", "contract_gate 'contract' must be an actually-fine contract: its IR as an object, or a Contract");
        } else {
          const missing = contractIrKeys.filter((key) => !(key in (contract as Record<string, unknown>)));
          if (missing.length) error(node.name, "contract", `contract_gate contract is missing ${missing.join(", ")}`);
        }
        break;
      }
      case "migrate": {
        if (!(c.source_uri || c.source_conn_id) || !(c.dest_uri || c.dest_conn_id)) {
          error(node.name, "conn", "Migrate requires a source (sourceUri or sourceConnId) and a target (targetUri or targetConnId)");
        }
        if (c.mode === "upsert" && !(Array.isArray(c.key_columns) && c.key_columns.length)) {
          error(node.name, "key_columns", "Migrate mode 'upsert' requires keyColumns");
        }
        dedupPolicy(node.name, c);
        const hasKeys = Array.isArray(c.key_columns) && c.key_columns.length > 0;
        const softDelete = c.delete_policy === "soft_delete";
        const oneOf = (key: string, allowed: string[]) => {
          const value = c[key];
          if (value !== undefined && value !== "" && !isReference(value) && !allowed.includes(String(value))) {
            error(node.name, key, `Migrate ${key} must be one of ${allowed.join(", ")}`);
          }
        };
        oneOf("cursor_null_policy", ["stop", "warn"]);
        oneOf("drift_policy", ["add", "fail", "ignore"]);
        oneOf("delete_policy", ["soft_delete"]);
        if (c.incremental) {
          if (!columnName.test(String(c.cursor_column))) error(node.name, "cursor_column", "Migrate cursorColumn must be a plain column name");
          if (c.mode !== "upsert") error(node.name, "mode", "Migrate cursorColumn needs mode 'upsert': the rows at the last cursor value are read again");
          if (softDelete) error(node.name, "delete_policy", "Migrate deletePolicy reads the whole source to see what is gone, so it cannot be combined with cursorColumn");
        }
        if (c.cdc) {
          if (!c.source_table) error(node.name, "source_table", "Migrate cdc needs sourceTable");
          if (c.incremental) error(node.name, "cdc", "Migrate cdc cannot be combined with cursorColumn");
        }
        if ((c.cdc || softDelete) && !hasKeys) {
          error(node.name, "key_columns", `Migrate ${c.cdc ? "cdc" : "deletePolicy"} needs keyColumns to tell rows apart`);
        }
        if ("partition" in c && (c.cdc || c.incremental || softDelete)) {
          error(node.name, "partition", "Migrate partition cannot be combined with cdc, cursorColumn or deletePolicy");
        }
        if ("partition" in c) {
          // Mirrors the partitioned-migrate rules in the server's validator.
          const problem = partitionError(c.partition);
          if (problem) {
            error(node.name, "partition", problem);
            break;
          }
          const column = String((c.partition as Record<string, unknown>).column).toLowerCase();
          const keys = Array.isArray(c.key_columns) ? c.key_columns.map((k) => String(k).toLowerCase()) : [];
          if (String(c.mode || "").toLowerCase() !== "upsert") error(node.name, "mode", "Partitioned migrate requires mode 'upsert'");
          if (!keys.length) error(node.name, "key_columns", "Partitioned migrate requires keyColumns");
          else if (!keys.includes(column)) error(node.name, "key_columns", `partition.column ${JSON.stringify(column)} must be included in keyColumns`);
          if (c.create_table === true) error(node.name, "create_table", "Partitioned migrate requires createTable false");
        }
        break;
      }
      case "code": {
        if (!c.script) error(node.name, "script", "Code node requires a script");
        if (c.language !== undefined && c.language !== "python" && c.language !== "typescript") {
          error(node.name, "language", "Code language must be python or typescript");
        }
        const reference = typeof c.script === "string" ? c.script.match(paramReference)?.[0] : undefined;
        if (reference) {
          // Mirrors the server's codeScriptParamError (core v0.15.0).
          error(node.name, "script", `Code script contains ${reference}, which the server does not substitute in code: whoever starts the run would choose the code. Read params instead`);
        }
        for (const key of ["max_memory_mb", "max_cpu_seconds"]) {
          if (c[key] !== undefined && !isPositiveNumber(c[key])) error(node.name, key, `Code '${key}' must be a positive number`);
        }
        break;
      }
      case "bash": {
        if (typeof c.command !== "string" || !c.command.trim()) {
          error(node.name, "command", "Bash node requires a non-empty 'command'");
        } else {
          const reference = c.command.match(platformReference)?.[0];
          if (reference) error(node.name, "command", `Bash command contains ${reference}, which must be passed through 'env' instead of shell source`);
        }
        if (c.working_dir !== undefined && typeof c.working_dir !== "string") {
          error(node.name, "working_dir", "Bash 'working_dir' must be a string");
        }
        if (c.env !== undefined) {
          if (c.env === null || typeof c.env !== "object" || Array.isArray(c.env)) {
            error(node.name, "env", "Bash 'env' must be an object of string values");
          } else {
            for (const [key, value] of Object.entries(c.env as Record<string, unknown>)) {
              if (!bashEnvName.test(key)) {
                error(node.name, "env", `Bash environment name ${JSON.stringify(key)} is not a valid shell variable name`);
                break;
              }
              if (typeof value !== "string" || value.includes("\0")) {
                error(node.name, "env", "Bash 'env' values must be strings without NUL bytes");
                break;
              }
            }
          }
        }
        break;
      }
      case "sink_api": {
        // A body_template that never names the {{rows}} placeholder would drop
        // every row of each batch, so the server refuses it (core
        // engine/validate.go, via templateReferencesRows). An absent or null
        // body is valid: the rows array then becomes the whole request body.
        if (c.body_template !== undefined && c.body_template !== null && !referencesRows(c.body_template)) {
          error(node.name, "body_template", `body_template does not reference ${sinkRowsPlaceholder}, so every row would be dropped; put ${sinkRowsPlaceholder} where the batch rows should go`);
        }
        break;
      }
    }
  }

  const appliers = data.nodes.filter((n) => n.type === "apply_pipelines");
  if (appliers.length > 1) {
    error(appliers[1].name, "type", "a pipeline can have one apply_pipelines node; each would retire what the other made");
  }
  if (data.nodes.some((n) => containsType(n.nodes, "apply_pipelines"))) {
    error("", "type", "an apply_pipelines node cannot be inside a group");
  }

  if (!data.nodes.some((n) => n.capabilities.includes("source"))) {
    const fed = new Set(data.edges.map((e) => e.to));
    const first = data.nodes.filter((n) => !fed.has(n.id)).map((n) => n.type);
    if (first.some((type) => ["code", "task", "bash", "wait"].includes(type))) {
      warning("", "capabilities", "Pipeline has no source node: servers up to v0.31 refuse it");
    } else if (first.every((type) => NODE_TYPES.has(type))) { // another one is a plugin's, and the server knows its kind
      warning("", "capabilities", "Pipeline has no source node: every node needs an input, so nothing can start it");
    }
  }
  return { errors, warnings, valid: errors.length === 0 };
}
