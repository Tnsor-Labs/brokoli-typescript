# Brokoli TypeScript SDK

Bun-first TypeScript compiler and client for Brokoli's declarative
pipeline IR. TypeScript code nodes are capability-gated: the SDK emits
them only as `language: "typescript"` and deployment requires a server
advertising `code-typescript`. Everything the compiler emits is byte-identical to what
the Python SDK emits for the same pipeline — enforced by a differential
oracle, not by convention.

## Install

```sh
bun add @tnsor-labs/brokoli
```

The SDK needs [Bun](https://bun.sh): it is published as TypeScript and uses
Bun's APIs. The npm package called `brokoli` is another project.

## Authoring

```ts
import { Pipeline } from "@tnsor-labs/brokoli";

const pipeline = new Pipeline("Orders", { pipelineId: "orders" });
const raw = pipeline.sourceFile("Read orders", { path: "orders.csv" });
const clean = pipeline.transform("Clean", raw, {
  rules: [{ type: "drop_columns", columns: ["debug"] }],
});
pipeline.sinkFile("Export", clean, { path: "orders.json", format: "json" });
console.log(pipeline.toJSON());
```

Self-contained functions can be authored as TypeScript code nodes. The
function is serialized into the JS wrapper's fixed namespace; v1 does
not package closure captures or imports:

```ts
const shaped = pipeline.task("Shape", raw, (rows) =>
  rows.map((row) => ({ id: row.id, total: Number(row.amt) * 2 })));
```

A task returns a list of rows, or a generator of them. To choose the columns
and their order, return `{ columns: ["id", "total"], rows }`. A server up to
v0.36 needs the columns.

`source`, `sink`, `filter`, `map`, `validate`, and `sensor` provide the
Python decorator-equivalent surface as ordinary higher-order methods.
`filter` and `map` generate against `rowsStream()` plus
`begin_emit()`/`emit()` so they do not materialize the input. Raw code
strings may use the wrapper names `rows`, `rowsStream`, `columns`,
`config`, `params`, `emit`, `begin_emit`, `sleep`, and `output_data`; the
names remain snake_case because they are a cross-language protocol
contract.

TypeScript and streaming code nodes fail closed when a server omits
`supported_execution_features`; such a server cannot prove support for
`code-typescript` or `code-streaming-emit`. This intentionally differs
from Python SDK 0.8.0, which still permits streaming emit against legacy
capability responses. Servers since v0.11.0 advertise both;
`code-typescript` only when the server finds Node.js. Wrapper contract v1
is also matched exactly;
compatible-version ranges can replace that conservative check when a v2
contract exists.

The `sensor` generator sleeps with `sleep(ms)`, the host-implemented
namespace function ADR-030 settled on (`sleep` resolves after `ms`,
clamped to >= 0; the Go-side exec timeout still governs). `Atomics` and
`SharedArrayBuffer` are explicitly not part of the wrapper contract and
are not exposed to user scripts.

Branching routes explicitly — `gate.when(target)` marks the condition
edge, then chain from the target:

```ts
const gate = pipeline.conditionNode("Any rows", merged, "row_count > 0");
const shaped = pipeline.transform("Shape", undefined, { rules });
gate.when(shaped);
shaped.then(pipeline.sinkFile("Load", undefined, { path: "out.csv" }));
gate.otherwise(pipeline.notify("Nothing", undefined, { notifyType: "webhook", webhookUrl }));
```

### Authoring sugar (ADR-034)

`pipe()` builds a strictly linear pipeline as one expression, threading
each step's return value into the next — for the common case where a
pipeline genuinely is one chain. It expands to ordinary builder calls
before compilation, so emitted IR is byte-identical to the equivalent
hand-written `.then()` chain:

```ts
import { pipe } from "@tnsor-labs/brokoli";

const pipeline = pipe(
  "Quarterly Revenue", { pipelineId: "qrv-1" },
  (p) => p.sourceDb("Load Orders", { connId: "warehouse", query: "SELECT ..." }),
  (p, orders) => p.task("Revenue Score", orders, (rows) => ({ columns: [], rows: [] })),
  (p, scored) => p.sinkDb("Save", scored, { connId: "warehouse", table: "fact_revenue" }),
);
```

Non-linear shapes (branch, union, fan-out) need more than one upstream
ref per step and don't fit `pipe`'s signature by construction — use the
`Pipeline` builder directly for those.

`task(fn)` and `map(fn)` derive the node's display name from the
function's own declared name (`normalizeOrders` -> `"Normalize Orders"`,
matching the Python SDK's `func.__name__.replace("_", " ").title()`).
Only function declarations and named function expressions qualify — an
arrow function or a minified build still needs the explicit `name`
argument, which is otherwise unaffected:

```ts
function normalizeOrders(rows: Row[]) { /* ... */ }
pipeline.task(normalizeOrders, raw); // node name: "Normalize Orders"
```

`num`/`str`/`bool`/`maybe` are small `Number`/`String`/`Boolean`
coercions for **authoring-time** TypeScript only — never inside a
`task`/`map`/`filter`/`sink`/`source`/`validate`/`sensor` body. Those
bodies are serialized with no access to outer scope (v1: self-contained
functions only), so calling `str(...)` from inside one ships a dangling
reference the worker cannot resolve. Inside a task body, keep using
`Number(...)`/`String(...)` directly.

A `helpers` option on `task`/`source`/`sink`/`filter`/`map`/`validate`/
`sensor`/`code` solves the same problem `num`/`str`/`bool` cannot: it
captures module-level functions and constants a task body actually
calls, by serializing each one once into a `const` preamble ahead of
the body — rewriting happens here, at authoring time, so the worker
still receives one opaque script and emitted IR is unaffected:

```ts
const TAX_RATE = 0.21;
function grossMargin(revenue: number, cost: number) {
  return (revenue - cost) * (1 - TAX_RATE);
}

pipeline.task("Revenue Score", raw, (rows) => ({
  columns: ["id", "margin"],
  rows: rows.map((row) => ({ id: row.id, margin: grossMargin(row.revenue, row.cost) })),
}), { helpers: { grossMargin, TAX_RATE } });
```

A helper name colliding with the fixed wrapper namespace, an invalid
identifier, or a value that is neither a function nor JSON-serializable
is a `PipelineError` at authoring time. What this does **not** catch: a
helper function that itself closes over some other module-scope
variable not present in the same `helpers` map — detecting that needs
real AST inspection, which this SDK's "no bytecode inspection" v1
contract does not have, so it still surfaces as a remote
`ReferenceError` inside the worker rather than a local error.

### Parameters of a run

A task declares the parameters that it reads and gets them as the second argument
of its function, with their types:

```ts
import { parameter, Pipeline } from "@tnsor-labs/brokoli";

pipeline.task("Large", payments, (rows, params) => ({
  columns: ["id", "amount"],
  rows: rows.filter((r) => Number(r.amount) > Number(params.limit)),
}), { parameters: { limit: parameter.number({ default: 100 }) } });

await client.run("payments", undefined, { limit: 250 });
```

A timestamp is a `Date`, bytes are a `Uint8Array`, a decimal is a string, and an
integer that a number cannot hold exactly is a `bigint`. Servers up to v0.36 do
not give parameters to a TypeScript `code` step, and the run says so. There, use
`node: "task"` (see below), which has them on every server that runs task nodes.

### Several inputs and outputs

A task may return more than one result. Name the outputs, and return an object
with a value for each. Every output is then a step of its own to connect. A task
that needs the rows of several steps takes them as an object, and its function
gets the rows under the same names:

```ts
import { Pipeline } from "@tnsor-labs/brokoli";

const pipeline = new Pipeline("Payments");
const payments = pipeline.sourceDb("Payments", { query: "SELECT * FROM payments", connId: "shop" });

const { orders, refunds } = pipeline.task("Split", payments, (rows) => ({
  orders: rows.filter((r) => Number(r.amount) >= 0),
  refunds: rows.filter((r) => Number(r.amount) < 0),
}), { outputs: ["orders", "refunds"] });

const report = pipeline.task("Report", { paid: orders, returned: refunds }, ({ paid, returned }) => [
  { paid: paid.length, returned: returned.length },
]);

pipeline.sinkDb("Refunds", refunds, { connId: "warehouse", table: "refunds" });
pipeline.sinkDb("Report table", report, { connId: "warehouse", table: "daily_report" });
```

`outputs` may also say what each one is. The types of your function follow from
it, and the server checks what the task returns. A run fails with the name of the
output and of the field that is wrong:

```ts
import { output, schema } from "@tnsor-labs/brokoli";

const Order = schema.record({ id: schema.int64(), amount: schema.float64() });
const parts = pipeline.task("Read", payments, read, {
  outputs: {
    orders: output.rows(Order),
    rejected: output.rows(undefined, { optional: true }),
    archive: output.file(),
    count: output.value(schema.int64()),
  },
});
pipeline.task("Check", { count: parts.count, archive: parts.archive }, ({ count, archive }) => [
  { count, size: archive.size_bytes },
]);
```

| Output | The task returns | The next task gets |
| --- | --- | --- |
| `output.rows(schema?)` | An array of rows, an iterable or async iterable of them, or `{ columns, rows }` to keep only some columns | An array of rows |
| `output.file()` | A string or a `Uint8Array` | Where the file is: `uri`, `media_type`, `size_bytes` and `checksum` |
| `output.value(type)` | One value | The value |

- The task has to return every output. It may leave out an `optional` one, or
  return `null` for it: the next task then gets no rows, or `null` for a value or
  a file.
- Values and files go into other tasks. A step such as a sink takes rows only.
- `inputs` takes a schema for the rows of each input, as `input` does for a task
  with one.
- A mapped task, and a task in a `group`, has one result.
- It needs a server that advertises the `task-ports-v1` execution feature. A
  deploy to an older one is refused.

Such a task is deployed as a `task` node rather than a `code` node: a bundle that
runs in a process of its own. `node: "task"` does that for a task with one input
and one output too, and needs only `task-runtime-v1` and `task-bundle-v2`.

`deploy` uploads the bundle with the pipeline. A file that `compile` wrote has
only the name of the bundle, so deploy the TypeScript file: a compiled one is
refused when the server does not have the code yet.

### Reading the newest file, and moving it aside

`pick: "newest"` makes the file name in `path` a pattern and reads the most
recently modified match. `afterRead: { moveTo: "archive/" }` moves the file to
that directory once every node of the run has succeeded, so the next run does
not read it again. Both work on the server's data directories, over SFTP and in
S3, Google Cloud Storage and Azure Blob Storage, and need server 0.29.0.

```ts
pipeline.sourceFile("Partner orders", {
  path: "inbound/orders_*.csv",
  connId: "partner-sftp",
  pick: "newest",
  afterRead: { moveTo: "archive/" },
});
```

### Running a node once per item (`map`, ADR-050)

`code`, `sourceDb`, `sourceApi`, `task` and the sinks take a `map` option. The node
then runs once per row of `over` instead of once over its whole input:
each row is its own item, with its own status, items run in parallel, and
the node's output is every item's output combined. It compiles to the
node's `map` block, the same IR the Python SDK's `map=Map(...)` emits.

```ts
const customers = pipeline.sourceDb("Customers", { query: "SELECT id, region FROM customers", connId: "shop" });

// One query per customer; ${item.id} is bound as a query parameter.
const orders = pipeline.sourceDb("Orders", {
  query: "SELECT * FROM orders WHERE customer_id = ${item.id}",
  connId: "shop",
  map: { over: customers, key: "id", maxParallel: 8 },
});

// In a mapped task, rows holds the one item.
pipeline.task("Score", customers, function score(rows) {
  return { columns: ["id", "region"], rows: [{ id: rows[0].id, region: rows[0].region }] };
}, { map: { over: customers, key: "id", onItemFailure: "continue" } });
```

| `map` | Meaning |
|---|---|
| `over` | The node whose rows are the items, or a record of name to node to zip several collections item by item. The edge from each is added for you. |
| `key` | The column that identifies each item. Values must be present and unique. Without it, items are numbered by position. |
| `groupBy` | For sinks: the column, or list of columns, whose values split the input into items. Not with `key`. |
| `maxItems` | The most items the node may fan out into; more fail the node. Server default 1000. |
| `maxParallel` | How many items run at once. Server default 4. |
| `onItemFailure` | `"fail"` (default), `"continue"` (run all, then fail if any failed) or `"skip"` (leave failed items out). |

A mapped sink writes its input in parts, one per value of `groupBy`, or one
per row without it. `over` is the sink's own input:

```ts
pipeline.sinkFile("Per region", orders, {
  path: "orders/${item.region}.csv",
  map: { over: orders, groupBy: "region" },
});
```

`sinkFile` needs an item value in `path`. `sinkApi` takes them in the URL,
header values and the body. `sinkDb` takes none, and must be an upsert without
`createTable` or `truncate`. Mapped sinks need server 0.29.0.

Not to be confused with `pipeline.map(fn)`, which applies a function to
each row inside one node. Deploy refuses a pipeline that maps unless the
server lists `node-map` in `/api/capabilities`, and a `map` on a type
outside its `map_node_types`: a server from before mapping would ignore
the block and run the node once over everything.

### Mapping a whole subgraph (`group`, ADR-050 phase 2)

Where `map` runs one node per item, `pipeline.group(name, { map, collect }, build)`
runs a whole **subgraph** per item. The `build` callback receives the
pipeline; every node it creates belongs to the group, which runs that
subgraph once per item of the collection its `map` ranges over. `collect`
says how the per-item outputs become the group's one output. The call
returns the group node, consumed downstream like any node:

```ts
const tables = pipeline.sourceDb("List tables", {
  query: "SELECT table_name FROM information_schema.tables",
  connId: "warehouse",
});

const perTable = pipeline.group(
  "Per table",
  { map: { over: tables, key: "table_name", onItemFailure: "continue" }, collect: "union" },
  (g) => {
    const read = g.code("Read one table", undefined, { language: "typescript", script: "output_data = { columns: ['table_name'], rows }" });
    g.transform("Shape", read, { rules: [] });
  },
);

pipeline.sinkDb("Write all", perTable, { table: "all_tables", connId: "warehouse" });
```

The `map` option is the same block as a single mapped node (see the table
above). `collect` is one of:

| `collect` | Meaning |
|---|---|
| `"union"` (default) | Concatenate every item's output into one dataset. |
| `"none"` | Discard the outputs — for a group run for its sinks' side effects. |
| `"list"` | One row per item, so a later group can map over the result again. |

The subgraph must have exactly **one entry** node (the inner node with no
input from inside the group; it receives each item) and **one terminal**
(its output). Groups **nest** — call `g.group(...)` inside the callback —
and a `conditionNode(...)` inside a group routes each item on its own, with
the usual `when`/`otherwise` branches reconverging to the single terminal.

A malformed group — no inner nodes, two entries or terminals, an inner
non-group that itself maps, or an edge wired across the group boundary — is
refused as you build it, with a message naming the fault. Deploy refuses a
pipeline with a group unless the server lists `mapped-groups` in
`/api/capabilities`: a server without the group executor would ignore the
subgraph. The IR this compiles to (`ir_version` `2.3`, a `group` node with
`nodes`/`edges`/`collect`) is byte-identical to the Python SDK's
`group(...)`.

### Pipelines that make pipelines

`applyPipelines` creates, updates and retires pipelines to match the rows it is
given: one pipeline per customer, table or site. Each row has a `key` that names
the pipeline from one run to the next, and its definition in `pipeline`:

```ts
const generator = new Pipeline("Shop loads", { schedule: "0 5 * * *" });
const shops = generator.sourceDb("Shops", { query: "SELECT id, name, api_url FROM shops", connId: "crm" });
const definitions = generator.task("Define", shops, (rows) => ({
  columns: ["key", "pipeline"],
  rows: rows.map((shop) => ({
    key: shop.id,
    pipeline: {
      name: `Load ${shop.name}`,
      enabled: true,
      schedule: "0 * * * *",
      nodes: [
        { id: "get", type: "source_api", name: "Orders", config: { url: `${shop.api_url}/orders` } },
        { id: "put", type: "sink_db", name: "Save", config: { conn_id: "warehouse", table: `orders_${shop.id}` } },
      ],
      edges: [{ from: "get", to: "put" }],
    },
  })),
}));
generator.applyPipelines("Apply", definitions, { apply: "auto" });
```

With `apply: "review"`, the default, new pipelines start paused and later
changes wait as change requests. With `runOnInputChange: true`, the generator
also runs after another pipeline writes a file or table it reads. A run acts with the permissions of whoever last
saved the generator. The server's
[generators guide](https://github.com/Tnsor-Labs/brokoli/blob/main/docs/generators.md)
has the rules. Deploy refuses a server that does not list `pipeline-generators`
in `/api/capabilities`.

### Running another pipeline as a step

```ts
const orders = pipeline.call("Load orders", "load-orders", { params: { day: "${run.date}" } });
```

`call` starts the other pipeline and continues when its run has succeeded. It
returns one row about that run, and not its data. With `retries: 2` the pipeline
runs again when its run fails, at most twice, which needs server 0.37.

### Depending on another pipeline

```ts
new Pipeline("Report", {
  dependsOn: [
    "customers",                              // its last run must have succeeded
    { pipeline: "orders", trigger: true },    // starts this pipeline, and does not hold it back
    { pipeline: "rates", within: 24 * 3600 }, // at most a day ago
  ],
  params: { region: "emea" },                 // the defaults of ${param.region}
});
```

A dependency is named by its `pipelineId`, or is the `Pipeline` itself. Name each
pipeline once: the server uses only one of several entries for it. A server
before 0.32.0 finds it only by the id it gave it, which is in the pipeline's URL.
`enabled: false` deploys a pipeline paused, and `client.enablePipeline("orders")`
and `client.disablePipeline("orders")` change it later.

### Using a plugin

```ts
const orders = pipeline.plugin("Orders", "source_acme", { stream: "orders", config: { region: "emea" } });
```

The type is the one that the plugin declares. The plugin must be installed on
the server.

A plugin may also do something instead of reading rows, such as starting a job.
That is an `action`, and a pipeline can start with one:

```ts
pipeline.plugin("Refresh", "acme_refresh", { kind: "action", config: { conn_id: "acme" } });
```

### Being told when something fails

```ts
new Pipeline("Orders", {
  hooks: {
    on_failure: "https://ops.example.com/hook",       // the run failed
    on_node_failure: "https://ops.example.com/hook",  // a node failed
  },
});
```

`on_start` and `on_success` work the same way.

### Waits, contracts, shell commands and migrations

`wait` parks a run until a condition holds without holding a concurrency
slot; the server re-checks every `pollInterval` (default 30s) and fails
the node after `timeout` (default 6h). Durations are Go duration strings
or seconds, and any `input` passes through:

```ts
const ready = pipeline.wait("Export landed", { condition: "file_exists", path: "/data/exports/*.csv", pollInterval: "5m", timeout: "4h" });
pipeline.edge(ready, pipeline.sourceFile("Read export", { path: "/data/exports/orders.csv" }));
pipeline.wait("Upstream done", { condition: "pipeline", pipelineId: "nightly-load" });
```

`contractGate` enforces an actually-fine contract: cleared records flow
on, quarantined ones are dropped, and a `reject`/`halt` breach fails the
node. Pass the contract IR, or actually-fine's TypeScript `Contract`:

```ts
const clean = pipeline.contractGate("Orders contract", orders, { contract: ordersContract });
```

`bash` runs a trusted command as the worker's OS user (not a sandbox).
Platform references such as `${param.day}` are refused inside `command`;
pass them through `env` and quote the variable:

```ts
pipeline.bash("Refresh", clean, { command: './refresh.sh "$DAY"', env: { DAY: "${param.day}" } });
```

`migrate` takes the full option set (`keyColumns`, `sourceConnId`,
`targetConnId`, `dialect`, `chunkSize`, `createTable`), and `partition`
splits the copy into ranges copied in parallel, each retried on its own.
A partitioned copy must be an upsert whose `keyColumns` include the
partition column, into a table that already exists:

```ts
pipeline.migrate("Copy events", {
  sourceConnId: "oltp", targetConnId: "dwh", query: "SELECT * FROM events", table: "events",
  mode: "upsert", keyColumns: ["id"],
  partition: { column: "id", strategy: "numeric", boundaries: [0, 1_000_000, 2_000_000], maxParallel: 4 },
});
```

`cursorColumn` makes a copy incremental: after the first full copy, each run
reads the rows at or past the largest value it has seen in that column. It does
not see deleted rows. `cdc` does: it follows a PostgreSQL table through its
change log, which needs `wal_level=logical` at the source.

```ts
pipeline.migrate("New orders", {
  sourceConnId: "crm", targetConnId: "warehouse", query: "SELECT * FROM orders", table: "orders",
  mode: "upsert", keyColumns: ["id"], createTable: true, cursorColumn: "updated_at",
});
pipeline.migrate("Follow orders", {
  sourceConnId: "shop", targetConnId: "warehouse", table: "orders",
  cdc: true, sourceTable: "public.orders", keyColumns: ["id"], createTable: true,
});
```

| Option | Values | What it does |
|---|---|---|
| `cursorNullPolicy` | `"stop"`, `"warn"` | What to do when rows have no value in `cursorColumn`. A later run never reads them |
| `driftPolicy` | `"add"` (default), `"fail"`, `"ignore"` | What to do with a column that the source gained, with `createTable` |
| `deletePolicy` | `"soft_delete"` | Keeps rows that left the source and marks them in `__brokoli_deleted_at` |
| `routeRejects` | `true` | Writes the rows that the target refuses to `<table>_rejects` and goes on |
| `cdcMaxBatch` | a number, 10000 by default | How many changes one run applies |

These options need server 0.29.0.

When several rows of the input have the same `keyColumns`, an upsert writes the
last one. `dedupPolicy: "first"` takes the first instead, and `"fail"` stops the
run before anything is written. It is an option of `sinkDb` too, and needs server
0.34.2.

Every node that reads or writes data takes `retries`, `retryBackoff`,
`retryDelay` (milliseconds), `timeout` (seconds) and `pool`, which puts
it in a named concurrency pool on the server (without it, the pool of
its `connId`). `dbt` takes `vars` as an object (sent as compact JSON
with sorted keys, the string the server reads), `connId`,
`targetSchema`, `outputModel` and an `input`.

## Operating

From the command line, `deploy` takes the file that exports the pipeline, and
`validate`, `compile` and `diff` do too:

```bash
bunx brokoli deploy pipeline.ts --server http://localhost:8090
bunx brokoli deploy pipeline.ts --server http://localhost:8090 --watch
bunx brokoli validate pipeline.ts --server http://localhost:8090
```

`validate` checks the file by itself. With `--server` the server validates it
too, and nothing is saved.

With `--watch` the command stays running and deploys again whenever a file is
saved: the pipeline, or a TypeScript, JavaScript, SQL or YAML file next to it or
below, such as a helper it imports. An error is printed and the watch goes on.

From a program:

```ts
import { Client } from "@tnsor-labs/brokoli";

const client = await Client.fromEnv("http://localhost:8090");
await client.deploy(pipeline); // capability preflight + create-or-update
const run = await client.run("orders");
// client.run("orders", { day: "2026-10-14" })       what ${param.day} reads
// client.run("orders", undefined, { days: 7 })      what the pipeline declares
console.log(await run.wait());
```

`deploy` refuses, before saving anything, a node type the server does
not know or has disabled (its `/api/capabilities` reports both). A pipeline
with steps of a plugin is validated by the server first. From 0.36.0 on, the
server asks the plugin, which may know that a job does not exist or that an
argument is wrong, and `deploy` throws what it says. `{ validate: false }` as
the second argument, or `--skip-validation`, leaves that out.
`await client.validate(pipeline)` returns the errors and warnings without
deploying.

```ts
await client.dryRun("orders");                                   // a preview: up to 10 rows per node, no run recorded
const again = await run.resume({ fromNode: "load" });            // a NEW run; omit fromNode to restart at the failure
await client.backfill("orders", { start: "2026-10-01", end: "2026-10-07" });
```

A dry run executes sources and code, and holds back what could write
outside Brokoli, such as sinks, with everything after it. `backfill`
takes bare dates as whole days (end inclusive), RFC3339 strings or
`Date`s as instants, and `force: true` to re-run succeeded intervals or
backfill a pipeline that never references its interval.

A script can create the connections and variables that your pipelines use:

```ts
await client.saveConnection("warehouse", {                       // creates or replaces
  type: "postgres", host: "db.example.com", port: 5432, schema: "analytics",
  login: "etl", password: process.env.WAREHOUSE_PASSWORD,
  extra: { sslmode: "require" }, maxConcurrent: 4,
});
await client.testConnection("warehouse");                        // { success: true, message: ... }
await client.setVariable("region", "emea");                      // what ${var.region} reads
await client.setVariable("api_key", process.env.API_KEY, { type: "secret" });
```

`extra` holds the settings of the connection's type. Replacing a connection
without `password` keeps the stored one.

On a multi-workspace server, `new Client(url, { workspace })`,
`BROKOLI_WORKSPACE` or the CLI's `--workspace` sends `X-Workspace-ID` on
every request; without it the server uses your default workspace.

`Client.fromEnv` resolves credentials from `BROKOLI_TOKEN`, then from
the credentials file shared with the Python SDK
(`~/.config/brokoli/credentials.json`, `{"servers": {url: token}}`,
XDG- and `BROKOLI_CREDENTIALS`-aware) — a `brokoli auth` login from
either SDK works in both.

`brokoli auth --server <url>` uses device authorization and stores the
result in that shared file. Username/password remains available through
`--username` and `--password`; `--no-browser` prints the confirmation URL
without opening it.

## Module map

| Module | Contents |
| --- | --- |
| `src/pipeline.ts` | `Pipeline`, node factories, typed refs, branching |
| `src/pipe.ts` | `pipe()` — linear-DAG authoring sugar (ADR-034) |
| `src/cast.ts` | `num`/`str`/`bool`/`maybe` — authoring-time scalar coercions (ADR-034) |
| `src/ir.ts` | IR types, normalization, canonical rendering, digests, diffs |
| `src/client.ts` | `Client`, `Run`, deploy/run/backfill/retry, capability preflight |
| `src/resources.ts` | `Secret`/`Variable`/`Param`/`EnvVar`/`Connection` interpolation refs |
| `src/pagination.ts` | API pagination strategies |
| `src/credentials.ts` | the Python-compatible shared credentials store |
| `src/validate.ts` | client-side pipeline validation |
| `src/cli.ts` | `compile`/`validate`/`deploy`/`diff`/`run`/`status`/... over TypeScript and IR files |
| `src/watch.ts` | `deploy --watch`: what counts as a change, and deploying again |
| `src/errors.ts` | `PipelineError`, `APIError` |
| `src/code.ts` | TypeScript function serialization and generated wrapper scripts |
| `src/tasknode.ts` | tasks with named inputs and outputs: `output`, their types, interface and entry module |
| `src/bundle.ts` | the archive that holds the code of a `task` node |
| `src/noderef.ts` | `NodeRef`, a step to connect |
| `src/device.ts` | device authorization and polling |
| `src/testing.ts` | graph assertions, run snapshots, watch, live harness |
| `schema/pipeline-ir-2.3.json`, `schema/task-interface-v1.json` | canonical IR schemas copied from core v0.18.12, used before semantic validation; `bun run check:schema` fails if they differ from that commit and warns if core has moved on |

`expectGraph(pipeline).hasEdge(from, to)` accepts any edge condition;
pass `true` or `false` as the third argument to assert a specific branch.
`watch()` ignores runs started before it was called by default. Pass an
explicit `after` timestamp when coordinating against an earlier trigger.

## Parity with the Python SDK

The canonical-form contract both SDKs implement lives in the core repo
at `docs/schema/ir-canonicalization.md`: normalization steps, canonical
JSON rendering, `sha256:` digests, node-id allocation, schema hints.
Two SDKs producing the same digest for the same pipeline is the whole
point of the IR.

The differential oracle in `tests/differential/` enforces it. Each
fixture exists twice — a `.py` that prints the Python SDK's rendered IR
and digest, and a `.ts` that builds the same pipeline here — and the
runner compares both byte-for-byte:

```sh
BROKOLI_PYTHON=/path/to/venv/bin/python bun test tests/differential
```

The oracle fails loudly when `BROKOLI_PYTHON` is unset (set
`BROKOLI_DIFFERENTIAL=skip` to opt out explicitly). It has already paid
for itself: its first run caught a node-id divergence (`read_a_1` vs
`reada_1`) and a hook-normalization gap, and exposed a branching footgun
in the Python SDK itself.

## Integration tests

`tests/integration/` exercises the client end to end against a live
server: capabilities, deploy (create and update-in-place), run/wait,
logs, node runs, cancel, retry/resume, interval-native backfill,
run-scoped node previews, dry runs, and a wait, contract gate and bash
pipeline end to end. The suite activates when `BROKOLI_SERVER` is
set and skips otherwise; its file-node fixtures assume the server
shares the local filesystem (a dev/demo instance):

```sh
BROKOLI_SERVER=http://localhost:8090 \
BROKOLI_USERNAME=admin BROKOLI_PASSWORD=... bun test tests/integration
```

CI runs it against an older server, v0.31.0, and against a commit of
core that has every feature. To do the same with a server that you built:

```sh
BROKOLI_SERVER=http://127.0.0.1:8090 BROKOLI_TOKEN=test scripts/test-server.sh ./brokoli
```

Every pipeline it deploys carries a unique `ts-itest-*` id and is
deleted afterwards. Credentials also resolve from `BROKOLI_TOKEN` or
the shared credentials file when username/password are not set.

## Releasing

1. Set `version` in `package.json` and merge it to `main`.
2. Push the tag: `git tag v0.2.0 && git push origin v0.2.0`.

`.github/workflows/release.yml` runs the tests and publishes to npm. npm trusts
that workflow, so no token is stored.

## Development

```sh
bun install
bun run typecheck
bun run check:schema
bun test        # unit + differential (differential needs BROKOLI_PYTHON)
```
