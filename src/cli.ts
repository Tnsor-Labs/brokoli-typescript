#!/usr/bin/env bun
/**
 * The SDK CLI. Operates on TypeScript files that export pipelines, on
 * compiled IR files (JSON), and on a Brokoli server; auth resolution mirrors the Python CLI: --api-key beats
 * BROKOLI_TOKEN beats the shared credentials file.
 */

import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { Client, login } from "./client";
import { deviceLogin } from "./device";
import { canonicalJSON, irDigest, normalizeIR } from "./ir";
import type { PipelineIR } from "./ir";
import { diffIR } from "./ir";
import { Pipeline } from "./pipeline";
import { validatePipeline } from "./validate";
import { watch } from "./watch";

const argv = Bun.argv.slice(2);
const command = argv.shift();

function flag(name: string, fallback = ""): string {
  const index = argv.indexOf(name);
  if (index < 0) return fallback;
  const value = argv[index + 1];
  argv.splice(index, value?.startsWith("-") ? 1 : 2);
  return value?.startsWith("-") ? fallback : value || fallback;
}

/** The name=value of every flag that starts with `prefix`, or undefined. Only
 * the first "=" separates: the value may hold more. */
function pairs(prefix: string): [string, string][] | undefined {
  const found = argv
    .filter((x) => x.startsWith(prefix))
    .map((x): [string, string] => {
      const [name, ...value] = x.slice(prefix.length).split("=");
      return [name!, value.join("=")];
    });
  return found.length ? found : undefined;
}

function jsonOrText(value: string): unknown {
  try {
    return JSON.parse(value);
  } catch {
    return value;
  }
}

function usage(): void {
  console.error("Usage: brokoli compile|validate|deploy|diff|run|status|logs|cancel|retry|backfill|dry-run|auth ... [--workspace ID]\n       brokoli deploy FILE --watch   deploy again whenever a file is saved\n       brokoli validate FILE --server URL   have the server validate it too, and its plugins");
}

if (!command) {
  usage();
  process.exit(2);
}

const namesServer = argv.includes("--server");
const server = flag("--server", process.env.BROKOLI_SERVER || "http://localhost:8080");
const apiKey = flag("--api-key", process.env.BROKOLI_TOKEN);
// --workspace beats BROKOLI_WORKSPACE; sent as X-Workspace-ID.
const workspace = flag("--workspace", process.env.BROKOLI_WORKSPACE) || undefined;

async function client(): Promise<Client> {
  return apiKey ? new Client(server, { apiKey, workspace }) : Client.fromEnv(server, { workspace });
}

/** The pipelines of a file: those that a TypeScript or JavaScript module
 * exports, or the one that a compiled JSON file holds. */
async function readPipelines(file: string): Promise<Pipeline[]> {
  if (!/\.[cm]?[jt]s$/.test(file)) return [asPipeline(JSON.parse(await readFile(file, "utf8")))];
  const exported = Object.values(await import(pathToFileURL(resolve(file)).href));
  // One pipeline may be exported under two names. It is told by its shape,
  // because the file may import another copy of this package.
  const pipelines = [...new Set(exported)].filter(
    (value): value is Pipeline =>
      typeof (value as Pipeline)?.toJSON === "function" && typeof (value as Pipeline).pipelineId === "string",
  );
  if (!pipelines.length) throw new Error(`${file} exports no pipeline. Write: export const pipeline = new Pipeline(...)`);
  return pipelines;
}

/** Wrap a compiled IR file so client methods that take a Pipeline can
 * operate on it without re-authoring. */
function asPipeline(ir: PipelineIR): Pipeline {
  const pipeline = new Pipeline(ir.name || "pipeline", { pipelineId: ir.pipeline_id });
  pipeline.toJSON = () => ir;
  return pipeline;
}

try {
  if (command === "auth") {
    const username = flag("--username");
    const password = flag("--password");
    if ((username && !password) || (!username && password)) throw new Error("--username and --password must be used together");
    if (username && password) {
      await login(server, username, password);
      console.log(`Token stored for ${server}`);
    } else {
      const noBrowser = argv.includes("--no-browser");
      await deviceLogin(server, {
        openBrowser: !noBrowser,
        echo: (line) => process.stdout.write(`${line}\n`),
      });
    }
  } else if (command === "deploy" && argv.includes("--watch")) {
    const file = argv.find((x) => !x.startsWith("-"));
    if (!file) throw new Error("deploy --watch requires a file");
    const again = [process.execPath, ...process.execArgv, Bun.main, ...Bun.argv.slice(2).filter((x) => x !== "--watch")];
    await watch(file, () => Bun.spawn(again, { stdio: ["inherit", "inherit", "inherit"] }).exited);
  } else if (command === "compile" || command === "validate" || command === "deploy" || command === "diff") {
    const validate = !argv.includes("--skip-validation");
    if (!validate) argv.splice(argv.indexOf("--skip-validation"), 1);
    const pipelines = await readPipelines(argv[0] || "pipeline.json");
    let valid = true;
    for (const pipeline of pipelines) {
      if (command === "compile") {
        const ir = pipeline.toJSON();
        console.log(canonicalJSON(normalizeIR(ir)));
        console.error(irDigest(ir));
      } else if (command === "validate") {
        const result = validatePipeline(pipeline);
        for (const issue of [...result.errors, ...result.warnings]) {
          console.error(`[${issue.severity}] ${issue.nodeName}: ${issue.message}`);
        }
        valid &&= result.valid;
        if (result.valid && namesServer) {
          const answer = await (await client()).validate(pipeline);
          for (const message of answer.errors) console.error(`[error] ${message}`);
          for (const message of answer.warnings) console.error(`[warning] ${message}`);
          valid &&= answer.valid;
        }
      } else if (command === "deploy") {
        console.log(JSON.stringify(await (await client()).deploy(pipeline, { validate }), null, 2));
      } else {
        const api = await client();
        const ir = pipeline.toJSON();
        const remote = await api.pipeline(ir.pipeline_id || ir.name);
        console.log(diffIR(ir, await api.request(`/api/pipelines/${encodeURIComponent(remote.id)}`)));
      }
    }
    if (!valid) process.exit(1);
  } else if (command === "run") {
    const api = await client();
    const params = pairs("--param=");
    const parameters = pairs("--parameter=")?.map(([name, value]) => [name, jsonOrText(value)]);
    console.log((await api.run(argv[0], params && Object.fromEntries(params), parameters && Object.fromEntries(parameters))).id);
  } else if (command === "status") {
    console.log(JSON.stringify(await (await client()).runHandle(argv[0]).detail(), null, 2));
  } else if (command === "logs") {
    console.log(JSON.stringify(await (await client()).runHandle(argv[0]).logs(), null, 2));
  } else if (command === "cancel") {
    console.log(JSON.stringify(await (await client()).runHandle(argv[0]).cancel(), null, 2));
  } else if (command === "retry") {
    // resume() returns a handle for the NEW run the server created.
    const fromNode = flag("--from-node") || undefined;
    console.log((await (await client()).resume(argv[0], { fromNode })).id);
  } else if (command === "backfill") {
    const start = flag("--start");
    const end = flag("--end");
    const force = argv.includes("--force");
    if (force) argv.splice(argv.indexOf("--force"), 1);
    if (!start || !end) throw new Error("backfill requires --start and --end");
    console.log(JSON.stringify(await (await client()).backfill(argv[0], { start, end, force }), null, 2));
  } else if (command === "dry-run") {
    console.log(JSON.stringify(await (await client()).dryRun(argv[0]), null, 2));
  } else {
    usage();
    process.exit(2);
  }
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exit(1);
}
