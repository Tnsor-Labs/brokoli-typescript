/** The server, which asks its plugins, validates a pipeline that uses them. */

import { afterEach, expect, test } from "bun:test";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client } from "../src/client";
import { Pipeline } from "../src/pipeline";

const REFUSED = { valid: false, errors: ["there is no job nightly", "no licence"], warnings: ["jobs are going away"] };

let server: ReturnType<typeof Bun.serve> | undefined;
afterEach(() => server?.stop(true));

/** A server whose validation answers with `answer`, and what it was sent. */
function serve(answer: () => Response) {
  const seen: { path: string; body?: any }[] = [];
  server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch: async (request) => {
      const path = new URL(request.url).pathname;
      if (path === "/api/capabilities") return Response.json({ supported_ir_versions: ["2.0", "2.1", "2.2", "2.3"], pipeline_upsert: true });
      seen.push({ path, body: request.method === "GET" ? undefined : await request.json() });
      return path === "/api/pipelines/validate" ? answer() : Response.json({ id: "1" });
    },
  });
  return { seen, url: `http://127.0.0.1:${server.port}`, client: new Client(`http://127.0.0.1:${server.port}`, { apiKey: "k" }) };
}

function jobs(): Pipeline {
  const p = new Pipeline("Jobs", { pipelineId: "jobs" });
  p.plugin("Load", "acme_job", { kind: "action", config: { job: "nightly" } });
  return p;
}

const SAVE = "/api/pipelines/by-pipeline-id/jobs";
const VALIDATE = "/api/pipelines/validate";

test("a deploy stops at what a plugin says, unless validation is left out", async () => {
  const { seen, client } = serve(() => Response.json(REFUSED));
  await expect(client.deploy(jobs())).rejects.toThrow("there is no job nightly; no licence");
  expect(seen).toEqual([{ path: VALIDATE, body: jobs().toJSON() }]);
  await client.deploy(jobs(), { validate: false });
  expect(seen.map((s) => s.path)).toEqual([VALIDATE, SAVE]);
});

test("no answer does not stop a deploy", async () => {
  for (const answer of [() => new Response("no", { status: 404 }), () => Response.json({ message: "hello" })]) {
    const { seen, client } = serve(answer);
    await client.deploy(jobs());
    expect(seen.map((s) => s.path)).toEqual([VALIDATE, SAVE]);
    server?.stop(true);
  }
});

test("a pipeline without plugins is not sent for it", async () => {
  const { seen, client } = serve(() => Response.json(REFUSED));
  const p = new Pipeline("Jobs", { pipelineId: "jobs" });
  p.sinkFile("Out", p.sourceFile("In", { path: "/tmp/a.csv" }), { path: "/tmp/b.csv" });
  await client.deploy(p);
  expect(seen.map((s) => s.path)).toEqual([SAVE]);
});

test("validate returns warnings, also of an older server that has none", async () => {
  expect(await serve(() => Response.json(REFUSED)).client.validate(jobs())).toEqual(REFUSED);
  server?.stop(true);
  const older = serve(() => Response.json({ valid: true, errors: [] }));
  expect(await older.client.validate(jobs())).toEqual({ valid: true, errors: [], warnings: [] });
});

test("the command asks the server that it is given", async () => {
  const { seen, url } = serve(() => Response.json(REFUSED));
  const file = join(await mkdtemp(join(tmpdir(), "brokoli-")), "jobs.json");
  await Bun.write(file, JSON.stringify(jobs().toJSON()));
  const run = async (...args: string[]) => {
    const process = Bun.spawn(["bun", "run", `${import.meta.dir}/../src/cli.ts`, ...args], {
      env: { PATH: Bun.env.PATH, HOME: "/nonexistent", BROKOLI_SERVER: url, BROKOLI_TOKEN: "k" },
      stdout: "pipe",
      stderr: "pipe",
    });
    return { stderr: await new Response(process.stderr).text(), code: await process.exited };
  };
  // Without the option it works offline, wherever the environment points.
  expect(await run("validate", file)).toEqual({ stderr: "", code: 0 });
  expect(seen).toEqual([]);
  expect(await run("validate", file, "--server", url)).toEqual({
    stderr: "[error] there is no job nightly\n[error] no licence\n[warning] jobs are going away\n",
    code: 1,
  });
  expect((await run("deploy", file)).code).toBe(1);
  expect(await run("deploy", "--skip-validation", file)).toEqual({ stderr: "", code: 0 });
  expect(seen.map((s) => s.path)).toEqual([VALIDATE, VALIDATE, SAVE]);
});
