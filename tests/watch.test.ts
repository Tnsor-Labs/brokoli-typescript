import { mkdir, mkdtemp, rm, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { expect, test } from "bun:test";
import { snapshot, watch } from "../src/watch";

let clock = Date.now() / 1000;
/** Writes a file so that it counts as changed, however fast the test is. */
async function save(path: string, text: string): Promise<void> {
  await writeFile(path, text);
  clock += 1;
  await utimes(path, clock, clock);
}

const folder = () => mkdtemp(join(tmpdir(), "brokoli-watch-"));

/** How often a watch of `file` deploys while `steps` happen one by one. */
async function deploysDuring(file: string, ...steps: (() => Promise<unknown>)[]): Promise<number> {
  let count = 0;
  const pause = async () => {
    const step = steps.shift();
    if (!step) throw new Error("stopped");
    await step();
  };
  await expect(watch(file, async () => void count++, pause)).rejects.toThrow("stopped");
  return count;
}

const nothing = async () => {};

test("a save deploys again, and nothing else does", async () => {
  const dir = await folder();
  const file = join(dir, "orders.ts");
  await save(file, "1");
  expect(await deploysDuring(file, nothing, nothing)).toBe(1);
  expect(await deploysDuring(file, () => save(file, "2"), nothing)).toBe(2);
  expect(await deploysDuring(file, () => save(join(dir, "out.csv"), "written by a run"))).toBe(1);
});

test("a saved, new or removed helper deploys the pipeline", async () => {
  const dir = await folder();
  const file = join(dir, "orders.ts");
  await mkdir(join(dir, "lib"));
  await save(file, "1");
  await save(join(dir, "lib", "shared.ts"), "1");
  expect(
    await deploysDuring(
      file,
      () => save(join(dir, "lib", "shared.ts"), "2"),
      () => save(join(dir, "orders.sql"), "SELECT 1"),
      () => rm(join(dir, "orders.sql")),
    ),
  ).toBe(4);
});

test("a compiled pipeline is watched, and the JSON beside it is not", async () => {
  const dir = await folder();
  const file = join(dir, "pipeline.json");
  await save(file, "{}");
  expect(await deploysDuring(file, () => save(file, "{ }"), () => save(join(dir, "data.json"), "[]"))).toBe(2);
});

test("what tools write is not watched", async () => {
  const dir = await folder();
  for (const name of [".git", "node_modules"]) {
    await mkdir(join(dir, name));
    await save(join(dir, name, "x.ts"), "");
  }
  await save(join(dir, "orders.ts"), "");
  expect([...(await snapshot(dir)).keys()].map((path) => basename(path))).toEqual(["orders.ts"]);
});

test("the command deploys what was saved, and survives a file with an error", async () => {
  const dir = await folder();
  const file = join(dir, "orders.ts");
  const helper = join(dir, "paths.ts");
  const source = `import { Pipeline } from ${JSON.stringify(`${import.meta.dir}/../src/index.ts`)};
import { path } from "./paths";
export const p = new Pipeline("orders", { pipelineId: "orders" });
p.sinkFile("Save", p.sourceFile("Load", { path }), { path: "/data/out.csv" });
`;
  await save(helper, `export const path = "/data/1.csv";`);
  await save(file, source);

  const paths: string[] = [];
  const workspaces = new Set<string | null>();
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    async fetch(request) {
      if (request.method === "GET") return Response.json({ supported_ir_versions: ["2.0"], pipeline_upsert: true });
      const ir = (await request.json()) as { nodes: { config: { path: string } }[] };
      paths.push(ir.nodes[0]!.config.path);
      workspaces.add(request.headers.get("X-Workspace-ID"));
      return Response.json({ id: "1", ...ir });
    },
  });
  const cli = Bun.spawn(
    ["bun", "run", `${import.meta.dir}/../src/cli.ts`, "deploy", file, "--watch", "--workspace", "ws-1"],
    {
      env: { PATH: Bun.env.PATH, HOME: "/nonexistent", BROKOLI_SERVER: `http://127.0.0.1:${server.port}`, BROKOLI_TOKEN: "k" },
      stdout: "ignore",
      stderr: "pipe",
    },
  );
  let stderr = "";
  const reading = (async () => {
    for await (const chunk of cli.stderr) stderr += new TextDecoder().decode(chunk);
  })();
  const until = async (what: string, met: () => boolean) => {
    for (let i = 0; i < 200 && !met(); i++) await Bun.sleep(50);
    if (!met()) throw new Error(`timed out waiting for ${what}: ${JSON.stringify(paths)}\n${stderr}`);
  };
  try {
    await until("the first deploy", () => paths.length === 1 && stderr.includes("Watching"));
    await save(helper, `export const path = "/data/2.csv";`);
    await until("the changed helper", () => paths.length === 2);
    await save(file, "export const = ;");
    await until("the error", () => /error|unexpected/i.test(stderr));
    await save(file, source);
    await until("the corrected file", () => paths.length === 3);
  } finally {
    cli.kill();
    await cli.exited;
    await reading;
    server.stop(true);
  }
  expect(paths).toEqual(["/data/1.csv", "/data/2.csv", "/data/2.csv"]);
  expect([...workspaces]).toEqual(["ws-1"]);
}, 30_000);
