import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test } from "bun:test";

/** Runs the command against a server that answers every request with answer. */
async function run(args: string[], answer: (request: Request) => Response | Promise<Response>) {
  const server = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: answer });
  try {
    const process = Bun.spawn(["bun", "run", `${import.meta.dir}/../src/cli.ts`, ...args], {
      env: { PATH: Bun.env.PATH, HOME: "/nonexistent", BROKOLI_SERVER: `http://127.0.0.1:${server.port}`, BROKOLI_API_KEY: "k" },
      stdout: "pipe",
      stderr: "pipe",
    });
    const [stdout, stderr, code] = await Promise.all([
      new Response(process.stdout).text(),
      new Response(process.stderr).text(),
      process.exited,
    ]);
    return { stdout, stderr, code };
  } finally {
    server.stop(true);
  }
}

test("a parameter's value may hold an equals sign", async () => {
  let sent: any;
  const { code, stderr } = await run(["run", "orders", "--param=filter=a=b", "--param=empty="], async (request) => {
    if (request.method === "GET") return Response.json([{ id: "1", pipeline_id: "orders", name: "orders" }]);
    sent = await request.json();
    return Response.json({ id: "r1" });
  });
  expect(stderr).toBe("");
  expect(code).toBe(0);
  expect(sent.params).toEqual({ filter: "a=b", empty: "" });
});

test("a refusal is printed with the server's reason", async () => {
  const { code, stderr } = await run(["status", "r1"], () => Response.json({ error: "you may not read runs" }, { status: 403 }));
  expect(code).toBe(1);
  expect(stderr).toContain("403: you may not read runs");
});

test("declared parameters are sent as JSON, or as text", async () => {
  let sent: any;
  const args = ["run", "orders", "--parameter=days=7", "--parameter=region=eu", '--parameter=code="7"'];
  const { code, stderr } = await run(args, async (request) => {
    if (request.method === "GET") return Response.json([{ id: "1", pipeline_id: "orders", name: "Orders" }]);
    sent = await request.json();
    return Response.json({ id: "run-1" });
  });
  expect({ code, stderr }).toEqual({ code: 0, stderr: "" });
  expect(sent).toEqual({ parameters: { days: 7, region: "eu", code: "7" } });
});

/** A file with `source`, which can import the SDK as "sdk". */
async function file(name: string, source: string): Promise<string> {
  const path = `${await mkdtemp(join(tmpdir(), "brokoli-cli-"))}/${name}`;
  await Bun.write(path, source.replace('"sdk"', JSON.stringify(`${import.meta.dir}/../src/index.ts`)));
  return path;
}

const PIPELINE_FILE = `import { Pipeline } from "sdk";
function make(id: string) {
  const p = new Pipeline(id, { pipelineId: id });
  p.sinkFile("Save", p.sourceFile("Load", { path: "/data/in.csv" }), { path: "/data/out.csv" });
  return p;
}
export const orders = make("orders");
export const stock = make("stock");
export default orders;
export const other = { retries: 3 };
const notExported = make("hidden");
`;

test("a TypeScript file deploys the pipelines it exports, each once", async () => {
  const saved: string[] = [];
  const { code, stderr } = await run(["deploy", await file("pipelines.ts", PIPELINE_FILE)], async (request) => {
    if (request.method === "GET") return Response.json({ supported_ir_versions: ["2.0"], pipeline_upsert: true });
    saved.push(((await request.json()) as any).pipeline_id);
    return Response.json({ id: "1" });
  });
  expect({ code, stderr }).toEqual({ code: 0, stderr: "" });
  expect(saved.sort()).toEqual(["orders", "stock"]);
});

test("a file without a pipeline, and one that is not valid, are refused", async () => {
  const none = () => Response.json({});
  const empty = await run(["deploy", await file("empty.ts", "export const x = 1;")], none);
  expect(empty.code).toBe(1);
  expect(empty.stderr).toContain("exports no pipeline");

  const broken = 'import { Pipeline } from "sdk";\nexport const p = new Pipeline("p");\np.sourceDb("Load", {});\nexport const q = new Pipeline("q");\nq.sourceFile("Load", { path: "/x.csv" });\n';
  const invalid = await run(["validate", await file("broken.ts", broken)], none);
  expect(invalid.code).toBe(1);
  expect(invalid.stderr).toContain("Load");
});

test("a compiled file still works", async () => {
  const source = await file("pipelines.ts", PIPELINE_FILE.replace('export const stock = make("stock");', ""));
  const none = () => Response.json({});
  const compiled = await run(["compile", source], none);
  expect(compiled.code).toBe(0);
  const again = await run(["compile", await file("pipeline.json", compiled.stdout)], none);
  expect(again.stdout).toBe(compiled.stdout);
});
