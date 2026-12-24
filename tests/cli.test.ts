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
