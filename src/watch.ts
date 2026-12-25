/** `brokoli deploy --watch`: deploy again whenever a file is saved. */

import { readdir, stat } from "node:fs/promises";
import { dirname, extname, join, resolve } from "node:path";

/** What a pipeline is written in, and the files it usually reads. */
const WATCHED = new Set([".ts", ".mts", ".cts", ".js", ".mjs", ".cjs", ".sql", ".yaml", ".yml"]);

/** How often the files are looked at, in milliseconds. */
const POLL_MS = 500;

/** The watched files below `root`, each with what a save changes of it.
 * Hidden directories and node_modules are left out. */
export async function snapshot(root: string, found = new Map<string, string>()): Promise<Map<string, string>> {
  for (const entry of await readdir(root, { withFileTypes: true }).catch(() => [])) {
    const path = join(root, entry.name);
    if (entry.isDirectory()) {
      if (!entry.name.startsWith(".") && entry.name !== "node_modules") await snapshot(path, found);
    } else if (WATCHED.has(extname(entry.name))) {
      await note(path, found);
    }
  }
  return found;
}

async function note(path: string, found: Map<string, string>): Promise<void> {
  // An editor replaces a file by renaming another over it, so one that was
  // listed can be gone.
  const info = await stat(path).catch(() => undefined);
  if (info) found.set(path, `${info.mtimeMs} ${info.size}`);
}

export function changed(before: Map<string, string>, after: Map<string, string>): boolean {
  return before.size !== after.size || [...after].some(([path, state]) => before.get(path) !== state);
}

/**
 * Calls `deploy`, and again after every change to `file` or to a watched file
 * next to it and below. It does not return.
 *
 * `deploy` should start a process of its own: an imported module stays as it
 * was in this one, so a changed helper would still be the old one.
 */
export async function watch(
  file: string,
  deploy: () => Promise<unknown>,
  pause: (ms: number) => Promise<unknown> = Bun.sleep,
): Promise<never> {
  const path = resolve(file);
  const look = async () => {
    const found = await snapshot(dirname(path));
    await note(path, found); // a compiled pipeline.json is watched by name
    return found;
  };
  let seen = await look();
  await deploy();
  console.error(`Watching ${dirname(path)} (Ctrl+C to stop)`);
  let wait = POLL_MS;
  while (true) {
    await pause(wait);
    const started = performance.now();
    const now = await look();
    // Looking takes at most a tenth of the time, however large the tree is.
    wait = Math.max(POLL_MS, 10 * (performance.now() - started));
    if (changed(seen, now)) await deploy();
    seen = now;
  }
}
