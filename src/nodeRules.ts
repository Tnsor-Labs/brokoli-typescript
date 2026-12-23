/** What core refuses in a source_file's `pick` and `after_read` and in a mapped
 * sink, as [config key, message] pairs. Mirrors engine/file_pick.go,
 * engine/file_archive.go and engine/map_sink.go. */

import { posix } from "node:path";

type Config = Record<string, unknown>;
type Problem = [field: string, message: string];

/** The node types whose `map` items are parts of their input. */
export const MAPPABLE_SINKS: ReadonlySet<string> = new Set(["sink_file", "sink_db", "sink_api"]);

export function sourceFileProblems(config: Config): Problem[] {
  return [...pickProblems(config), ...afterReadProblems(config)];
}

function pickProblems({ pick, path }: Config): Problem[] {
  if (pick === undefined || pick === null || pick === "") return [];
  if (pick !== "newest") return [["pick", `pick ${JSON.stringify(pick)} is not supported: use "newest"`]];
  // A variable's value is not known yet, and may hold a slash.
  if (typeof path !== "string" || !path || path.includes("${")) return [];
  const slash = path.lastIndexOf("/");
  if (slash === path.length - 1) return [["path", `path ${JSON.stringify(path)} ends in a slash: name the file to look for`]];
  if (/[*?]/.test(path.slice(0, slash + 1))) {
    return [["path", `path ${JSON.stringify(path)} has a wildcard in a directory: only the file name can be a pattern`]];
  }
  return [];
}

function afterReadProblems({ after_read: after, path }: Config): Problem[] {
  if (after === undefined || after === null) return [];
  if (typeof after !== "object" || Array.isArray(after) || Object.keys(after).some((key) => key !== "move_to")) {
    return [["after_read", "afterRead must be an object with moveTo"]];
  }
  const moveTo = (after as Config).move_to;
  const directory = typeof moveTo === "string" ? moveTo.trim() : "";
  if (!directory) return [["after_read", "afterRead.moveTo must name the directory the file moves to"]];
  if (directory.split("/").includes("..")) return [["after_read", "afterRead.moveTo: '..' is not allowed"]];
  if (
    typeof path === "string" && path && !(directory + path).includes("${") &&
    cleanDirectory(directory) === cleanDirectory(posix.dirname(path))
  ) {
    return [["after_read", `afterRead.moveTo ${JSON.stringify(directory)} is the directory the file is read from`]];
  }
  return [];
}

function cleanDirectory(path: string): string {
  return posix.normalize(path).replace(/(?<=.)\/$/, "");
}

/** Whether a config value, or a key in it, has an `${item.x}`. */
function usesItem(value: unknown): boolean {
  if (typeof value === "string") return /\$\{item\.[^}]*\}/.test(value);
  if (Array.isArray(value)) return value.some(usesItem);
  if (value && typeof value === "object") return Object.entries(value).some((entry) => entry.some(usesItem));
  return false;
}

/** Where a sink_api may use an item's values is left to the server. */
export function mappedSinkProblems(type: string, config: Config): Problem[] {
  const used = Object.keys(config).filter((key) => key !== "map" && usesItem(config[key]));
  if (config.map === undefined) {
    return used.map((key) => [key, `\${item...} in '${key}' needs a map option: only an item has values`]);
  }
  const problems: Problem[] = [];
  if (type === "sink_file") {
    if (config.path && !used.includes("path")) {
      problems.push(["path", "'path' is the same for every item, so each would write over the last; put an item value in it, such as orders_${item.region}.csv"]);
    }
    for (const key of used) {
      if (key !== "path") problems.push([key, "On a mapped sink_file, ${item...} can only be in 'path'"]);
    }
  } else if (type === "sink_db") {
    if (String(config.mode ?? "").trim().toLowerCase() !== "upsert") {
      problems.push(["mode", "A mapped sinkDb needs mode 'upsert': its items commit one by one, so a resumed run writes some of them again"]);
    }
    for (const key of ["create_table", "truncate"]) {
      if (config[key] === true) problems.push([key, `'${key}' cannot be used with map: every item would do it`]);
    }
    for (const key of used) problems.push([key, "A sinkDb takes no ${item...}: a table name cannot come from data"]);
  }
  return problems;
}
