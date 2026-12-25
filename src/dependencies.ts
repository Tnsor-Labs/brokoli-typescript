/** What a pipeline waits for, or is started by: other pipelines. */

import { PipelineError } from "./errors";

/** A pipeline by its `pipelineId`, or the Pipeline itself. */
export type PipelineReference = string | { readonly pipelineId: string };

/** Another pipeline that this one depends on, and how. It must be in the same
 * workspace.
 *
 * A dependency holds this pipeline back: a run is `blocked` unless the other's
 * most recent run ended in `state`. With `trigger` it starts this pipeline
 * instead, each time a run of the other ends in `state`, and does not hold back
 * a run that is started in another way. */
export type Dependency = {
  pipeline: PipelineReference;
  /** `completed` is however it ended. Default: `succeeded`. */
  state?: "succeeded" | "completed" | "failed";
  /** How many seconds ago that run may have finished. Default: any time. Not
   * with `trigger`, which starts the pipeline as soon as the run ends. */
  within?: number;
  trigger?: boolean;
  /** With `trigger`: start this pipeline although it is not enabled. */
  whenPaused?: boolean;
};

/** One entry of `dependency_rules`. */
export type DependencyRule = {
  pipeline_id: string;
  state: string;
  mode: "gate" | "trigger";
  within_seconds?: number;
  when_paused?: boolean;
};

const STATES = ["succeeded", "completed", "failed"];

function referenceId(reference: PipelineReference): string {
  const id = typeof reference === "string" ? reference : reference?.pipelineId;
  if (typeof id !== "string" || !id) throw new PipelineError("A dependency is a pipelineId or a Pipeline");
  return id;
}

function rule(dependency: Dependency): DependencyRule {
  const { state = "succeeded", within = 0, trigger = false, whenPaused = false } = dependency;
  if (!STATES.includes(state)) {
    throw new PipelineError(`A dependency's state must be one of ${STATES.join(", ")}, got ${JSON.stringify(state)}`);
  }
  if (whenPaused && !trigger) throw new PipelineError("A dependency's whenPaused needs trigger: only a trigger starts a pipeline");
  if (!Number.isInteger(within) || within < 0) throw new PipelineError("A dependency's within is a whole number of seconds");
  if (trigger && within) throw new PipelineError("A dependency's within has no effect with trigger: a trigger never holds a run back");
  return {
    pipeline_id: referenceId(dependency.pipeline),
    state,
    mode: trigger ? "trigger" : "gate",
    ...(within ? { within_seconds: within } : {}),
    ...(whenPaused ? { when_paused: true } : {}),
  };
}

/** The two fields that `dependsOn` compiles to. A plain name is a gate on
 * success, and anything else is a rule.
 *
 * The server uses one of the entries that name the same pipeline and ignores the
 * rest, so a gate and a trigger on one pipeline would be only one of them. */
export function compileDependencies(name: string, dependsOn: Array<PipelineReference | Dependency>): { ids: string[]; rules: DependencyRule[] } {
  const ids: string[] = [];
  const rules: DependencyRule[] = [];
  for (const upstream of dependsOn) {
    if (typeof upstream === "object" && upstream !== null && "pipeline" in upstream) rules.push(rule(upstream));
    else ids.push(referenceId(upstream));
  }
  const seen = new Set<string>();
  for (const id of [...ids, ...rules.map((r) => r.pipeline_id)]) {
    if (seen.has(id)) {
      throw new PipelineError(`Pipeline ${JSON.stringify(name)} depends on ${JSON.stringify(id)} more than once. The server uses only one of the entries, so keep the one you mean`);
    }
    seen.add(id);
  }
  return { ids, rules };
}
