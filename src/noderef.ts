import type { Pipeline } from "./pipeline";

/** A step of a pipeline, to connect to another one. */
export class NodeRef {
  constructor(
    readonly nodeId: string,
    readonly pipeline: Pipeline,
    readonly kind: string = "node",
    /** The output of a task that this is, when the task names them. */
    readonly port: string = "",
  ) {}
  /** Draw an edge to `target` and return it, enabling a.then(b).then(c). */
  then<T extends NodeRef>(target: T): T {
    this.pipeline.edge(this, target);
    return target;
  }
  connect<T extends NodeRef>(target: T): T {
    return this.then(target);
  }
  fanOut(...targets: NodeRef[]): NodeRef[] {
    for (const target of targets) this.pipeline.edge(this, target);
    return targets;
  }
}
