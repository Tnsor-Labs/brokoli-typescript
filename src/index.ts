/** Brokoli TypeScript SDK: author pipelines as plain TypeScript, compile
 * them to the same IR the Python SDK emits, and operate runs against a
 * Brokoli server. See tests/differential for the cross-SDK oracle. */

export { APIError, PipelineError } from "./errors";
export {
  JS_WRAPPER_VERSION,
  filterScript,
  functionSource,
  helpersPreamble,
  mapScript,
  sensorScript,
  sinkScript,
  sourceScript,
  taskScript,
  validateScript,
} from "./code";
export type {
  Helpers,
  OutputRows,
  Row,
  RowMapper,
  RowPredicate,
  SensorFunction,
  SinkFunction,
  SourceFunction,
  TaskFunction,
  TaskOutput,
  TaskRows,
  ValidateFunction,
  ValidateResult,
} from "./code";
export {
  NODE_TYPE_CAPABILITIES,
  canonicalJSON,
  diffIR,
  irDigest,
  normalizeIR,
  renderIR,
  requiredExecutionFeatures,
} from "./ir";
export type { Capability, Config, Edge, IRNode, Json, PipelineIR } from "./ir";
export { add, and, caseWhen, coalesce, column, concat, divide, eq, gt, gte, isNull, literal, lt, lte, multiply, neq, not, or, subtract } from "./expression";
export type { Expression } from "./expression";
export { buildTaskInterface, datasetSchema, joinDatasetSchema, parameter, projectDatasetSchema, schema } from "./schema";
export type { BptdType, DatasetColumn, DatasetSchema, ParameterDeclaration, RecordField, RecordFieldSpec, TaskInterface, TaskPort } from "./schema";
export {
  ArtifactRef,
  CollectionRef,
  ConditionRef,
  DatasetRef,
  NodeRef,
  Pipeline,
  ScalarRef,
} from "./pipeline";
export type {
  ApplyPipelinesOptions,
  BashOptions,
  ContractInput,
  DedupPolicy,
  Duration,
  Hook,
  HookInput,
  MapOptions,
  MigratePartition,
  NodeMap,
  Overlap,
  PipelineOptions,
  PluginOptions,
  PoolOption,
  RetryOptions,
  TaskOptions,
  TaskNodeOptions,
  WaitCondition,
} from "./pipeline";
export type { Dependency, PipelineReference } from "./dependencies";
export { OutputRef, output } from "./tasknode";
export type { FileInfo, InputOf, NamedResult, OutputPort, OutputRefs, TaskOutputs } from "./tasknode";
export type { TaskBundle } from "./bundle";
export { pipe } from "./pipe";
export { bool, maybe, num, str } from "./cast";
export { Connection, EnvVar, InterpolationRef, Param, ResourceRef, Secret, Variable } from "./resources";
export {
  PaginationStrategy,
  cursorPages,
  linkHeaderPages,
  nextLinkPages,
  numberedPages,
  offsetPages,
} from "./pagination";
export { credentialsPath, forgetToken, loadToken, storeToken } from "./credentials";
export { highThroughput, publicApiSafe, strict } from "./executionProfiles";
export { deviceLogin, pollForToken, requestDeviceAuthorization } from "./device";
export type { DeviceGrant, DeviceLoginOptions } from "./device";
export { Client, Run, TERMINAL_RUN_STATUSES, login } from "./client";
export type { Capabilities, ClientOptions, ConnectionSettings, ServerValidation, VariableType } from "./client";
export { validatePipeline } from "./validate";
export type { ValidationIssue, ValidationResult } from "./validate";
export { expectGraph, livePipeline, snapshotRun, watch } from "./testing";
export { GraphExpectation } from "./testing";
