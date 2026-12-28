export type Row = Record<string, unknown>;
export type Options = Record<string, unknown>;
export type MaybePromise<T> = T | Promise<T>;
export type RowKind = 'INSERT' | 'UPDATE_BEFORE' | 'UPDATE_AFTER' | 'DELETE';

export interface PluginConfig extends Options {
  plugin_name: string;
  plugin_input?: string | string[];
  plugin_output?: string;
}

export type PluginSection = readonly PluginConfig[] | Record<string, Options>;

/** Jobs accept the ordered wire format, named blocks or a mix of both. */
export interface JobDefinition {
  env?: Options;
  source: PluginSection;
  transform?: PluginSection;
  sink: PluginSection;
}

export interface JobConfig extends JobDefinition {
  env?: Options;
  source: PluginConfig[];
  transform?: PluginConfig[];
  sink: PluginConfig[];
}

/** An explicit change event keeps CDC metadata separate from user columns. */
export class Change {
  readonly row: Row;
  readonly kind: RowKind;
  constructor(row: Row, kind: RowKind = 'INSERT') {
    this.row = row;
    this.kind = kind;
  }
}

export interface Context {
  readonly baseDir: string;
  readonly signal: AbortSignal;
  readonly jobName: string;
  readonly stage: string;
}

export interface RowContext extends Context {
  kind: RowKind;
  readonly source: string;
  readonly rowNumber: number;
}

export interface Writer {
  write(row: Row, context: RowContext): MaybePromise<void>;
  /** Read a durable position for a replayable source, scoped to the pipeline signature. */
  restore?(name: string, signature: string): MaybePromise<{ offset: number; digest: string } | null>;
  /** Commit this offset and all writes since the previous checkpoint in one transaction. */
  checkpoint?(name: string, signature: string, offset: number, digest: string): MaybePromise<void>;
  /** Flush and check readiness before any writer commits. */
  prepare?(): MaybePromise<void>;
  commit?(): MaybePromise<void>;
  /** Discard staged output or undo a commit if a peer failed. */
  abort?(cause: unknown): MaybePromise<void>;
  close?(): MaybePromise<void>;
}

export type Source = (
  context: Context,
) => MaybePromise<Iterable<Row | Change> | AsyncIterable<Row | Change>>;
export type Transform = (row: Row, context: RowContext) => MaybePromise<Row | null>;
export type Sink = (context: Context) => MaybePromise<Writer>;

export interface Plugins {
  sources?: Record<string, (options: Options) => Source>;
  transforms?: Record<string, (options: Options) => Transform>;
  sinks?: Record<string, (options: Options) => Sink>;
}

export interface RunOptions {
  baseDir?: string;
  signal?: AbortSignal;
  plugins?: Plugins;
  /** Receives Console output one row at a time. */
  print?: (line: string) => MaybePromise<void>;
}

export interface StagePlan {
  id: string;
  type: 'source' | 'transform' | 'sink';
  plugin: string;
  inputs: string[];
  output?: string;
}

export interface JobPlan {
  name: string;
  mode: 'BATCH' | 'STREAMING';
  parallelism: number;
  stages: StagePlan[];
}

export interface StageMetrics {
  received: number;
  emitted: number;
  dropped: number;
}

export interface JobResult {
  name: string;
  rowsRead: number;
  rowsWritten: number;
  rowsReplayed: number;
  checkpoints: number;
  durationMs: number;
  metrics: Record<string, StageMetrics>;
  /** Only Memory sinks collect rows. Other sinks can process unbounded inputs. */
  outputs: Record<string, Row[]>;
}
