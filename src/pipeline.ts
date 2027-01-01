import { Change } from './types.js';
import { runJob } from './engine.js';
import type {
  Context,
  JobResult,
  MaybePromise,
  PluginConfig,
  Row,
  RowContext,
  RunOptions,
  Source,
  Transform,
} from './types.js';

type Input<T> = Iterable<T> | AsyncIterable<T>;
export type PipelineSource<T> = Input<T> | ((context: Context) => MaybePromise<Input<T>>);
export type Consumer<T> = (row: T, context: RowContext) => MaybePromise<void>;

export interface Pipeline<T extends object> {
  map<U extends object>(project: (row: T, context: RowContext) => MaybePromise<U>): Pipeline<U>;
  filter(predicate: (row: T, context: RowContext) => MaybePromise<boolean>): Pipeline<T>;
  write(destination: PluginConfig | Consumer<T>, options?: RunOptions): Promise<JobResult>;
  collect(options?: RunOptions): Promise<T[]>;
}

/** Build an immutable, typed chain. Each terminal operation runs the same job engine as runJob. */
export function pipeline(input: PipelineSource<Change>): Pipeline<Row>;
export function pipeline<T extends object>(input: PipelineSource<T>): Pipeline<T>;
export function pipeline<T extends object>(input: PipelineSource<T>): Pipeline<T> {
  const source: Source = async function* (context) {
    const rows = typeof input === 'function' ? await input(context) : input;
    for await (const row of rows) yield row instanceof Change ? row : (row as Row);
  };
  return chain<T>(source, []);
}

function chain<T extends object>(source: Source, steps: Transform[]): Pipeline<T> {
  return {
    map<U extends object>(project: (row: T, context: RowContext) => MaybePromise<U>) {
      return chain<U>(source, [...steps, async (row, ctx) => (await project(row as T, ctx)) as Row]);
    },
    filter(predicate) {
      return chain<T>(source, [
        ...steps,
        async (row, ctx) => ((await predicate(row as T, ctx)) ? row : null),
      ]);
    },
    async write(destination, options = {}) {
      const plugins = options.plugins;
      const transform = steps.map((_, i) => ({ plugin_name: 'PipelineStep' + i }));
      return runJob(
        {
          source: [{ plugin_name: 'PipelineInput' }],
          transform,
          sink: [typeof destination === 'function' ? { plugin_name: 'PipelineOutput' } : destination],
        },
        {
          ...options,
          plugins: {
            sources: { ...plugins?.sources, PipelineInput: () => source },
            transforms: {
              ...plugins?.transforms,
              ...Object.fromEntries(steps.map((step, i) => [transform[i]!.plugin_name, () => step])),
            },
            sinks: {
              ...plugins?.sinks,
              ...(typeof destination === 'function'
                ? {
                    PipelineOutput: () => () => ({
                      write: (row: Row, ctx: RowContext) => destination(row as T, ctx),
                    }),
                  }
                : {}),
            },
          },
        },
      );
    },
    async collect(options) {
      const result = await this.write({ plugin_name: 'Memory' }, options);
      return result.outputs.result as T[];
    },
  };
}

export type { Input as PipelineInput };
