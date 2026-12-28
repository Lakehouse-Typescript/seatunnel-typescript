import { once } from 'node:events';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { sourceColumns, outputColumns, type Columns } from './columns.js';
import { settings, type CheckpointSettings } from './checkpoint.js';
import { normalizeConfig, parseConfig } from './config.js';
import { failure, invalid, SeaTunnelError } from './errors.js';
import { fileSink, fileSource } from './files.js';
import { jdbcSink, jdbcSource } from './jdbc.js';
import { httpSource } from './http.js';
import { fakeSource, memorySource } from './sources.js';
import { sql } from './sql.js';
import { transforms } from './transforms.js';
import type {
  JobDefinition,
  JobPlan,
  Options,
  PluginConfig,
  Row,
  RunOptions,
  Sink,
  Source,
  StagePlan,
  Transform,
} from './types.js';
import { integer, nonempty, only, stringifyJson } from './values.js';

export interface Compiled {
  plan: JobPlan;
  checkpoint: CheckpointSettings | undefined;
  sources: Map<StagePlan, Source>;
  transforms: Map<StagePlan, Transform>;
  sinks: Map<StagePlan, Sink>;
  consumers: Map<string, StagePlan[]>;
  outputs: Map<string, Row[]>;
}

function resolvePlugin<T>(
  builtins: Record<string, T>,
  extra: Record<string, T> | undefined,
  name: string,
): T {
  const matches = [...Object.entries(builtins), ...Object.entries(extra ?? {})].filter(
    ([key]) => key.toLowerCase() === name.toLowerCase(),
  );
  if (!matches.length) invalid('Unknown plugin ' + name);
  if (matches.length > 1) invalid('Conflicting plugin registrations for ' + name);
  return matches[0]![1]!;
}

async function printLine(line: string) {
  if (!process.stdout.write(line + '\n')) await once(process.stdout, 'drain');
}

export function compile(input: unknown, options: RunOptions): Compiled {
  const job = typeof input === 'string' ? parseConfig(input) : normalizeConfig(input);
  const env = job.env ?? {};
  only(env, ['job.mode', 'job.name', 'parallelism', 'checkpoint.interval', 'checkpoint.rows']);
  const checkpoint = settings(job, resolve(options.baseDir ?? '.'));
  const mode = nonempty(env['job.mode'] ?? 'BATCH', 'job.mode').toUpperCase();
  if (mode !== 'BATCH' && mode !== 'STREAMING') invalid('Expected BATCH or STREAMING for job.mode');
  const name = nonempty(env['job.name'] ?? 'SeaTunnel', 'job.name');
  const parallelism = integer(env.parallelism ?? 1, 'parallelism', 1, 65536);
  const stages: StagePlan[] = [];
  const sources = new Map<StagePlan, Source>();
  const steps = new Map<StagePlan, Transform>();
  const sinks = new Map<StagePlan, Sink>();
  const consumers = new Map<string, StagePlan[]>();
  const outputs = new Map<string, Row[]>();
  const destinations = new Set<string>();
  const databases = new Set<string>();
  const dbPath = (opts: Options) =>
    resolve(options.baseDir ?? '.', String(opts.url).slice('jdbc:sqlite:'.length));
  const datasets = new Map<string, Columns>();
  const complete = new Set<string>();
  const plugins = options.plugins;
  let previous: string | undefined;
  let database: StagePlan | undefined;

  function memory(config: Options): Sink {
    only(config, ['name']);
    const key = nonempty(config.name ?? 'result', 'Memory name');
    if (outputs.has(key)) invalid('Duplicate Memory sink name ' + key);
    const rows: Row[] = [];
    outputs.set(key, rows);
    return () => ({
      write(row) {
        rows.push(structuredClone(row));
      },
    });
  }

  function consoleSink(config: Options): Sink {
    only(config, ['log.print.data']);
    const show = config['log.print.data'] ?? true;
    if (typeof show !== 'boolean') invalid('log.print.data must be boolean');
    const print = options.print ?? printLine;
    return () => ({
      write(row) {
        if (show) return print(stringifyJson(row));
      },
    });
  }

  function add(type: StagePlan['type'], configs: PluginConfig[]) {
    for (const [index, config] of configs.entries()) {
      const { plugin_name: plugin, plugin_input: input, plugin_output: output, ...opts } = config;
      const id = type + '[' + index + '].' + plugin;
      try {
        const inputs = type === 'source' ? [] : input === undefined ? [previous!] : [input].flat();
        if (new Set(inputs).size !== inputs.length) invalid('Duplicate plugin_input');
        const stage: StagePlan = { id, type, plugin, inputs };
        for (const key of inputs) {
          const downstream = consumers.get(key);
          if (!downstream) invalid('Unknown upstream dataset ' + key);
          downstream.push(stage);
        }
        if (type !== 'sink') {
          previous = output ?? id;
          if (consumers.has(previous)) invalid('Duplicate plugin_output ' + previous);
          stage.output = previous;
          consumers.set(previous, []);
        }
        if (type === 'source') {
          const source = resolvePlugin<(o: Options) => Source>(
            {
              FakeSource: (o) => fakeSource(o, parallelism),
              Memory: memorySource,
              LocalFile: fileSource,
              Http: httpSource,
              Jdbc: jdbcSource,
            },
            plugins?.sources,
            plugin,
          );
          sources.set(stage, source(opts));
          if (source === jdbcSource) databases.add(dbPath(opts));
          const columns = sourceColumns(plugin, opts);
          datasets.set(stage.output!, columns);
          // Partitions can contribute extra columns at read time.
          if (columns.size && (source !== fileSource || opts.parse_partition_from_path === false))
            complete.add(stage.output!);
        } else if (type === 'transform') {
          const columns = inputs.length === 1 ? datasets.get(inputs[0]!)! : new Map();
          const strict = inputs.length === 1 && complete.has(inputs[0]!);
          const compileSql = (o: Options) => {
            const query = sql(o, inputs, columns, strict);
            datasets.set(stage.output!, query.outputTypes);
            return query;
          };
          const transform = resolvePlugin({ ...transforms, Sql: compileSql }, plugins?.transforms, plugin);
          steps.set(stage, transform(opts));
          if (transform !== compileSql) {
            datasets.set(stage.output!, outputColumns(plugin, opts, columns, strict));
            if (strict && Object.values(transforms).includes(transform)) complete.add(stage.output!);
          }
        } else {
          const sink = resolvePlugin<(o: Options) => Sink>(
            { Memory: memory, Console: consoleSink, LocalFile: fileSink, Jdbc: jdbcSink },
            plugins?.sinks,
            plugin,
          );
          sinks.set(stage, sink(opts));
          if (sink === jdbcSink || sink === fileSink) {
            const fields = sink === jdbcSink ? opts.primary_keys : opts.sink_columns;
            if (Array.isArray(fields)) {
              for (const upstream of inputs) {
                if (!complete.has(upstream)) continue;
                for (const key of fields)
                  if (!datasets.get(upstream)!.has(key)) invalid('Missing input field ' + key);
              }
            }
          }
          if (sink === jdbcSink) {
            if (database) invalid('Use a single Jdbc sink for one database transaction');
            database = stage;
            const target = dbPath(opts);
            if (destinations.has(target)) invalid('Duplicate destination ' + target);
            if (checkpoint && databases.has(target))
              invalid('Use separate SQLite files for checkpointed reads and writes');
            destinations.add(target);
          }
          if (sink === fileSink) {
            const path = String(opts.path);
            const target = resolve(
              options.baseDir ?? '.',
              /^file:/i.test(path) ? fileURLToPath(path) : path,
            );
            if (destinations.has(target) || databases.has(target))
              invalid('Duplicate LocalFile destination ' + target);
            destinations.add(target);
          }
        }
        stages.push(stage);
      } catch (cause) {
        const error = failure('CONFIG', id, cause);
        throw new SeaTunnelError('CONFIG', error.message, { cause });
      }
    }
  }
  add('source', job.source);
  add('transform', job.transform ?? []);
  add('sink', job.sink);
  // SQLite commits last so staged files can still roll back on a database error.
  if (database) {
    const open = sinks.get(database)!;
    sinks.delete(database);
    sinks.set(database, open);
  }
  for (const [output, list] of consumers)
    if (!list.length) invalid('Dataset ' + output + ' has no consumer');
  return {
    checkpoint,
    plan: { name, mode, parallelism, stages },
    sources,
    transforms: steps,
    sinks,
    consumers,
    outputs,
  };
}

/** Validate the entire graph and compile plugin options without opening any readers or writers. */
export function planJob(job: string | JobDefinition, options: RunOptions = {}): JobPlan {
  return compile(job, options).plan;
}
