import { createHash } from 'node:crypto';
import { invalid, SeaTunnelError } from './errors.js';
import type { JobConfig, Row, RowKind, Writer } from './types.js';
import { integer, nonempty, stringifyJson } from './values.js';

export interface CheckpointSettings {
  readonly rows: number;
  readonly interval: number;
  readonly name: string;
  readonly signature: string;
}

export function settings(job: JobConfig, baseDir: string): CheckpointSettings | undefined {
  const env = job.env ?? {};
  if (env['checkpoint.interval'] === undefined && env['checkpoint.rows'] === undefined) return;
  const rows =
    env['checkpoint.rows'] === undefined ? Infinity : integer(env['checkpoint.rows'], 'checkpoint.rows', 1);
  const interval =
    env['checkpoint.interval'] === undefined
      ? Infinity
      : integer(env['checkpoint.interval'], 'checkpoint.interval', 1);
  const name = nonempty(env['job.name'], 'Checkpointed job.name');
  if (job.source.length !== 1 || job.sink.length !== 1)
    invalid('Checkpointing requires one replayable source and one transactional sink');
  const sink = job.sink[0]!;
  const kind = sink.plugin_name.toLowerCase();
  if (['localfile', 'console', 'memory'].includes(kind))
    invalid('Use Jdbc or a checkpoint-capable custom sink');
  if (
    kind === 'jdbc' &&
    (String(sink.data_save_mode ?? 'APPEND_DATA').toUpperCase() !== 'APPEND_DATA' ||
      String(sink.schema_save_mode).toUpperCase() === 'RECREATE_SCHEMA')
  )
    invalid('Checkpointing requires an append or upsert sink');
  const source = { ...job.source[0]! };
  if (['memory', 'fakesource'].includes(source.plugin_name.toLowerCase())) {
    delete source.rows;
    delete source['row.num'];
  }
  // Batch size can change on restart. Source layout and transformation order must match.
  const signature = createHash('sha256')
    .update(stringifyJson([1, baseDir, env.parallelism ?? 1, source, job.transform ?? [], sink]))
    .digest('hex');
  return { rows, interval, name, signature };
}

function problem(message: string): never {
  throw new SeaTunnelError('CHECKPOINT', message);
}

/** Replay verifies the input prefix in constant space before allowing new writes. */
export async function restore(settings: CheckpointSettings, writer: Writer, signal: AbortSignal) {
  const { name, signature, interval, rows } = settings;
  if (!writer.checkpoint || !writer.restore) problem('Sink requires restore and checkpoint hooks');
  const saved = await writer.restore(name, signature);
  if (
    saved &&
    (!Number.isSafeInteger(saved.offset) || saved.offset < 1 || !/^[a-f0-9]{64}$/.test(saved.digest))
  )
    problem('Invalid saved checkpoint');
  const prefix = createHash('sha256');
  const replay = saved?.offset ?? 0;
  let position = 0;
  let committed = replay;
  let checkpoints = 0;
  let time = performance.now();
  async function save() {
    signal.throwIfAborted();
    await writer.checkpoint!(name, signature, position, prefix.copy().digest('hex'));
    committed = position;
    time = performance.now();
    checkpoints++;
  }
  return {
    get replayed() {
      return replay;
    },
    get count() {
      return checkpoints;
    },
    skip(row: Row, kind: RowKind) {
      position++;
      prefix.update(stringifyJson([kind, row])).update('\n');
      if (position === replay && prefix.copy().digest('hex') !== saved!.digest)
        problem('Source prefix changed before the saved checkpoint');
      return position <= replay;
    },
    async afterRow() {
      if (position - committed >= rows || performance.now() - time >= interval) await save();
    },
    async finish() {
      if (position < replay) problem('Source ended before the saved checkpoint');
      if (position > committed) await save();
    },
  };
}
