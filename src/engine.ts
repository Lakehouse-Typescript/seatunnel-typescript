import { resolve } from 'node:path';
import { setImmediate } from 'node:timers/promises';
import { restore } from './checkpoint.js';
import { failure, SeaTunnelError } from './errors.js';
import { compile } from './plan.js';
import {
  Change,
  type Context,
  type JobDefinition,
  type JobResult,
  type Row,
  type RowContext,
  type RunOptions,
  type Source,
  type StageMetrics,
  type StagePlan,
  type Writer,
} from './types.js';
import { assertKind, assertRow } from './values.js';

export async function runJob(job: string | JobDefinition, options: RunOptions = {}): Promise<JobResult> {
  const started = performance.now();
  const { checkpoint, plan, sources, transforms, sinks, consumers, outputs } = compile(job, options);
  const controller = new AbortController();
  const signal = options.signal ? AbortSignal.any([controller.signal, options.signal]) : controller.signal;
  const baseDir = resolve(options.baseDir ?? '.');
  const context = (stage: StagePlan): Context => ({ jobName: plan.name, stage: stage.id, signal, baseDir });
  const metrics: Record<string, StageMetrics> = Object.fromEntries(
    plan.stages.map((stage) => [stage.id, { received: 0, emitted: 0, dropped: 0 }]),
  );
  const writers = new Map<StagePlan, Writer>();
  let rowsRead = 0;
  let rowsWritten = 0;
  let progress: Awaited<ReturnType<typeof restore>> | undefined;

  async function deliver(output: string, row: Row, ctx: RowContext): Promise<void> {
    const next = consumers.get(output)!;
    for (const [index, stage] of next.entries()) {
      signal.throwIfAborted();
      const branch = { ...ctx, stage: stage.id };
      const stats = metrics[stage.id]!;
      stats.received++;
      let result: Row | null;
      try {
        // The last consumer owns this row. Earlier branches may freely change their copy.
        const value = index === next.length - 1 ? row : structuredClone(row);
        if (stage.type === 'sink') {
          await writers.get(stage)!.write(value, branch);
          rowsWritten++;
          stats.emitted++;
          continue;
        }
        result = await transforms.get(stage)!(value, branch);
        if (result === null) {
          stats.dropped++;
          continue;
        }
        assertRow(result);
        assertKind(branch.kind);
        stats.emitted++;
      } catch (cause) {
        throw failure(
          stage.type.toUpperCase(),
          stage.id + ' at ' + ctx.source + ' row ' + ctx.rowNumber,
          cause,
        );
      }
      await deliver(stage.output!, result, branch);
    }
  }

  // Each streaming reader may have one outstanding row. Shared transforms and sinks stay serial.
  let pending = Promise.resolve();
  async function read(stage: StagePlan, source: Source) {
    const ctx = context(stage);
    const stats = metrics[stage.id]!;
    try {
      signal.throwIfAborted();
      const iterable = await source(ctx);
      for await (const value of iterable) {
        try {
          signal.throwIfAborted();
          const { row, kind } = value instanceof Change ? value : new Change(value);
          assertRow(row);
          assertKind(kind);
          const rowNumber = ++stats.emitted;
          if (++rowsRead % 1024 === 0) await setImmediate();
          if (progress?.skip(row, kind)) continue;
          const rowContext = { ...ctx, source: stage.output!, rowNumber, kind };
          const dispatch = () => deliver(stage.output!, row, rowContext);
          if (plan.mode === 'STREAMING') {
            pending = pending.then(dispatch);
            await pending;
          } else await dispatch();
          if (progress) await progress.afterRow();
          signal.throwIfAborted();
        } catch (cause) {
          // A reader may wait for cancellation in its iterator's return() hook.
          controller.abort(cause);
          throw cause;
        }
      }
    } catch (cause) {
      if (signal.aborted) throw signal.reason;
      if (cause instanceof SeaTunnelError) throw cause;
      throw failure('SOURCE', stage.id + ' after ' + stats.emitted + ' rows', cause);
    }
  }

  async function stream() {
    const running = Array.from(sources, ([stage, source]) => read(stage, source));
    try {
      await Promise.all(running);
    } catch (cause) {
      controller.abort(cause);
      await Promise.allSettled(running);
      throw cause;
    }
  }

  let problem: unknown;
  const cleanup: unknown[] = [];
  try {
    for (const [stage, open] of sinks) {
      signal.throwIfAborted();
      try {
        const writer = await open(context(stage));
        if (typeof writer?.write !== 'function') throw new TypeError('Expected a writer with write()');
        writers.set(stage, writer);
      } catch (cause) {
        throw failure('SINK', stage.id + ' open', cause);
      }
    }
    if (checkpoint) progress = await restore(checkpoint, writers.values().next().value!, signal);
    if (plan.mode === 'STREAMING') await stream();
    else for (const [stage, source] of sources) await read(stage, source);
    if (progress) await progress.finish();
    for (const phase of ['prepare', 'commit'] as const) {
      for (const [stage, writer] of writers) {
        signal.throwIfAborted();
        try {
          await writer[phase]?.();
          signal.throwIfAborted();
        } catch (cause) {
          throw failure('SINK', stage.id + ' ' + phase, cause);
        }
      }
    }
  } catch (cause) {
    problem = options.signal?.aborted
      ? failure('CANCELLED', 'Job cancelled', options.signal.reason)
      : cause instanceof Error
        ? cause
        : failure('EXECUTION', 'Job failed', cause);
    controller.abort(problem);
    for (const writer of [...writers.values()].reverse()) {
      try {
        await writer.abort?.(problem);
      } catch (error) {
        cleanup.push(error);
      }
    }
  } finally {
    for (const writer of [...writers.values()].reverse()) {
      try {
        await writer.close?.();
      } catch (error) {
        cleanup.push(error);
      }
    }
  }
  if (cleanup.length) {
    const errors = problem ? [problem, ...cleanup] : cleanup;
    throw new SeaTunnelError(
      'CLEANUP',
      problem instanceof Error
        ? problem.message + ' (cleanup failed)'
        : 'Job committed but writer cleanup failed',
      { cause: new AggregateError(errors) },
    );
  }
  if (problem) throw problem;
  return {
    name: plan.name,
    rowsRead,
    rowsWritten,
    rowsReplayed: progress?.replayed ?? 0,
    checkpoints: progress?.count ?? 0,
    durationMs: performance.now() - started,
    metrics,
    outputs: Object.fromEntries(outputs),
  };
}
