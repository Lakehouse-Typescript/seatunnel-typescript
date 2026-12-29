import { TransformStream } from 'node:stream/web';
import { failure, type SeaTunnelError } from '../errors.js';
import type { Row, RowContext, Writer } from '../types.js';
import { fail } from './options.js';
import type { stage } from './stage.js';

type Output = Awaited<ReturnType<typeof stage>>;
export type Start = (output: Output) => Writer;

export function timestamp(value: bigint, digits: number, utc: boolean) {
  const perSecond = 10n ** BigInt(digits);
  const fraction = ((value % perSecond) + perSecond) % perSecond;
  const seconds = (value - fraction) / perSecond;
  const prefix = new Date(Number(seconds) * 1000).toISOString().slice(0, -5);
  const suffix = String(fraction).padStart(digits, '0').replace(/0+$/, '');
  return prefix + (suffix ? '.' + suffix : '') + (utc ? 'Z' : '');
}

export function timeTicks(
  kind: 'timestamp' | 'timestamp_tz' | 'time',
  value: unknown,
  nanos: boolean,
  format: 'Arrow' | 'Parquet',
) {
  const text = String(value);
  const parts = /^(\d{2}:\d{2}:\d{2}|\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)?$/.exec(
    text,
  );
  if (!parts || (parts[3] && kind !== 'timestamp_tz'))
    fail('expected a local timestamp or timestamp_tz for an offset');
  const fraction = (parts[2] ?? '').replace(/0+$/, '');
  const digits = nanos && (format === 'Arrow' || kind !== 'time') ? 9 : 6;
  if (fraction.length > digits)
    fail(
      kind === 'time' && format === 'Parquet'
        ? 'Parquet time supports microsecond precision'
        : 'For times beyond ' +
            (nanos ? 'nanosecond' : 'microsecond') +
            ' precision, set ' +
            format.toLowerCase() +
            '_timestamp_unit = "nanos"',
    );
  const iso = (kind === 'time' ? '1970-01-01T' : '') + parts[1] + (parts[3] ?? 'Z');
  const ticks =
    BigInt(Date.parse(iso)) * (digits === 9 ? 1_000_000n : 1000n) + BigInt(fraction.padEnd(digits, '0'));
  if (BigInt.asIntN(64, ticks) !== ticks) fail(format + ' timestamp exceeds the signed 64-bit range');
  return ticks;
}

export function columnarWriter(
  output: Output,
  signal: AbortSignal,
  format: 'Arrow' | 'Parquet',
  convert: (row: Row, context: RowContext) => Row,
  encode: (rows: AsyncIterable<Row>) => AsyncIterable<Uint8Array>,
): Writer {
  // A zero-buffer readable side makes each write wait for demand from the encoder.
  const input = new TransformStream<Row, Row>();
  const feed = input.writable.getWriter();
  let error: SeaTunnelError | undefined;
  let nonempty = false;
  async function pump() {
    try {
      const chunks = encode(input.readable);
      for await (const chunk of chunks) await output.writeBytes(chunk, nonempty);
    } catch (cause) {
      error = failure('FILE', format + ' encoding', cause);
      await feed.abort(error).catch(() => {});
    }
  }
  const completion = pump();
  async function stop() {
    await feed.abort().catch(() => {});
    await completion;
  }
  return {
    async write(row, context) {
      signal.throwIfAborted();
      if (error) throw error;
      try {
        const value = convert(row, context);
        nonempty = true;
        await feed.write(value);
      } catch (cause) {
        throw error ?? failure('FILE', format + ' write', cause);
      }
    },
    async prepare() {
      await feed.close().catch((cause) => {
        throw error ?? failure('FILE', format + ' close', cause);
      });
      await completion;
      if (error) throw error;
      await output.prepare();
    },
    commit: output.commit,
    async abort() {
      await stop();
      await output.abort();
    },
    async close() {
      await stop();
      await output.close();
    },
  };
}
