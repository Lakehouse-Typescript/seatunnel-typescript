import { createReadStream } from 'node:fs';
import type { DataType as ArrowType, Field, RecordBatch, Schema as ArrowSchema } from 'arrow-typescript';
import { SeaTunnelError } from '../errors.js';
import type { Column, DataType } from '../schema.js';
import type { Options, Row, RowKind } from '../types.js';
import { assertKind, integer } from '../values.js';
import { columnarWriter, timestamp, timeTicks, type Start } from './columnar.js';
import { fail, fileSchema, invalid, option } from './options.js';

async function loadArrow() {
  try {
    return await import('arrow-typescript');
  } catch (cause) {
    throw new SeaTunnelError(
      'FILE',
      'Arrow IPC requires the optional peer. Run npm install arrow-typescript',
      { cause },
    );
  }
}

const digits = { s: 0, ms: 3, us: 6, ns: 9 };

function decimal(value: bigint, scale: number): string {
  // External decimal scales can be negative. Keep the coefficient exact in either direction.
  if (Math.abs(scale) > 76) return String(value) + 'e' + -scale;
  if (scale <= 0) return value === 0n ? '0' : String(value) + '0'.repeat(-scale);
  const text = String(value < 0n ? -value : value).padStart(scale + 1, '0');
  return (value < 0n ? '-' : '') + text.slice(0, -scale) + '.' + text.slice(-scale);
}

// View and run-end encodings are exposed by newer peers as ordinary logical values.
type InputType =
  | ArrowType
  | { kind: 'listView' | 'largeListView'; child: Field }
  | { kind: 'runEndEncoded'; fields: readonly [Field, Field] };

function decode(type: InputType, value: unknown): unknown {
  if (value == null) return null;
  if (type === 'date32' || type === 'date64') {
    const millis = Number(value) * (type === 'date32' ? 86400000 : 1);
    const day = new Date(millis).toISOString();
    if (day.length !== 24 || millis % 86400000) fail('invalid Arrow calendar date');
    return day.slice(0, 10);
  }
  if (typeof type === 'string') return value;
  switch (type.kind) {
    case 'decimal':
      return decimal(value as bigint, type.scale);
    case 'timestamp':
      return timestamp(value as bigint, digits[type.unit], !!type.timezone);
    case 'time': {
      const ticks = BigInt(String(value));
      if (ticks < 0n || ticks >= 86400n * 10n ** BigInt(digits[type.unit]))
        fail('invalid Arrow time of day');
      return timestamp(ticks, digits[type.unit], false).slice(11);
    }
    case 'runEndEncoded':
      return decode(type.fields[1].type, value);
    case 'listView':
    case 'largeListView':
    case 'list':
    case 'largeList':
    case 'fixedSizeList':
      return (value as unknown[]).map((item) => decode(type.child.type, item));
    case 'struct':
      return decodeRow(type.fields, value as Row);
    case 'map': {
      const pair = type.child.type;
      if (typeof pair === 'string' || pair.kind !== 'struct') fail('invalid Arrow map layout');
      const result = new Map<string, unknown>();
      for (const [key, item] of value as [unknown, unknown][]) {
        if (typeof key !== 'string' || result.has(key)) fail('Arrow maps require distinct string keys');
        result.set(key, decode(pair.fields[1]!.type, item));
      }
      return Object.fromEntries(result);
    }
    case 'fixedSizeBinary':
      return value;
    default:
      return fail('unsupported Arrow type ' + type.kind);
  }
}

function nativeScalar({ type }: Field): boolean {
  return typeof type === 'string' && type !== 'date32' && type !== 'date64';
}

function decodeRow(fields: readonly Field[], row: Row): Row {
  return Object.fromEntries(fields.map(({ name, type }) => [name, decode(type, row[name])]));
}

// Newer peers expose the projected schema before the first record batch.
type OpenStream = (
  source: AsyncIterable<Uint8Array>,
  options: { columns?: string[]; signal: AbortSignal; requireEndMarker: boolean },
) => Promise<{ schema: ArrowSchema; batches: AsyncIterable<RecordBatch>; close(): Promise<void> }>;

async function* splitChunks(input: AsyncIterable<Uint8Array>) {
  for await (const chunk of input) {
    // Keep a byte in reserve so a decoder stopping inside a chunk always leaves observable input.
    if (chunk.length > 1) yield chunk.subarray(0, -1);
    if (chunk.length) yield chunk.subarray(-1);
  }
}

async function* legacyBatches(
  read: typeof import('arrow-typescript').readIPCStream,
  input: AsyncIterable<Uint8Array>,
  projection: { columns?: string[] },
) {
  const chunks = splitChunks(input);
  // Older readers accept physical EOF in place of a marker and close their input on return.
  // Lend them only next(), retaining ownership for the final file boundary check.
  const source: AsyncIterable<Uint8Array> = {
    [Symbol.asyncIterator]: () => ({
      async next() {
        const chunk = await chunks.next();
        if (chunk.done) fail('missing Arrow stream end marker');
        return chunk;
      },
    }),
  };
  try {
    yield* read(source, projection);
    if (!(await chunks.next()).done) fail('trailing bytes after Arrow stream');
  } finally {
    await chunks.return(undefined);
  }
}

export async function* readArrow(
  path: string,
  signal: AbortSignal,
  columns?: string[],
  kind?: string,
): AsyncGenerator<{ row: Row; change?: RowKind }> {
  const arrow = await loadArrow();
  const input = createReadStream(path, { signal });
  const projection = columns ? { columns: kind ? [...columns, kind] : columns } : {};
  const open = (arrow as { openIPCStream?: OpenStream }).openIPCStream;
  const checkKind = (schema: ArrowSchema) => {
    if (kind && !schema.fields.some((field) => field.name === kind))
      fail('missing row_kind_column ' + kind);
  };
  let stream;
  try {
    stream = await open?.(input, { ...projection, signal, requireEndMarker: true });
    if (stream) checkKind(stream.schema);
    const batches = stream?.batches ?? legacyBatches(arrow.readIPCStream, input, projection);
    for await (const batch of batches) {
      signal.throwIfAborted();
      if (!stream) checkKind(batch.schema);
      const fields = batch.schema.fields.filter((field) => field.name !== kind);
      // Arrow supplies a fresh row with native scalar values. Only nested or temporal
      // values and the CDC metadata column need a second projection.
      const direct = !kind && fields.every(nativeScalar);
      for (const raw of batch) {
        const row = direct ? raw : decodeRow(fields, raw);
        if (kind) {
          const change = raw[kind];
          assertKind(change);
          yield { row, change };
        } else yield { row };
      }
    }
  } finally {
    input.destroy();
    await stream?.close();
  }
}

function arrowType(type: DataType, nanos: boolean): ArrowType {
  switch (type.kind) {
    case 'boolean':
      return 'bool';
    case 'tinyint':
      return 'int8';
    case 'smallint':
      return 'int16';
    case 'int':
      return 'int32';
    case 'bigint':
      return 'int64';
    case 'float':
      return 'float32';
    case 'double':
      return 'float64';
    case 'string':
      return 'utf8';
    case 'bytes':
      return 'binary';
    case 'date':
      return 'date32';
    case 'time':
      return { kind: 'time', unit: nanos ? 'ns' : 'us' };
    case 'timestamp':
    case 'timestamp_tz':
      return {
        kind: 'timestamp',
        unit: nanos ? 'ns' : 'us',
        ...(type.kind === 'timestamp_tz' && { timezone: 'UTC' }),
      };
    case 'decimal':
      return { ...type, bitWidth: 128 };
    case 'array':
      return {
        kind: 'list',
        child: { name: 'item', type: arrowType(type.element, nanos), metadata: {}, nullable: true },
      };
    case 'row':
      return { kind: 'struct', fields: type.schema.columns.map((column) => field(column, nanos)) };
    case 'map': {
      if (type.key.kind !== 'string') invalid('Arrow maps require string keys');
      const fields = [
        { name: 'key', type: 'utf8' as const, nullable: false, metadata: {} },
        { name: 'value', type: arrowType(type.value, nanos), nullable: true, metadata: {} },
      ];
      return {
        kind: 'map',
        keysSorted: false,
        child: { name: 'entries', type: { kind: 'struct', fields }, nullable: false, metadata: {} },
      };
    }
    case 'null':
      return 'null';
    case 'json':
      return invalid('unsupported Arrow type json');
  }
}

function field(column: Column, nanos: boolean): Field {
  return {
    name: column.name,
    type: arrowType(column.type, nanos),
    nullable: column.nullable,
    metadata: {},
  };
}

function encode(type: DataType, value: unknown, nanos: boolean): unknown {
  if (value == null) return null;
  switch (type.kind) {
    case 'date':
      return Date.parse(String(value)) / 86400000;
    case 'time':
    case 'timestamp':
    case 'timestamp_tz':
      return timeTicks(type.kind, value, nanos, 'Arrow');
    case 'decimal':
      return BigInt(String(value).replace('.', ''));
    case 'array':
      return (value as unknown[]).map((v) => encode(type.element, v, nanos));
    case 'map':
      return Object.entries(value).map(([key, item]) => [key, encode(type.value, item, nanos)]);
    case 'row':
      return encodeRow(type.schema.columns, value as Row, nanos);
    default:
      return value;
  }
}

function encodeRow(columns: readonly Column[], row: Row, nanos: boolean): Row {
  return Object.fromEntries(columns.map(({ name, type }) => [name, encode(type, row[name], nanos)]));
}

export function arrowSink(
  options: Options,
  selected: string[] | undefined,
  kind?: string,
): (signal: AbortSignal) => Promise<Start> {
  const schema = fileSchema(options);
  if (!schema) invalid('Arrow output requires schema.fields or schema.columns');
  if (kind && schema.names.includes(kind)) invalid('row_kind_column must be a distinct metadata column');
  const columns =
    selected?.map(
      (key) =>
        schema.columns.find((column) => column.name === key) ?? invalid('unknown sink column ' + key),
    ) ?? schema.columns;
  const batchRows = integer(options.arrow_batch_rows ?? 4096, 'arrow_batch_rows', 1);
  const unit = option(options, 'arrow_timestamp_unit', 'micros').toLowerCase();
  if (unit !== 'micros' && unit !== 'nanos') invalid('arrow_timestamp_unit must be micros or nanos');
  const nanos = unit === 'nanos';
  const fields = columns.map((column) => field(column, nanos));
  const direct = !selected && fields.every(nativeScalar);
  if (kind) fields.push({ name: kind, type: 'utf8', nullable: false, metadata: {} });
  const codec = option(options, 'compress_codec', 'none').toLowerCase();
  if (codec !== 'none' && codec !== 'lz4' && codec !== 'zstd')
    invalid('unsupported Arrow compression ' + codec);
  const compression = codec === 'none' ? {} : ({ compression: codec } as const);

  return async (signal) => {
    const arrow = await loadArrow();
    const layout = arrow.schema(fields);
    async function* batches(rows: AsyncIterable<Row>) {
      let batch: Row[] = [];
      const flush = () =>
        arrow.recordBatchFromArrays(
          Object.fromEntries(fields.map(({ name }) => [name, batch.map((row) => row[name])])),
          layout,
        );
      for await (const row of rows) {
        batch.push(row);
        if (batch.length === batchRows) {
          signal.throwIfAborted();
          yield flush();
          batch = [];
        }
      }
      if (batch.length) yield flush();
    }
    return (output) =>
      columnarWriter(
        output,
        signal,
        'Arrow',
        (row, ctx) => {
          const converted = schema.convert(row);
          const value = direct ? converted : encodeRow(columns, converted, nanos);
          if (!kind) return value;
          if (Object.hasOwn(row, kind)) fail('row_kind_column conflicts with input field ' + kind);
          return { ...value, [kind]: ctx.kind };
        },
        (rows) => arrow.writeIPCStream(layout, batches(rows), compression),
      );
  };
}
