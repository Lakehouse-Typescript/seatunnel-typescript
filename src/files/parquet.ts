import { open } from 'node:fs/promises';
import { columnarWriter, timestamp, timeTicks, type Start } from './columnar.js';
import type { ParquetField, ParquetFileLayout, ParquetType, RangeFile } from 'parquet-typescript';
import { SeaTunnelError } from '../errors.js';
import type { Column, DataType } from '../schema.js';
import type { Options, Row } from '../types.js';
import { integer } from '../values.js';
import { fail, fileSchema, invalid, option } from './options.js';

async function loadParquet() {
  try {
    return await import('parquet-typescript');
  } catch (cause) {
    throw new SeaTunnelError(
      'FILE',
      'Parquet requires the optional peer. Run npm install parquet-typescript',
      { cause },
    );
  }
}

type Tree = ParquetFileLayout['tree'];

// The peer exposes logical times as integer counts. Use the physical layout to recover
// units and UTC adjustment even when the source schema is inferred.
function decode(node: Tree, value: unknown): unknown {
  if (value == null) return null;
  const { logical_type: logical, converted_type: converted, type } = node.element;
  const kind = logical?.type ?? converted;
  if (kind === 'DATE') return new Date(Number(value) * 86400000).toISOString().slice(0, 10);
  if (kind === 'TIME' || kind === 'TIME_MICROS' || kind === 'TIME_MILLIS') {
    const digits = logical?.type === 'TIME' && logical.unit === 'NANOS' ? 9 : 6;
    return timestamp(BigInt(String(value)), digits, false).slice(11);
  }
  if (
    kind === 'TIMESTAMP' ||
    kind === 'TIMESTAMP_MICROS' ||
    kind === 'TIMESTAMP_MILLIS' ||
    type === 'INT96'
  ) {
    const digits = logical?.type === 'TIMESTAMP' && logical.unit === 'NANOS' ? 9 : 6;
    const utc = logical?.type === 'TIMESTAMP' ? logical.isAdjustedToUTC : type !== 'INT96';
    return timestamp(BigInt(String(value)), digits, utc);
  }
  if (value instanceof Map) {
    const child = node.children[0]?.children[1];
    if (!child) fail('invalid Parquet map layout');
    return Object.fromEntries(
      Array.from(value, ([key, item]) => {
        if (typeof key !== 'string') fail('Parquet maps require string keys');
        return [key, decode(child, item)];
      }),
    );
  }
  if (Array.isArray(value)) {
    const wrapper = node.children[0];
    const item = wrapper?.children[0] ?? wrapper;
    if (!item) fail('invalid Parquet list layout');
    return value.map((v) => decode(item, v));
  }
  if (node.children.length && typeof value === 'object') {
    return Object.fromEntries(
      node.children
        .filter((child) => Object.hasOwn(value, child.element.name))
        .map((child) => [child.element.name, decode(child, (value as Row)[child.element.name])]),
    );
  }
  return value;
}

export async function* readParquet(
  path: string,
  signal: AbortSignal,
  columns?: string[],
): AsyncGenerator<Row> {
  const { streamParquet, readParquetLayout } = await loadParquet();
  const handle = await open(path, 'r');
  try {
    const source: RangeFile = {
      size: (await handle.stat()).size,
      async read(offset, length) {
        const buffer = Buffer.alloc(length);
        let position = 0;
        while (position < length) {
          signal.throwIfAborted();
          const { bytesRead } = await handle.read(buffer, position, length - position, offset + position);
          if (!bytesRead) fail('unexpected end of Parquet file');
          position += bytesRead;
        }
        return buffer;
      },
    };
    const { tree } = await readParquetLayout(source, { signal });
    const fields = tree.children.filter((child) => !columns || columns.includes(child.element.name));
    for await (const row of streamParquet(source, { signal, ...(columns && { columns }) })) {
      for (const field of fields) row[field.element.name] = decode(field, row[field.element.name]);
      yield row;
    }
  } finally {
    await handle.close();
  }
}

function field({ name, nullable, type }: Column, nanos: boolean): ParquetField {
  return { name, required: !nullable, type: parquetType(type, nanos) };
}

function parquetType(type: DataType, nanos: boolean): ParquetType {
  switch (type.kind) {
    case 'tinyint':
    case 'smallint':
      return 'int';
    case 'bigint':
      return 'long';
    case 'bytes':
      return 'binary';
    case 'timestamp':
      return nanos ? 'timestamp_ns' : 'timestamp';
    case 'timestamp_tz':
      return nanos ? 'timestamptz_ns' : 'timestamptz';
    case 'decimal':
      return `decimal(${type.precision},${type.scale})`;
    case 'array':
      return { type: 'list', element: parquetType(type.element, nanos) };
    case 'row':
      return { type: 'struct', fields: type.schema.columns.map((column) => field(column, nanos)) };
    case 'map':
      if (type.key.kind !== 'string') invalid('Parquet maps require string keys');
      return { type: 'map', key: 'string', value: parquetType(type.value, nanos) };
    case 'json':
    case 'null':
      return invalid('unsupported Parquet type ' + type.kind);
    default:
      return type.kind;
  }
}

function encode(type: DataType, value: unknown, nanos: boolean): unknown {
  if (value == null) return null;
  switch (type.kind) {
    case 'date':
      return Date.parse(String(value)) / 86400000;
    case 'time':
    case 'timestamp':
    case 'timestamp_tz': {
      return timeTicks(type.kind, value, nanos, 'Parquet');
    }
    case 'array':
      return (value as unknown[]).map((v) => encode(type.element, v, nanos));
    case 'row':
      return encodeRow(type.schema.columns, value as Row, nanos);
    case 'map':
      return new Map(Object.entries(value).map(([key, v]) => [key, encode(type.value, v, nanos)]));
    default:
      return value;
  }
}

function encodeRow(columns: readonly Column[], row: Row, nanos: boolean): Row {
  return Object.fromEntries(columns.map(({ name, type }) => [name, encode(type, row[name], nanos)]));
}

export function parquetSink(
  options: Options,
  selected: string[] | undefined,
): (signal: AbortSignal) => Promise<Start> {
  const schema = fileSchema(options);
  if (!schema) invalid('Parquet output requires schema.fields or schema.columns');
  const columns =
    selected?.map(
      (name) => schema.columns.find((c) => c.name === name) ?? invalid('unknown sink column ' + name),
    ) ?? schema.columns;
  const unit = option(options, 'parquet_timestamp_unit', 'micros').toLowerCase();
  if (unit !== 'micros' && unit !== 'nanos') invalid('parquet_timestamp_unit must be micros or nanos');
  const nanos = unit === 'nanos';
  const fields = columns.map((column) => field(column, nanos));
  const batchRows = integer(options.parquet_batch_rows ?? 4096, 'parquet_batch_rows', 1);
  const codec = option(options, 'compress_codec', 'snappy').toLowerCase();
  const compression = codec === 'none' ? 'uncompressed' : codec;
  if (
    compression !== 'snappy' &&
    compression !== 'uncompressed' &&
    compression !== 'gzip' &&
    compression !== 'brotli' &&
    compression !== 'zstd' &&
    compression !== 'lz4_raw'
  )
    invalid('unsupported Parquet compression ' + codec);

  const writeOptions = { batchRows, compression } as const;
  return async (signal) => {
    const { writeParquetStream } = await loadParquet();
    return (output) =>
      columnarWriter(
        output,
        signal,
        'Parquet',
        (row) => encodeRow(columns, schema.convert(row), nanos),
        (rows) => writeParquetStream(fields, rows, { signal, ...writeOptions }),
      );
  };
}
