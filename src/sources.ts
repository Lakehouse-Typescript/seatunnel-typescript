import { invalid } from './errors.js';
import { parseSchema, convertValue, type DataType, type Schema } from './schema.js';
import { Change, type Options, type Source } from './types.js';
import { assertKind, assertRow, integer, isRow, only } from './values.js';

export function memorySource(options: Options): Source {
  only(options, ['rows', 'schema']);
  const rows = options.rows;
  if (!Array.isArray(rows)) invalid('Memory requires rows');
  const schema = options.schema === undefined ? undefined : parseSchema(options.schema);
  return function* () {
    for (const row of rows) {
      if (schema) yield schema.convert(structuredClone(row));
      else {
        assertRow(row);
        yield structuredClone(row);
      }
    }
  };
}

type Generate<T = unknown> = (index: number) => T;

function mapKeys(key: DataType, count: number) {
  if (key.kind === 'boolean') return ['false', 'true'].slice(0, count);
  if (
    (key.kind === 'tinyint' && count > 128) ||
    (key.kind === 'smallint' && count > 32768) ||
    (key.kind === 'time' && count > 86400) ||
    (key.kind === 'decimal' && count > 10 ** key.precision)
  )
    invalid('map.size exceeds the distinct keys supported by ' + key.kind);
  return Array.from({ length: count }, (_, i) => {
    switch (key.kind) {
      case 'date':
        return new Date(Date.UTC(2020, 0, 1) + i * 86400000).toISOString().slice(0, 10);
      case 'time':
        return new Date(i * 1000).toISOString().slice(11, 19);
      case 'timestamp':
      case 'timestamp_tz':
        return new Date(i * 1000).toISOString().slice(0, key.kind === 'timestamp' ? 19 : 24);
      case 'decimal':
        return String(convertValue(key, i + 'e-' + key.scale));
      default:
        return String(i);
    }
  });
}

const numericTypes = new Map([
  ['tinyint', 127],
  ['smallint', 32767],
  ['int', 2147483647],
  ['bigint', Number.MAX_SAFE_INTEGER],
  ['float', 1000],
  ['double', 1000],
]);
const fakeOptions = [
  'schema',
  'schema.fields',
  'schema.columns',
  'rows',
  'row.num',
  'seed',
  'auto.increment.enabled',
  'auto.increment.start',
  'string.length',
  'array.size',
  'map.size',
  'bytes.length',
  'string.fake.mode',
  'string.template',
  ...[...numericTypes.keys()].flatMap((kind) =>
    ['.fake.mode', '.min', '.max', '.template'].map((suffix) => kind + suffix),
  ),
];

function generator(options: Options, schema: Schema): Generate<unknown[]> {
  let seed = integer(options.seed ?? 1, 'seed', 0, 4294967295);
  const random = () => {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;
    return seed / 4294967296;
  };
  const size = (key: string) => integer(options[key] ?? 5, key, 0, 1_000_000);
  const increment = options['auto.increment.enabled'] ?? false;
  if (typeof increment !== 'boolean') invalid('auto.increment.enabled must be boolean');
  if (increment && !schema.primaryKey.length)
    invalid('auto.increment.enabled requires schema.primaryKey.columnNames');
  const start = integer(options['auto.increment.start'] ?? 1, 'auto.increment.start');
  function column(type: DataType): Generate {
    const { kind } = type;
    const mode = options[kind + '.fake.mode'] ?? 'range';
    if (mode === 'template') {
      const values = options[kind + '.template'];
      if (!Array.isArray(values) || !values.length) invalid('Expected non-empty ' + kind + '.template');
      for (const value of values) convertValue(type, value);
      return () => values[Math.floor(random() * values.length)];
    }
    if (mode !== 'range') invalid('Expected range or template for ' + kind + '.fake.mode');
    switch (type.kind) {
      case 'row':
        return makeRow(type.schema);
      case 'array': {
        const item = column(type.element);
        const length = size('array.size');
        return (i) => Array.from({ length }, () => item(i));
      }
      case 'map': {
        const item = column(type.value);
        const keys = mapKeys(type.key, size('map.size'));
        return (i) => Object.fromEntries(keys.map((key) => [key, item(i)]));
      }
      case 'string': {
        const length = size('string.length');
        return () =>
          Array.from({ length }, () => String.fromCharCode(97 + Math.floor(random() * 26))).join('');
      }
      case 'bytes': {
        const length = size('bytes.length');
        return () => Uint8Array.from({ length }, () => Math.floor(random() * 256));
      }
      case 'null':
        return () => null;
      case 'boolean':
        return () => random() < 0.5;
      case 'date':
        return (i) => new Date(Date.UTC(2020, 0, 1) + i * 1000).toISOString().slice(0, 10);
      case 'time':
        return (i) => new Date(i * 1000).toISOString().slice(11, 19);
      case 'timestamp':
      case 'timestamp_tz':
        return (i) =>
          new Date(Date.UTC(2020, 0, 1) + i * 1000).toISOString().slice(0, kind === 'timestamp' ? 19 : 24);
      case 'json':
        return (i) => ({ index: i });
      case 'decimal':
        return () => Math.floor(random() * 10 ** Math.min(type.precision, 12)) + 'e-' + type.scale;
      default: {
        const min = options[kind + '.min'] ?? 0;
        const max = options[kind + '.max'] ?? numericTypes.get(kind)!;
        const floating = kind === 'float' || kind === 'double';
        if (
          typeof min !== 'number' ||
          typeof max !== 'number' ||
          !Number.isFinite(max - min) ||
          max < min ||
          (!floating && (!Number.isSafeInteger(min) || !Number.isSafeInteger(max)))
        )
          invalid('Invalid range for ' + kind);
        convertValue(type, min);
        convertValue(type, max);
        return floating
          ? () => min + random() * (max - min)
          : () => min + Math.floor(random() * (max - min + 1));
      }
    }
  }
  function makeRow(current: Schema): Generate<unknown[]> {
    const fields = current.columns.map((field) => {
      if (increment && current.primaryKey.includes(field.name)) {
        if (!['int', 'tinyint', 'smallint', 'bigint', 'string'].includes(field.type.kind))
          invalid('Auto increment requires an integer or string key');
        return (i: number) => BigInt(start) + BigInt(i);
      }
      if (field.defaultValue !== undefined) return () => structuredClone(field.defaultValue);
      return column(field.type);
    });
    return (i) => fields.map((field) => field(i));
  }
  return makeRow(schema);
}

function explicit(row: unknown, schema: Schema): Change {
  if (!isRow(row) || !Array.isArray(row.fields)) invalid('FakeSource rows require a fields array');
  only(row, ['kind', 'fields']);
  const kind = row.kind ?? 'INSERT';
  try {
    assertKind(kind);
  } catch {
    invalid('Invalid FakeSource row kind');
  }
  return new Change(schema.convert(row.fields), kind);
}

export function fakeSource(options: Options, parallelism: number): Source {
  only(options, fakeOptions);
  const paths = ['schema', 'schema.fields', 'schema.columns'].filter((name) =>
    Object.hasOwn(options, name),
  );
  if (paths.length !== 1) invalid('FakeSource requires a schema');
  const key = paths[0]!;
  const schema = parseSchema(key === 'schema' ? options.schema : { [key.slice(7)]: options[key] });
  const rows = options.rows;
  if (rows !== undefined) {
    if (!Array.isArray(rows)) invalid('Expected FakeSource rows to be a list');
    const changes = rows.map((row) => explicit(row, schema));
    return function* () {
      for (let i = 0; i < parallelism; i++)
        for (const { row, kind } of changes) yield new Change(structuredClone(row), kind);
    };
  }
  const count = integer(options['row.num'] ?? 5, 'row.num', 0, 2147483647);
  const next = generator(options, schema);
  return function* () {
    for (let i = 0; i < count * parallelism; i++) yield schema.convert(next(i));
  };
}
