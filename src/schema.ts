import { Decimal } from 'decimal.js';
import { failure, invalid, SeaTunnelError } from './errors.js';
import { isRow, nonempty, parseJson, stringifyJson } from './values.js';
import type { Row } from './types.js';

export interface Schema {
  readonly names: string[];
  readonly columns: readonly Column[];
  readonly primaryKey: readonly string[];
  convert(row: Row | readonly unknown[]): Row;
}

export interface Column {
  readonly name: string;
  readonly type: DataType;
  readonly nullable: boolean;
  readonly defaultValue?: unknown;
}

const primitives = [
  'string',
  'boolean',
  'tinyint',
  'smallint',
  'int',
  'bigint',
  'float',
  'double',
  'bytes',
  'date',
  'time',
  'timestamp',
  'timestamp_tz',
  'null',
  'json',
] as const;

export type DataType =
  | { kind: (typeof primitives)[number] }
  | { kind: 'decimal'; precision: number; scale: number }
  | { kind: 'array'; element: DataType }
  | { kind: 'map'; key: DataType; value: DataType }
  | { kind: 'row'; schema: Schema };

const aliases = new Map([
  ['integer', 'int'],
  ['long', 'bigint'],
  ['short', 'smallint'],
  ['byte', 'tinyint'],
  ['varchar', 'string'],
  ['char', 'string'],
  ['bool', 'boolean'],
  ['binary', 'bytes'],
]);

function splitArgs(input: string): string[] {
  let depth = 0;
  let start = 0;
  const parts: string[] = [];
  for (let i = 0; i < input.length; i++) {
    const ch = input[i]!;
    if ('<({'.includes(ch)) depth++;
    if ('>)}'.includes(ch)) depth--;
    if (depth < 0) invalid('Unbalanced type arguments');
    if (!depth && ch === ',') {
      parts.push(input.slice(start, i).trim());
      start = i + 1;
    }
  }
  if (depth) invalid('Unbalanced type arguments');
  return [...parts, input.slice(start).trim()];
}

export function parseType(input: unknown): DataType {
  if (isRow(input)) return { kind: 'row', schema: parseSchema({ fields: input }) };
  const text = nonempty(input, 'Column type').trim();
  const name = aliases.get(text.toLowerCase()) ?? text.toLowerCase();
  for (const kind of primitives) if (kind === name) return { kind };
  const decimal = /^decimal\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)$/.exec(name);
  if (decimal) {
    const precision = Number(decimal[1]);
    const scale = Number(decimal[2]);
    if (precision < 1 || precision > 38 || scale > precision)
      invalid('Invalid precision or scale in ' + text);
    return { kind: 'decimal', precision, scale };
  }
  const complex = /^(array|map|row)\s*<([\s\S]+)>$/i.exec(text);
  if (complex) {
    const args = splitArgs(complex[2]!);
    const kind = complex[1]!.toLowerCase();
    if (kind === 'array' && args.length === 1) return { kind, element: parseType(args[0]) };
    if (kind === 'map' && args.length === 2) {
      const key = parseType(args[0]);
      if (['row', 'map', 'array', 'json', 'null', 'bytes'].includes(key.kind))
        invalid('Expected a scalar map key');
      return { kind, key, value: parseType(args[1]) };
    }
    if (kind === 'row') return rowType(args);
  }
  if (text.startsWith('{') && text.endsWith('}')) return rowType(splitArgs(text.slice(1, -1)));
  invalid('Unsupported column type ' + text);
}

function rowType(args: string[]): DataType {
  const columns = args.map((part) => {
    const match = /^([^\s=:]+)\s*(?:[=:]\s*|\s+)(.+)$/.exec(part);
    if (!match) invalid('Expected a field name and type in ' + part);
    return { name: match[1], type: match[2] };
  });
  return { kind: 'row', schema: parseSchema({ columns }) };
}

function bad(kind: string): never {
  throw new SeaTunnelError('ROW', 'Invalid ' + kind + ' value');
}

const limits = { tinyint: 128, smallint: 32768, int: 2147483648 };

function numeric(value: unknown): string {
  if (typeof value === 'number' || typeof value === 'bigint') return String(value);
  if (typeof value === 'string' && /^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(value.trim()))
    return value.trim();
  return bad('number');
}

function temporal(kind: string, value: unknown): string {
  if (typeof value !== 'string') return bad(kind);
  const date = /^(\d{4})-(\d\d)-(\d\d)$/;
  const time = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,9})?$/;
  if (kind === 'time') return time.test(value) ? value : bad(kind);
  const day = value.slice(0, 10);
  if (
    !date.test(day) ||
    !Number.isFinite(Date.parse(day)) ||
    new Date(day).toISOString().slice(0, 10) !== day
  )
    return bad(kind);
  if (kind === 'date') return day === value ? day : bad(kind);
  if (!/^[ T]$/.test(value.charAt(10))) return bad(kind);
  const rest = value.slice(11);
  const suffix = /(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/.exec(rest)?.[0] ?? '';
  if (!time.test(rest.slice(0, rest.length - suffix.length)) || (kind === 'timestamp_tz' && !suffix))
    return bad(kind);
  return day + 'T' + rest;
}

export function convertValue(type: DataType, value: unknown): unknown {
  if (value == null) return null;
  const kind = type.kind;
  switch (kind) {
    case 'string':
      return typeof value === 'object' ? stringifyJson(value) : String(value);
    case 'boolean':
      if (
        value === true ||
        value === 1 ||
        value === '1' ||
        (typeof value === 'string' && /^true$/i.test(value))
      )
        return true;
      if (
        value === false ||
        value === 0 ||
        value === '0' ||
        (typeof value === 'string' && /^false$/i.test(value))
      )
        return false;
      return bad(kind);
    case 'tinyint':
    case 'smallint':
    case 'int':
    case 'bigint': {
      if (typeof value === 'bigint' && kind === 'bigint') {
        return BigInt.asIntN(64, value) === value ? value : bad(kind);
      }
      if (typeof value === 'number' && Number.isSafeInteger(value)) {
        if (kind === 'bigint') return BigInt(value);
        return value >= -limits[kind] && value < limits[kind] ? value || 0 : bad(kind);
      }
      const raw = numeric(value);
      if (!/^[+-]?\d+$/.test(raw) || (typeof value === 'number' && !Number.isSafeInteger(value)))
        return bad(kind);
      if (kind === 'bigint') {
        const n = BigInt(raw);
        return BigInt.asIntN(64, n) === n ? n : bad(kind);
      }
      const n = Number(raw);
      return n >= -limits[kind] && n < limits[kind] ? n : bad(kind);
    }
    case 'double':
    case 'float': {
      const n = Number(numeric(value));
      const result = kind === 'float' ? Math.fround(n) : n;
      return Number.isFinite(result) ? result : bad(kind);
    }
    case 'decimal': {
      const n = new Decimal(numeric(value));
      if (
        !n.isFinite() ||
        n.decimalPlaces() > type.scale ||
        (!n.isZero() && n.e >= type.precision - type.scale)
      )
        return bad('decimal(' + type.precision + ',' + type.scale + ')');
      return n.toFixed(type.scale);
    }
    case 'bytes': {
      if (value instanceof Uint8Array) return new Uint8Array(value);
      if (
        typeof value !== 'string' ||
        !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)
      )
        return bad('base64');
      return new Uint8Array(Buffer.from(value, 'base64'));
    }
    case 'date':
    case 'time':
    case 'timestamp':
    case 'timestamp_tz':
      return temporal(kind, value);
    case 'null':
      return bad(kind);
    case 'json':
      return typeof value === 'string' ? parseJson(value) : value;
    case 'array': {
      const list = typeof value === 'string' ? parseJson(value) : value;
      if (!Array.isArray(list)) return bad(kind);
      return list.map((v) => convertValue(type.element, v));
    }
    case 'row': {
      const row = typeof value === 'string' ? parseJson(value) : value;
      if (!isRow(row) && !Array.isArray(row)) return bad(kind);
      return type.schema.convert(row);
    }
    case 'map': {
      const map = typeof value === 'string' ? parseJson(value) : value;
      if (!isRow(map)) return bad(kind);
      const entries = Object.entries(map).map(
        ([name, v]) => [String(convertValue(type.key, name)), convertValue(type.value, v)] as const,
      );
      const result = Object.fromEntries(entries);
      if (Object.keys(result).length !== entries.length) return bad('duplicate map key');
      return result;
    }
  }
}

export function parseSchema(input: unknown): Schema {
  if (!isRow(input) || 'columns' in input === 'fields' in input)
    invalid('Provide exactly one of schema.fields or schema.columns');
  const definitions = isRow(input.fields)
    ? Object.entries(input.fields).map(([name, type]) => ({ name, type }))
    : input.columns;
  if (!Array.isArray(definitions) || !definitions.length) invalid('Expected a non-empty schema');
  const names = new Set<string>();
  const columns: Column[] = definitions.map((column: unknown) => {
    if (!isRow(column)) invalid('Expected a column object');
    const name = nonempty(column.name, 'Column name');
    if (names.has(name)) invalid('Duplicate column ' + name);
    names.add(name);
    const nullable = column.nullable === undefined ? true : column.nullable;
    if (typeof nullable !== 'boolean') invalid('Expected boolean nullable for ' + name);
    const type = parseType(column.type);
    const result = { name, type, nullable };
    if (!Object.hasOwn(column, 'defaultValue')) return result;
    try {
      const defaultValue = convertValue(type, column.defaultValue);
      if (defaultValue === null && !nullable) invalid('Required column has a null default');
      return { ...result, defaultValue };
    } catch (cause) {
      throw new SeaTunnelError('CONFIG', 'Invalid default for ' + name, { cause });
    }
  });
  const primaryKey =
    input.primaryKey === undefined ? [] : isRow(input.primaryKey) && input.primaryKey.columnNames;
  if (
    !Array.isArray(primaryKey) ||
    new Set(primaryKey).size !== primaryKey.length ||
    !primaryKey.every((key) => typeof key === 'string' && names.has(key))
  )
    invalid('Invalid primaryKey.columnNames');
  return {
    names: [...names],
    columns,
    primaryKey,
    convert(row) {
      const tuple = Array.isArray(row);
      if (tuple && row.length !== columns.length)
        throw new SeaTunnelError('ROW', 'Expected ' + columns.length + ' fields, received ' + row.length);
      if (!tuple && !isRow(row)) throw new SeaTunnelError('ROW', 'Expected a row or array');
      const result: Row = {};
      for (let index = 0; index < columns.length; index++) {
        const { name, nullable, type, defaultValue } = columns[index]!;
        const raw = tuple ? row[index] : Object.hasOwn(row, name) ? (row as Row)[name] : undefined;
        try {
          const value =
            raw === undefined && defaultValue !== undefined
              ? structuredClone(defaultValue)
              : convertValue(type, raw);
          if (!nullable && value === null) throw new SeaTunnelError('ROW', 'Required value is missing');
          if (name === '__proto__')
            Object.defineProperty(result, name, {
              value,
              enumerable: true,
              writable: true,
              configurable: true,
            });
          else result[name] = value;
        } catch (cause) {
          throw failure('ROW', 'Column ' + name, cause);
        }
      }
      return result;
    },
  };
}
