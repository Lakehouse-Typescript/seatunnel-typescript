import { extname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseSchema } from '../schema.js';
import { SeaTunnelError } from '../errors.js';
import type { Options, Row } from '../types.js';

export function invalid(message: string): never {
  throw new SeaTunnelError('CONFIG', 'LocalFile: ' + message);
}

export function fail(message: string): never {
  throw new SeaTunnelError('FILE', 'LocalFile: ' + message);
}

export function flag(options: Options, key: string, fallback = false): boolean {
  const value = options[key];
  if (value === undefined) return fallback;
  if (typeof value !== 'boolean') invalid(`${key} must be a boolean`);
  return value;
}

export function option(options: Options, key: string, fallback?: string): string {
  const value = options[key] === undefined ? fallback : options[key];
  if (typeof value !== 'string' || value.length === 0) invalid(`${key} must be a non-empty string`);
  return value;
}

export function columns(value: unknown, name: string): string[] | undefined {
  if (value === undefined) return undefined;
  if (
    !Array.isArray(value) ||
    value.some((key) => typeof key !== 'string' || !key.trim()) ||
    new Set(value).size !== value.length
  )
    invalid(`${name} must be a list of distinct column names`);
  return value.length ? [...value] : undefined;
}

export function project(row: Row, keys: readonly string[]): Row {
  return Object.fromEntries(
    keys.map((key) => {
      if (!Object.hasOwn(row, key)) fail(`missing column ${key}`);
      return [key, row[key]];
    }),
  );
}

const extensions = new Map([
  ['.txt', 'text'],
  ['.text', 'text'],
  ['.json', 'json'],
  ['.jsonl', 'json'],
  ['.ndjson', 'json'],
  ['.csv', 'csv'],
  ['.parquet', 'parquet'],
  ['.arrows', 'arrow'],
  ['.arrowstream', 'arrow'],
]);

export function common(options: Options, supported: string[]) {
  const keys = new Set([
    'path',
    'file_format_type',
    'delimiter',
    'field_delimiter',
    'row_delimiter',
    'encoding',
    'null_format',
    'filename_extension',
    'compress_codec',
    ...supported,
  ]);
  for (const key of Object.keys(options)) {
    if (!keys.has(key)) invalid(`unsupported option ${key}`);
  }
  let path = option(options, 'path');
  if (/^file:/i.test(path)) {
    try {
      path = fileURLToPath(path);
    } catch {
      invalid('expected a local file URL');
    }
  } else if (/^[a-z][a-z0-9+.-]*:\/\//i.test(path)) invalid('expected a local path or file URL');
  if (!path.trim() || path.includes('\0')) invalid('invalid path');
  const inferred = extensions.get(extname(path).toLowerCase());
  let format = option(options, 'file_format_type', inferred ?? 'csv').toLowerCase();
  if (format === 'jsonl' || format === 'ndjson') format = 'json';
  if (format === 'arrowstream') format = 'arrow';
  if (!['csv', 'text', 'json', 'parquet', 'arrow'].includes(format))
    invalid(`unsupported file_format_type ${format}`);
  if (!/^utf-?8$/i.test(option(options, 'encoding', 'UTF-8'))) invalid('expected UTF-8 encoding');
  if (format === 'parquet' || format === 'arrow') {
    for (const key of [
      'delimiter',
      'field_delimiter',
      'row_delimiter',
      'encoding',
      'null_format',
      'quote_char',
      'escape_char',
      'csv_use_header_line',
      'skip_header_row_number',
      'enable_header_write',
      'csv_string_quote_mode',
    ]) {
      if (Object.hasOwn(options, key))
        invalid(`${key} does not apply to ${format === 'arrow' ? 'Arrow' : 'Parquet'}`);
    }
  } else if (option(options, 'compress_codec', 'none').toLowerCase() !== 'none')
    invalid('expected compress_codec = none');
  if (options.field_delimiter !== undefined && options.delimiter !== undefined)
    invalid('specify just one of field_delimiter or delimiter');
  const delimiter = option(
    options,
    options.delimiter === undefined ? 'field_delimiter' : 'delimiter',
    format === 'text' ? '\u0001' : ',',
  );
  const separator = option(options, 'row_delimiter', '\n');
  if (format !== 'json' && (delimiter.includes(separator) || separator.includes(delimiter)))
    invalid('field_delimiter and row_delimiter must be distinct');
  const nullValue = options.null_format;
  if (nullValue !== undefined && typeof nullValue !== 'string') invalid('null_format must be a string');
  const extension =
    options.filename_extension === undefined
      ? undefined
      : option(options, 'filename_extension').replace(/^\./, '');
  if (extension !== undefined && !/^[\w-]+(?:\.[\w-]+)*$/.test(extension))
    invalid('invalid filename_extension');
  return { path, inferred, format, delimiter, separator, nullValue, extension };
}

export function fileSchema(options: Options) {
  const declarations = ['schema', 'schema.fields', 'schema.columns'].filter((key) =>
    Object.hasOwn(options, key),
  );
  if (declarations.length > 1) invalid('supply a single schema');
  const schemaKey = declarations[0];
  return schemaKey === undefined
    ? undefined
    : parseSchema(schemaKey === 'schema' ? options.schema : { [schemaKey.slice(7)]: options[schemaKey] });
}

export function rowKindColumn(options: Options, format: string, names: readonly string[] = []) {
  if (options.row_kind_column === undefined) return;
  if (format !== 'arrow') invalid('row_kind_column requires Arrow');
  const key = option(options, 'row_kind_column');
  if (!key.trim() || names.includes(key)) invalid('row_kind_column must be a distinct metadata column');
  return key;
}
