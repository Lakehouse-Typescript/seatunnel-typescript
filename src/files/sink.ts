import { resolve } from 'node:path';
import { failure } from '../errors.js';
import type { Context, Options, Row, Writer } from '../types.js';
import { stringifyJson } from '../values.js';
import { columns, common, fail, flag, invalid, option, project, rowKindColumn } from './options.js';
import { stage } from './stage.js';
import { arrowSink } from './arrow.js';
import { parquetSink } from './parquet.js';

export function fileSink(options: Options): (ctx: Context) => Promise<Writer> {
  const { path, format, inferred, delimiter, separator, nullValue, extension } = common(options, [
    'schema',
    'schema.fields',
    'schema.columns',
    'arrow_batch_rows',
    'arrow_timestamp_unit',
    'row_kind_column',
    'parquet_batch_rows',
    'parquet_timestamp_unit',
    'path_type',
    'data_save_mode',
    'schema_save_mode',
    'sink_columns',
    'enable_header_write',
    'create_empty_file_when_no_data',
    'csv_string_quote_mode',
    'single_file_mode',
    'is_enable_transaction',
  ]);
  const pathType = option(options, 'path_type', inferred ? 'file' : 'directory').toLowerCase();
  if (!['file', 'directory'].includes(pathType)) invalid('path_type must be file or directory');
  const directory = pathType === 'directory';
  if (!directory && extension) invalid('filename_extension requires a directory destination');
  const singleStream = (format === 'arrow' || format === 'parquet') && !directory;
  const mode = option(
    options,
    'data_save_mode',
    singleStream ? 'ERROR_WHEN_DATA_EXISTS' : 'APPEND_DATA',
  ).toUpperCase();
  if (singleStream && mode === 'APPEND_DATA')
    invalid((format === 'arrow' ? 'Arrow' : 'Parquet') + ' APPEND_DATA requires a directory destination');
  if (!['APPEND_DATA', 'ERROR_WHEN_DATA_EXISTS', 'DROP_DATA'].includes(mode))
    invalid(`unsupported data_save_mode ${mode}`);
  const schemaMode = option(options, 'schema_save_mode', 'CREATE_SCHEMA_WHEN_NOT_EXIST').toUpperCase();
  if (!['ERROR_WHEN_SCHEMA_NOT_EXIST', 'CREATE_SCHEMA_WHEN_NOT_EXIST', 'IGNORE'].includes(schemaMode))
    invalid(`unsupported schema_save_mode ${schemaMode}`);
  const header = flag(options, 'enable_header_write');
  if (header && format === 'json') invalid('enable_header_write applies to CSV and text');
  const empty = flag(options, 'create_empty_file_when_no_data');
  const quoteMode = option(options, 'csv_string_quote_mode', 'MINIMAL').toUpperCase();
  if (!['ALL', 'MINIMAL'].includes(quoteMode)) invalid('expected MINIMAL or ALL for csv_string_quote_mode');
  if (format === 'csv' && (delimiter.includes('"') || separator.includes('"')))
    invalid('CSV delimiters cannot contain a quote');
  if (!flag(options, 'is_enable_transaction', true)) invalid('LocalFile requires transactional writes');
  flag(options, 'single_file_mode');
  const selected = columns(options.sink_columns, 'sink_columns');

  const kind = rowKindColumn(options, format, selected);
  for (const key of [
    'parquet_batch_rows',
    'parquet_timestamp_unit',
    'arrow_batch_rows',
    'arrow_timestamp_unit',
  ]) {
    if (Object.hasOwn(options, key) && !key.startsWith(format + '_'))
      invalid(key + ' requires ' + key.split('_')[0]);
  }
  const binary =
    format === 'parquet'
      ? parquetSink(options, selected)
      : format === 'arrow'
        ? arrowSink(options, selected, kind)
        : undefined;
  if (!binary && ['schema', 'schema.fields', 'schema.columns'].some((k) => Object.hasOwn(options, k)))
    invalid('sink schema applies to Parquet or Arrow');

  function encode(value: unknown): string {
    if (value === null && !nullValue) return '';
    if (value === null) value = nullValue;
    if (value === undefined) fail('expected a value, received undefined');
    const text =
      value instanceof Uint8Array
        ? Buffer.from(value).toString('base64')
        : typeof value === 'object'
          ? stringifyJson(value)
          : String(value);
    if (
      format === 'csv' &&
      (quoteMode === 'ALL' ||
        text.includes(delimiter) ||
        text.includes(separator) ||
        /["\r\n]/.test(text) ||
        text === '')
    )
      return '"' + text.replaceAll('"', '""') + '"';
    if (format === 'text' && (text.includes(separator) || text.includes(delimiter)))
      fail('text field contains a delimiter, choose CSV for quoted fields');
    return text;
  }

  return async ({ baseDir, signal }) => {
    signal.throwIfAborted();
    const target = resolve(baseDir, path);
    const startBinary = await binary?.(signal);
    const output = await stage({
      target,
      directory,
      mode,
      requireExisting: schemaMode === 'ERROR_WHEN_SCHEMA_NOT_EXIST',
      extension: extension ?? (format === 'text' ? 'txt' : format === 'arrow' ? 'arrows' : format),
      empty,
      separator,
    }).catch((cause) => {
      throw failure('FILE', target, cause);
    });
    if (startBinary) return startBinary(output);
    let names = selected;
    let heading = '';
    let started = false;
    return {
      ...output,
      async write(row: Row) {
        signal.throwIfAborted();
        try {
          if (format === 'json') {
            await output.write(stringifyJson(selected ? project(row, selected) : row), '');
            return;
          }
          names ??= Object.keys(row);
          if (!started) {
            if (!names.length) fail('expected a row with at least one field');
            if (header) heading = names.map(encode).join(delimiter) + separator;
            started = true;
          }
          if (!selected && Object.keys(row).length !== names.length) fail('column count changed');
          const line = names
            .map((name) => {
              if (!Object.hasOwn(row, name)) fail(`missing column ${name}`);
              return encode(row[name]);
            })
            .join(delimiter);
          await output.write(line, heading);
        } catch (error) {
          throw failure('FILE', target, error);
        }
      },
    };
  };
}
