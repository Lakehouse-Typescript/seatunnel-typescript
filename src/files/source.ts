import { createReadStream } from 'node:fs';
import { readdir, stat } from 'node:fs/promises';
import { basename, dirname, join, resolve, sep } from 'node:path';
import { pipeline } from 'node:stream';
import { parse } from 'csv-parse';
import { SeaTunnelError } from '../errors.js';
import { readArrow } from './arrow.js';
import { readParquet } from './parquet.js';
import { Change, type Context, type Options, type Row } from '../types.js';
import { parseJson } from '../values.js';
import {
  columns,
  common,
  fail,
  fileSchema,
  flag,
  invalid,
  option,
  project,
  rowKindColumn,
} from './options.js';

async function* files(path: string, recursive: boolean, signal: AbortSignal): AsyncGenerator<string> {
  signal.throwIfAborted();
  const info = await stat(path);
  if (info.isFile()) {
    yield path;
    return;
  }
  if (!info.isDirectory()) fail(`expected a regular file or directory at ${path}`);
  const entries = await readdir(path, { withFileTypes: true });
  entries.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
  for (const entry of entries) {
    signal.throwIfAborted();
    if (entry.name.startsWith('.') || entry.name === '_SUCCESS') continue;
    const child = join(path, entry.name);
    if (entry.isFile()) yield child;
    else if (recursive && entry.isDirectory()) yield* files(child, recursive, signal);
  }
}

// Skip physical preamble lines before the CSV parser sees quotes or folds multiline fields.
async function* chunks(path: string, skip: number, signal: AbortSignal) {
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let partial = false;
  let skipLf = false;
  for await (const bytes of createReadStream(path, { signal })) {
    let data = decoder.decode(bytes, { stream: true });
    if (skipLf && data.startsWith('\n')) data = data.slice(1);
    skipLf = false;
    if (skip > 0) {
      const lines = /\r\n?|\n/g;
      let start = 0;
      while (skip > 0 && lines.exec(data)) {
        skip--;
        start = lines.lastIndex;
      }
      skipLf = start === data.length && data.endsWith('\r');
      data = data.slice(start);
      partial = data.length > 0;
    }
    if (skip === 0 && data) yield data;
  }
  decoder.decode();
  if (skip > (partial ? 1 : 0)) fail('file ends before skip_header_row_number');
}

async function* records(input: AsyncIterable<string>, delimiter: string) {
  let tail = '';
  for await (const chunk of input) {
    let start = 0;
    const text = tail + chunk;
    let index: number;
    while ((index = text.indexOf(delimiter, start)) >= 0) {
      const line = text.slice(start, index);
      yield delimiter === '\n' && line.endsWith('\r') ? line.slice(0, -1) : line;
      start = index + delimiter.length;
    }
    tail = text.slice(start);
  }
  if (tail) yield tail;
}

function partitionFields(path: string) {
  const keys = dirname(path).split(sep);
  return Object.fromEntries(
    keys.flatMap((key) => {
      const at = key.indexOf('=');
      return at > 0 ? [[key.slice(0, at), key.slice(at + 1)]] : [];
    }),
  );
}

function parseObject(line: string): Row {
  const value = parseJson(line);
  if (!value || typeof value !== 'object' || Array.isArray(value)) fail('expected a JSON object');
  return value as Row;
}

export function fileSource(options: Options): (ctx: Context) => AsyncIterable<Row | Change> {
  const { path, format, delimiter, separator, nullValue, extension } = common(options, [
    'schema',
    'schema.fields',
    'schema.columns',
    'read_columns',
    'row_kind_column',
    'skip_header_row_number',
    'csv_use_header_line',
    'recursive_file_scan',
    'parse_partition_from_path',
    'file_filter_pattern',
    'quote_char',
    'escape_char',
  ]);
  const schema = fileSchema(options);
  if (format === 'parquet' && options.compress_codec !== undefined)
    invalid('Parquet reader detects compression from file metadata');
  const read = columns(options.read_columns, 'read_columns');
  const kind = rowKindColumn(options, format, [...(schema?.names ?? []), ...(read ?? [])]);
  if (format === 'arrow' && options.compress_codec !== undefined)
    invalid('Arrow reader detects IPC compression automatically');
  const header = flag(options, 'csv_use_header_line');
  if (header && format !== 'csv') invalid('csv_use_header_line requires CSV');
  if (read && !schema && !header && format !== 'json' && format !== 'parquet' && format !== 'arrow')
    invalid('read_columns requires named columns');
  if (read && schema)
    for (const key of read) if (!schema.names.includes(key)) invalid(`unknown read_columns field ${key}`);
  const skip = options.skip_header_row_number === undefined ? 0 : options.skip_header_row_number;
  if (typeof skip !== 'number' || !Number.isSafeInteger(skip) || skip < 0)
    invalid('skip_header_row_number must be a nonnegative integer');
  const recursive = flag(options, 'recursive_file_scan', true);
  const partitions = flag(options, 'parse_partition_from_path', true);
  let filter: RegExp | undefined;
  if (options.file_filter_pattern !== undefined) {
    const pattern = option(options, 'file_filter_pattern');
    try {
      filter = new RegExp(pattern);
    } catch {
      invalid('invalid file_filter_pattern');
    }
  }
  const quote = option(options, 'quote_char', '"');
  const escape = option(options, 'escape_char', quote);
  if (
    [...quote].length !== 1 ||
    [...escape].length !== 1 ||
    (format === 'csv' && delimiter.includes(quote))
  )
    invalid('invalid CSV quote_char or escape_char');

  return async function* readFileRows({ baseDir, signal }) {
    let file = resolve(baseDir, path);
    let record = 0;
    try {
      for await (const filename of files(file, recursive, signal)) {
        file = filename;
        record = 0;
        if (extension && !file.endsWith('.' + extension)) continue;
        if (filter && !filter.test(basename(file))) continue;
        const extra = partitions ? partitionFields(file) : {};
        const extraNames = Object.keys(extra);
        const emit = (raw: Row | readonly unknown[]) => {
          signal.throwIfAborted();
          const row = schema ? schema.convert(raw) : (raw as Row);
          const selected = read ? project(row, read) : row;
          if (!extraNames.length) return selected;
          for (const key of extraNames)
            if (Object.hasOwn(selected, key)) fail(`partition column ${key} conflicts with a data column`);
          return { ...selected, ...extra };
        };
        if (format === 'arrow') {
          if (kind && Object.hasOwn(extra, kind))
            fail('row_kind_column conflicts with partition column ' + kind);
          for await (const { row, change } of readArrow(file, signal, schema ? undefined : read, kind)) {
            record++;
            const value = emit(row);
            yield change ? new Change(value, change) : value;
          }
          continue;
        }
        if (format === 'parquet') {
          for await (const row of readParquet(file, signal, schema ? undefined : read)) {
            record++;
            yield emit(row);
          }
          continue;
        }
        const input = chunks(file, skip, signal);
        const nulls = (value: string | null) => (value === nullValue ? null : value);
        if (format === 'csv' && (schema || header)) {
          const parser = parse({
            delimiter,
            quote,
            escape,
            // A blank record represents a null in a one-column dataset. Validate the
            // width below so blank separator lines in wider datasets can still be skipped.
            relax_column_count: true,
            cast: (value, context) => (value === '' && !context.quoting ? null : value),
            record_delimiter: separator === '\n' ? ['\r\n', '\n', '\r'] : separator,
          });
          const rows = pipeline(input, parser, () => {
            /* Errors propagate through the parser iterator. */
          });
          let names: string[] | undefined;
          for await (const values of rows) {
            record++;
            const cells = values as (string | null)[];
            const width = header ? names?.length : schema?.names.length;
            if (width !== 1 && cells.length === 1 && cells[0] === null) continue;
            if (header && !names) {
              if (cells.some((key) => !key?.trim()) || new Set(cells).size !== cells.length)
                fail('expected distinct, non-empty CSV header names');
              names = cells as string[];
              continue;
            }
            if (names && names.length !== cells.length)
              fail(`expected ${names.length} CSV fields, received ${cells.length}`);
            yield emit(
              names
                ? Object.fromEntries(names.map((name, i) => [name, nulls(cells[i]!)]))
                : cells.map(nulls),
            );
          }
        } else {
          for await (const line of records(input, separator)) {
            record++;
            if (format === 'json') {
              if (line.trim()) yield emit(parseObject(line));
            } else if (schema) yield emit(line.split(delimiter).map(nulls));
            else yield emit({ content: nulls(line) });
          }
        }
      }
    } catch (cause) {
      signal.throwIfAborted();
      const detail = cause instanceof Error ? cause.message : String(cause);
      throw new SeaTunnelError('FILE', `LocalFile ${file}${record ? ' record ' + record : ''}: ${detail}`, {
        cause,
      });
    }
  };
}
