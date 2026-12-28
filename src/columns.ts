import { invalid } from './errors.js';
import { parseSchema, parseType, type DataType } from './schema.js';
import { renameFields } from './transforms.js';
import type { Options } from './types.js';
import { isRow } from './values.js';

export type Columns = Map<string, DataType>;

/** Keep type information for SQL even when the physical row uses plain strings and numbers. */
export function sourceColumns(plugin: string, options: Options): Columns {
  if (!['memory', 'fakesource', 'localfile', 'http'].includes(plugin.toLowerCase())) return new Map();
  const input =
    options.schema ??
    (options['schema.fields']
      ? { fields: options['schema.fields'] }
      : options['schema.columns']
        ? { columns: options['schema.columns'] }
        : undefined);
  if (!input) return new Map();
  const columns = new Map(parseSchema(input).columns.map((column) => [column.name, column.type]));
  const requested = options.read_columns;
  if (Array.isArray(requested) && requested.length)
    for (const name of columns.keys()) if (!requested.includes(name)) columns.delete(name);
  return columns;
}

export function outputColumns(plugin: string, options: Options, input: Columns, strict: boolean): Columns {
  const check = (key: unknown) => {
    if (strict && !input.has(String(key))) invalid('Missing input field ' + String(key));
  };
  const output = new Map(input);
  const set = (name: string, type: DataType | undefined) => {
    if (type) output.set(name, type);
    else output.delete(name);
  };
  switch (plugin.toLowerCase()) {
    case 'fieldmapper':
      output.clear();
      for (const [from, to] of Object.entries(options.field_mapper as Options)) {
        check(from);
        set(String(to), input.get(from));
      }
      break;
    case 'copy':
      for (const [to, from] of Object.entries(options.fields as Options)) {
        check(from);
        set(to, input.get(String(from)));
      }
      break;
    case 'fieldrename':
      return new Map(
        Object.entries(renameFields(options)(Object.fromEntries(input))) as [string, DataType][],
      );
    case 'filter':
      for (const key of (options.include_fields ?? options.exclude_fields) as string[]) check(key);
      for (const key of input.keys()) {
        if (
          (Array.isArray(options.include_fields) && !options.include_fields.includes(key)) ||
          (Array.isArray(options.exclude_fields) && options.exclude_fields.includes(key))
        )
          output.delete(key);
      }
      break;
    case 'jsonpath':
      for (const column of options.columns as unknown[]) {
        if (!isRow(column)) continue;
        check(column.src_field);
        const targets = [column.dest_field].flat();
        const types = [column.dest_type ?? 'string'].flat();
        targets.forEach((key, i) => set(String(key), parseType(types[i])));
      }
      break;
    case 'split':
    case 'regexextract':
      check(options.split_field ?? options.source_field);
      for (const target of options.output_fields as string[]) set(target, { kind: 'string' });
      break;
    case 'replace':
      for (const target of [options.replace_fields ?? options.replace_field].flat()) {
        check(target);
        set(String(target), { kind: 'string' });
      }
      break;
    case 'rowkindextractor':
      if (input.has(String(options.custom_field_name ?? 'row_kind')))
        invalid('Row kind field already exists');
      set(String(options.custom_field_name ?? 'row_kind'), { kind: 'string' });
      break;
    case 'datavalidator':
      for (const rule of options.field_rules as Options[]) check(rule.field_name);
      break;
    case 'filterrowkind':
      break;
    default:
      return new Map();
  }
  return output;
}
