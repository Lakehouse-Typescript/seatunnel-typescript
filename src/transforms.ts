import { SeaTunnelError } from './errors.js';
import type { Options, Row, RowKind, Transform } from './types.js';
import { dataValidator } from './transforms/validator.js';
import { jsonPath } from './transforms/json-path.js';
import {
  check,
  choice,
  fields,
  flag,
  invalid,
  list,
  object,
  oneOf,
  read,
  regex,
  string,
  unique,
} from './transforms/options.js';

function mapping(options: Options, key: string) {
  check(options, key);
  const entries = Object.entries(object(options[key], key));
  if (!entries.length) invalid(`${key} requires at least one mapping`);
  return entries.map(([from, to]) => [string(from, key), string(to, key)] as const);
}

function fieldMapper(options: Options): Transform {
  const entries = mapping(options, 'field_mapper');
  unique(
    entries.map(([, to]) => to),
    'Output fields',
  );
  return (row) => Object.fromEntries(entries.map(([from, to]) => [to, read(row, from)]));
}

function copy(options: Options): Transform {
  const entries = mapping(options, 'fields');
  return (row) => ({
    ...row,
    ...Object.fromEntries(entries.map(([to, from]) => [to, structuredClone(read(row, from))])),
  });
}

function filter(options: Options): Transform {
  check(options, 'include_fields', 'exclude_fields');
  const selected = oneOf(options, 'include_fields', 'exclude_fields');
  const names = fields(options[selected], selected);
  if (selected === 'include_fields') {
    return (row) => Object.fromEntries(names.map((name) => [name, read(row, name)]));
  }
  return (row) => {
    const result = { ...row };
    for (const name of names) {
      read(row, name);
      delete result[name];
    }
    return result;
  };
}

export function renameFields(options: Options): (row: Row) => Row {
  check(options, 'specific', 'convert_case', 'prefix', 'suffix', 'replacements_with_regex');
  const specific = new Map<string, string>();
  if (options.specific !== undefined) {
    for (const rule of list(options.specific, 'specific')) {
      const entry = object(rule, 'specific');
      check(entry, 'field_name', 'target_name');
      const field = string(entry.field_name, 'field_name');
      if (specific.has(field)) invalid(`Repeated field_name '${field}'`);
      specific.set(field, string(entry.target_name, 'target_name'));
    }
  }
  const replacements =
    options.replacements_with_regex === undefined
      ? []
      : list(options.replacements_with_regex, 'replacements_with_regex')
          .map((rule) => {
            const entry = object(rule, 'replacements_with_regex');
            check(entry, 'replace_from', 'replace_to', 'is_regex');
            const from = string(entry.replace_from, 'replace_from');
            const to = string(entry.replace_to, 'replace_to', true).trim();
            return { from: flag(entry, 'is_regex', true) ? regex(from, 'g') : from, to };
          })
          .reverse();
  const mode =
    options.convert_case === undefined
      ? undefined
      : choice(options.convert_case, 'convert_case', ['UPPER', 'LOWER']);
  const prefix = options.prefix === undefined ? '' : string(options.prefix, 'prefix', true).trim();
  const suffix = options.suffix === undefined ? '' : string(options.suffix, 'suffix', true).trim();
  function convert(name: string) {
    return mode === 'UPPER' ? name.toUpperCase() : mode === 'LOWER' ? name.toLowerCase() : name;
  }
  function rename(name: string): string {
    const exact = specific.get(name);
    if (exact !== undefined) return exact;
    // The last matching rule wins. Convert only the text outside its matches.
    for (const { from, to } of replacements) {
      if (typeof from === 'string') {
        if (name === from) return prefix + to + suffix;
        continue;
      }
      let result = '';
      let start = 0;
      let found = false;
      for (const match of name.matchAll(from)) {
        found = true;
        result += convert(name.slice(start, match.index)) + to;
        start = match.index + match[0].length;
      }
      if (found) return prefix + result + convert(name.slice(start)) + suffix;
    }
    return prefix + convert(name) + suffix;
  }
  return (row) => {
    const result: [string, unknown][] = [];
    const seen = new Set<string>();
    for (const [field, value] of Object.entries(row)) {
      const output = rename(field);
      if (!output.trim() || seen.has(output)) {
        throw new SeaTunnelError('TRANSFORM', `Invalid or duplicate output field '${output}'`);
      }
      seen.add(output);
      result.push([output, value]);
    }
    return Object.fromEntries(result);
  };
}

function replace(options: Options): Transform {
  check(options, 'replace_fields', 'replace_field', 'pattern', 'replacement', 'is_regex', 'replace_first');
  const key = oneOf(options, 'replace_fields', 'replace_field');
  const names = key === 'replace_fields' ? fields(options[key], key) : [string(options[key], key)];
  const pattern = string(options.pattern, 'pattern', true);
  const replacement = string(options.replacement, 'replacement', true);
  const first = flag(options, 'replace_first');
  const re = flag(options, 'is_regex') ? regex(pattern, first ? '' : 'g') : undefined;
  return (row) => {
    const result = { ...row };
    for (const name of names) {
      const value = read(row, name);
      if (value != null) {
        result[name] = re
          ? String(value).replace(re, replacement)
          : String(value).replaceAll(pattern, () => replacement);
      }
    }
    return result;
  };
}

function split(options: Options): Transform {
  check(options, 'split_field', 'separator', 'output_fields');
  const field = string(options.split_field, 'split_field');
  const separator = regex(string(options.separator, 'separator', true), 'g');
  const names = fields(options.output_fields, 'output_fields');
  return (row) => {
    const value = read(row, field);
    const parts: string[] = [];
    if (value != null) {
      const text = String(value);
      // Java's positive split limit keeps the rest of the input in the final field.
      let start = 0;
      for (const match of text.matchAll(separator)) {
        if (parts.length === names.length - 1) break;
        if (match.index === 0 && !match[0].length) continue;
        parts.push(text.slice(start, match.index));
        start = match.index + match[0].length;
      }
      parts.push(text.slice(start));
    }
    return { ...row, ...Object.fromEntries(names.map((name, i) => [name, parts[i] ?? null])) };
  };
}

function regexExtract(options: Options): Transform {
  check(options, 'source_field', 'regex_pattern', 'output_fields', 'default_values');
  const field = string(options.source_field, 'source_field');
  const pattern = regex(string(options.regex_pattern, 'regex_pattern'));
  const names = fields(options.output_fields, 'output_fields');
  // An empty alternative gives us the capture slots even if the regex never matches.
  const captures = new RegExp(`(?:${pattern.source})|`).exec('')!.length - 1;
  if (captures !== names.length) invalid(`Expected ${captures} output_fields for regex_pattern`);
  const defaults =
    options.default_values === undefined
      ? undefined
      : list(options.default_values, 'default_values').map((v) => string(v, 'default_values', true));
  if (defaults && defaults.length !== names.length)
    invalid('default_values must match output_fields in length');
  return (row) => {
    const value = read(row, field);
    const match = value == null ? null : pattern.exec(String(value));
    const extra = names.map((name, i) => [name, (match ? match[i + 1] : defaults?.[i]) ?? null]);
    return { ...row, ...Object.fromEntries(extra) };
  };
}

const kinds: Record<RowKind, string> = {
  INSERT: '+I',
  UPDATE_BEFORE: '-U',
  UPDATE_AFTER: '+U',
  DELETE: '-D',
};

function filterRowKind(options: Options): Transform {
  check(options, 'include_kinds', 'exclude_kinds');
  const key = oneOf(options, 'include_kinds', 'exclude_kinds');
  const allowed = new Set(fields(options[key], key).map((name) => choice(name, key, Object.keys(kinds))));
  return (row, ctx) => (allowed.has(ctx.kind) === (key === 'include_kinds') ? row : null);
}

function rowKindExtractor(options: Options): Transform {
  check(options, 'custom_field_name', 'transform_type');
  const name =
    options.custom_field_name === undefined
      ? 'row_kind'
      : string(options.custom_field_name, 'custom_field_name');
  const type =
    options.transform_type === undefined
      ? 'SHORT'
      : choice(options.transform_type, 'transform_type', ['SHORT', 'FULL']);
  return (row, ctx) => {
    if (Object.hasOwn(row, name)) throw new SeaTunnelError('TRANSFORM', `Field '${name}' already exists`);
    const value = type === 'SHORT' ? kinds[ctx.kind] : ctx.kind;
    ctx.kind = 'INSERT';
    return { ...row, [name]: value };
  };
}

export const transforms: Record<string, (options: Options) => Transform> = {
  FieldMapper: fieldMapper,
  Copy: copy,
  Filter: filter,
  FieldRename: renameFields,
  Replace: replace,
  Split: split,
  RegexExtract: regexExtract,
  FilterRowKind: filterRowKind,
  RowKindExtractor: rowKindExtractor,
  JsonPath: jsonPath,
  DataValidator: dataValidator,
};
