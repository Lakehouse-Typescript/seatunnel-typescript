import { SeaTunnelError } from '../errors.js';
import { convertValue, parseType } from '../schema.js';
import type { Options, Transform } from '../types.js';
import { isRow, parseJson } from '../values.js';
import { check, choice, invalid, list, object, read, string, unique } from './options.js';

const wildcard = Symbol('wildcard');

export function compilePath(path: string, allowMissing = false) {
  if (!path.startsWith('$')) invalid('JsonPath paths must start with $');
  const segments: (string | number | typeof wildcard)[] = [];
  const part =
    /\.([^.[\]*\s]+|\*)|\[(?:(0|[1-9]\d*|\*)|"((?:[^"\\]|\\["\\])*)"|'((?:[^'\\]|\\['\\])*)')\]/y;
  for (let pos = 1; pos < path.length;) {
    part.lastIndex = pos;
    const match = part.exec(path);
    if (!match) invalid(`Unsupported JsonPath syntax at character ${pos + 1}`);
    const [, name, index, doubleQuoted, singleQuoted] = match;
    if (name === '*' || index === '*') segments.push(wildcard);
    else if (index !== undefined) segments.push(Number(index));
    else segments.push(name ?? (doubleQuoted ?? singleQuoted!).replace(/\\(.)/g, '$1'));
    pos = part.lastIndex;
  }
  return (root: unknown) => {
    let many = false;
    let values = [root];
    for (const key of segments) {
      const next: unknown[] = [];
      for (const value of values) {
        if (key === wildcard) {
          if (isRow(value) || Array.isArray(value)) {
            for (const child of Object.values(value)) next.push(child);
          } else if (!many) throw new Error('Expected an object or array');
        } else if (typeof key === 'number' && Array.isArray(value) && Object.hasOwn(value, key)) {
          next.push(value[key]);
        } else if (typeof key === 'string' && isRow(value) && Object.hasOwn(value, key)) {
          next.push(value[key]);
        } else if (!many) {
          if (allowMissing) return undefined;
          throw new Error('Path did not select a value');
        }
      }
      if (key === wildcard) many = true;
      values = next;
    }
    return many ? values : values[0];
  };
}

function columns(entry: unknown) {
  const option = object(entry, 'columns');
  check(option, 'src_field', 'dest_field', 'dest_type', 'path', 'column_error_handle_way');
  const source = string(option.src_field, 'src_field');
  const policy =
    option.column_error_handle_way === undefined
      ? undefined
      : choice(option.column_error_handle_way, 'column_error_handle_way', ['FAIL', 'SKIP', 'SKIP_ROW']);
  const batch = Array.isArray(option.path);
  const paths = batch ? list(option.path, 'path') : [option.path];
  const targets = batch ? list(option.dest_field, 'dest_field') : [option.dest_field];
  const types = batch
    ? list(option.dest_type, 'dest_type')
    : [option.dest_type === undefined ? 'STRING' : option.dest_type];
  if (paths.length !== targets.length || paths.length !== types.length) {
    invalid('path, dest_field and dest_type must have equal length');
  }
  return paths.map((path, i) => {
    const target = string(targets[i], 'dest_field');
    const type = parseType(string(types[i], 'dest_type'));
    const select = compilePath(string(path, 'path'));
    return {
      source,
      target,
      policy,
      project(root: unknown): unknown {
        return convertValue(type, select(root));
      },
    };
  });
}

function decode(input: unknown): unknown {
  if (typeof input === 'string') return parseJson(input);
  if (input instanceof Uint8Array)
    return parseJson(new TextDecoder('utf-8', { fatal: true }).decode(input));
  if (isRow(input) || Array.isArray(input)) return input;
  throw new Error('Expected JSON text, bytes, object or array');
}

export function jsonPath(options: Options): Transform {
  check(options, 'columns', 'row_error_handle_way');
  const rules = list(options.columns, 'columns').flatMap(columns);
  unique(
    rules.map((rule) => rule.target),
    'JsonPath destination fields',
  );
  const skip =
    options.row_error_handle_way !== undefined &&
    choice(options.row_error_handle_way, 'row_error_handle_way', ['FAIL', 'SKIP']) === 'SKIP';
  return (row) => {
    const parsed = new Map<string, unknown>();
    const result: [string, unknown][] = [];
    for (const { source, target, policy, project } of rules) {
      const input = read(row, source);
      try {
        if (input == null) {
          result.push([target, null]);
          continue;
        }
        if (!parsed.has(source)) parsed.set(source, decode(input));
        result.push([target, project(parsed.get(source))]);
      } catch {
        if (policy === 'SKIP') result.push([target, null]);
        else if (policy === 'SKIP_ROW' || (!policy && skip)) return null;
        else
          throw new SeaTunnelError('TRANSFORM', `JsonPath failed to extract '${target}' from '${source}'`);
      }
    }
    return { ...row, ...Object.fromEntries(result) };
  };
}
