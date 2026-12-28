import { Decimal } from 'decimal.js';
import { SeaTunnelError } from '../errors.js';
import type { Options, Transform } from '../types.js';
import { integer } from '../values.js';
import { check, choice, flag, invalid, list, object, read, regex, string } from './options.js';

type Predicate = (value: unknown) => boolean;

function bound(value: unknown, name: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value === 'bigint' || (typeof value === 'number' && Number.isFinite(value)))
    return String(value);
  return string(value, name);
}

const numeric = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[Ee][+-]?\d+)?$/;

function compare(left: string, right: string): number {
  if (numeric.test(left) && numeric.test(right)) return new Decimal(left).cmp(right);
  return left < right ? -1 : left > right ? 1 : 0;
}

function predicate(options: Options, type: string): Predicate {
  const common = ['rule_type', 'custom_message'];
  switch (type) {
    case 'NOT_NULL':
      check(options, ...common);
      return (value) => value != null;
    case 'LENGTH': {
      check(options, ...common, 'exact_length', 'min_length', 'max_length');
      const length = (key: string) => (options[key] === undefined ? undefined : integer(options[key], key));
      const exact = length('exact_length');
      const min = length('min_length');
      const max = length('max_length');
      if (exact === undefined && min === undefined && max === undefined)
        invalid('LENGTH needs a length bound');
      const lo = min ?? 0;
      const hi = max ?? Infinity;
      if (lo > hi || (exact !== undefined && (exact < lo || exact > hi)))
        invalid('Inconsistent LENGTH bounds');
      return (value) => {
        if (value == null) return true;
        const size =
          Array.isArray(value) || value instanceof Uint8Array ? value.length : String(value).length;
        return size >= lo && size <= hi && (exact === undefined || size === exact);
      };
    }
    case 'RANGE': {
      check(options, ...common, 'min_value', 'max_value', 'min_inclusive', 'max_inclusive');
      const min = bound(options.min_value, 'min_value');
      const max = bound(options.max_value, 'max_value');
      const minInclusive = flag(options, 'min_inclusive', true);
      const maxInclusive = flag(options, 'max_inclusive', true);
      if (min === undefined && max === undefined) invalid('RANGE needs min_value or max_value');
      if (min !== undefined && max !== undefined) {
        const order = compare(min, max);
        if (order > 0 || (order === 0 && !(minInclusive && maxInclusive)))
          invalid('Inconsistent RANGE bounds');
      }
      return (value) => {
        if (value == null) return true;
        if (typeof value === 'number' && !Number.isFinite(value)) return false;
        const text = String(value);
        return (
          (min === undefined || compare(text, min) >= (minInclusive ? 0 : 1)) &&
          (max === undefined || compare(text, max) <= (maxInclusive ? 0 : -1))
        );
      };
    }
    case 'REGEX': {
      check(options, ...common, 'pattern', 'case_sensitive');
      const pattern = string(options.pattern, 'pattern', true);
      const test = regex(`^(?:${pattern})$`, flag(options, 'case_sensitive', true) ? '' : 'i');
      return (value) => value == null || test.test(String(value));
    }
    default:
      invalid(`Unsupported rule_type '${type}'`);
  }
}

function compile(entry: unknown) {
  const { field_name, ...options } = object(entry, 'field_rules');
  const field = string(field_name, 'field_name');
  if (options.rules !== undefined) check(options, 'rules');
  const rules = options.rules === undefined ? [options] : list(options.rules, 'rules');
  return rules.map((rule) => {
    const spec = object(rule, 'rule');
    const type = string(spec.rule_type, 'rule_type').toUpperCase();
    const message =
      spec.custom_message === undefined
        ? `${type} validation failed`
        : string(spec.custom_message, 'custom_message');
    return { field, message, valid: predicate(spec, type) };
  });
}

export function dataValidator(options: Options): Transform {
  check(options, 'field_rules', 'row_error_handle_way');
  const rules = list(options.field_rules, 'field_rules').flatMap(compile);
  const skip =
    options.row_error_handle_way !== undefined &&
    choice(options.row_error_handle_way, 'row_error_handle_way', ['FAIL', 'SKIP']) === 'SKIP';
  return (row) => {
    const failures: string[] = [];
    for (const { field, message, valid } of rules) {
      if (!valid(read(row, field))) failures.push(`${field}: ${message}`);
    }
    if (!failures.length) return row;
    if (skip) return null;
    throw new SeaTunnelError('TRANSFORM', failures.join('; '));
  };
}
