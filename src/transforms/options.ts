import { invalid, SeaTunnelError } from '../errors.js';
import { isRow, only } from '../values.js';
import type { Options, Row } from '../types.js';

export { invalid };

export function check(options: Options, ...keys: string[]): void {
  only(options, keys);
}

export function oneOf(options: Options, left: string, right: string): string {
  if (Object.hasOwn(options, left) === Object.hasOwn(options, right)) {
    invalid(`Specify exactly one of ${left} and ${right}`);
  }
  return Object.hasOwn(options, left) ? left : right;
}

export function object(value: unknown, name: string): Options {
  if (!isRow(value)) invalid(`${name} must be an object`);
  return value;
}

export function list(value: unknown, name: string): unknown[] {
  if (!Array.isArray(value) || !value.length) invalid(`${name} must be a non-empty list`);
  return value;
}

export function string(value: unknown, name: string, allowEmpty = false): string {
  if (typeof value !== 'string' || (!allowEmpty && !value.trim())) {
    invalid(`${name} must be a ${allowEmpty ? '' : 'non-blank '}string`);
  }
  return value;
}

export function unique(names: string[], label: string): void {
  if (new Set(names).size !== names.length) invalid(`${label} must be unique`);
}

export function fields(value: unknown, name: string): string[] {
  const result = list(value, name).map((field) => string(field, name));
  unique(result, name);
  return result;
}

export function flag(options: Options, name: string, fallback = false): boolean {
  const value = options[name];
  if (value === undefined) return fallback;
  if (typeof value === 'boolean') return value;
  invalid(`${name} must be a boolean`);
}

export function choice<T extends string>(value: unknown, name: string, allowed: readonly T[]): T {
  const result = string(value, name).toUpperCase();
  const match = allowed.find((item) => item === result);
  if (!match) invalid(`${name} must be one of ${allowed.join(', ')}`);
  return match;
}

export function regex(source: string, flags = ''): RegExp {
  try {
    return new RegExp(source, flags);
  } catch (cause) {
    throw new SeaTunnelError('CONFIG', 'Invalid regular expression', { cause });
  }
}

export function read(row: Row, name: string): unknown {
  if (!Object.hasOwn(row, name)) throw new SeaTunnelError('TRANSFORM', `Missing input field '${name}'`);
  return row[name];
}
