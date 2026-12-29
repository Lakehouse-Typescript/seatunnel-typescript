import { invalid, SeaTunnelError } from './errors.js';
import type { Options, Row, RowKind } from './types.js';

export function isRow(value: unknown): value is Row {
  if (!value || typeof value !== 'object') return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

export function assertRow(value: unknown): asserts value is Row {
  if (!isRow(value)) throw new SeaTunnelError('ROW', 'Expected a row object');
}

export function assertKind(value: unknown): asserts value is RowKind {
  if (value !== 'INSERT' && value !== 'UPDATE_BEFORE' && value !== 'UPDATE_AFTER' && value !== 'DELETE')
    throw new SeaTunnelError('ROW', 'Expected INSERT, UPDATE_BEFORE, UPDATE_AFTER or DELETE');
}

export function only(options: Options, allowed: string[]): void {
  for (const key of Object.keys(options)) if (!allowed.includes(key)) invalid('Unknown option ' + key);
}

export function nonempty(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value.trim()) invalid(label + ' must be a non-empty string');
  return value;
}

export function integer(value: unknown, label: string, min = 0, max = Number.MAX_SAFE_INTEGER): number {
  if (typeof value === 'string' && /^[0-9]+$/.test(value)) value = Number(value);
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max)
    invalid(label + ' must be an integer from ' + min + ' to ' + max);
  return value;
}

/** Node 22 supplies the original token to the JSON reviver, even after Number has rounded it. */
export function parseJson(text: string): unknown {
  // The reviver sees each surviving object field and one synthetic root property.
  let fields = -1;
  const parsed: unknown = JSON.parse(
    text,
    function (_key: string, value: unknown, context?: { source?: string }) {
      if (!Array.isArray(this)) fields++;
      if (typeof value !== 'number') return value;
      const token = context?.source;
      if (!Number.isSafeInteger(value) && token && /^-?\d+$/.test(token)) return BigInt(token);
      if (!Number.isFinite(value)) throw new SeaTunnelError('ROW', 'Non-finite JSON number');
      return value;
    },
  );
  if (!text.includes(',')) return parsed;

  // Valid JSON has one unquoted colon per original field. A surplus means
  // JSON.parse merged duplicate names, including equivalent escape sequences.
  let quoted = false;
  for (let i = 0; i < text.length; i++) {
    if (text[i] === '\\') i++;
    else if (text[i] === '"') quoted = !quoted;
    else if (!quoted && text[i] === ':' && --fields < 0)
      throw new SeaTunnelError('ROW', 'Duplicate JSON field');
  }
  return parsed;
}

export function stringifyJson(value: unknown): string {
  const text = JSON.stringify(value, function (key, item: unknown) {
    if (typeof item === 'bigint')
      return (JSON as JSON & { rawJSON(text: string): unknown }).rawJSON(String(item));
    if (item instanceof Uint8Array) return Buffer.from(item).toString('base64');
    // Buffer.toJSON runs before the replacer. Check the original slot so an ordinary
    // record containing { type: 'Buffer', data: [...] } keeps its meaning.
    if (isRow(item) && item.type === 'Buffer') {
      const original: unknown = Object.getOwnPropertyDescriptor(this, key)?.value;
      if (Buffer.isBuffer(original)) return original.toString('base64');
    }
    if (typeof item === 'number' && !Number.isFinite(item))
      throw new SeaTunnelError('ROW', 'Non-finite JSON number');
    return item;
  });
  if (text === undefined) throw new SeaTunnelError('ROW', 'Expected a JSON value');
  return text;
}
