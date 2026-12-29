import { Decimal } from 'decimal.js';
import { invalid, SeaTunnelError } from '../errors.js';
import { convertValue, type DataType } from '../schema.js';
import type { Row } from '../types.js';
import { isRow } from '../values.js';

export type Expr = ((row: Row) => unknown) & { type?: () => DataType | undefined };
const Exact = Decimal.clone({ precision: 80 });

// The SELECT list is parsed before FROM binds the table alias. Resolve each type
// once after binding, including the types of nested expressions.
export function typed(
  read: Expr,
  hint: DataType | undefined | (() => DataType | undefined),
  mode: 'expression' | 'selection' = 'expression',
): Expr {
  function type(): DataType | undefined {
    if (typeof hint === 'function') hint = hint();
    return hint;
  }
  return Object.assign(
    (row: Row) => {
      const value = read(row);
      const output = type();
      if (output?.kind === 'decimal' && value != null) {
        const n = exact(value);
        // Arithmetic may produce more whole digits than an operand's declared precision.
        if (mode === 'selection' && !n.isZero() && n.e >= 38 - output.scale)
          throw new SeaTunnelError('SQL', `Selected value exceeds DECIMAL(38,${output.scale})`);
        return n.toFixed(output.scale, Decimal.ROUND_HALF_UP);
      }
      return value;
    },
    { type },
  );
}

export function floating(expr: Expr): boolean {
  const kind = expr.type?.()?.kind;
  return kind === 'float' || kind === 'double';
}

const numericOrder = ['tinyint', 'smallint', 'int', 'bigint', 'float', 'double', 'decimal'];
const integerDigits = new Map([
  ['tinyint', 3],
  ['smallint', 5],
  ['int', 10],
  ['bigint', 19],
]);

export function commonType(expressions: Expr[]): DataType | undefined {
  let result: DataType | undefined;
  for (const expression of expressions) {
    const type = expression.type?.();
    if (!type || type.kind === 'null') continue;
    if (!result) result = type;
    else if (result.kind === 'decimal' && type.kind === 'decimal') {
      result = {
        kind: 'decimal',
        precision: Math.max(result.precision, type.precision),
        scale: Math.max(result.scale, type.scale),
      };
    } else if (result.kind !== type.kind) {
      const a = numericOrder.indexOf(result.kind);
      const b = numericOrder.indexOf(type.kind);
      if (a < 0 || b < 0) return;
      if (a < b) result = type;
    }
  }
  return result;
}

// A selection can return any branch unchanged. Reserve room for the widest
// whole part as well as the largest scale, even when they come from different branches.
function selectionType(expressions: Expr[]): DataType | undefined {
  let whole = 0;
  let approximate = false;
  for (const expression of expressions) {
    const type = expression.type?.();
    // An untyped column may hold text. Keep the selected value in its original form.
    if (!type) return;
    if (type.kind === 'double' || type.kind === 'float') approximate = true;
    const digits =
      type.kind === 'decimal' ? type.precision - type.scale : (integerDigits.get(type.kind) ?? 0);
    whole = Math.max(whole, digits);
  }
  const result = commonType(expressions);
  if (result?.kind !== 'decimal') return result;
  // Floating branches have no fixed scale. Keep their numbers and the exact
  // decimal branch's text, using numeric comparisons for either representation.
  if (approximate) return { kind: 'double' };
  return { kind: 'decimal', precision: Math.min(38, whole + result.scale), scale: result.scale };
}

export function selection(read: Expr, branches: Expr[]): Expr {
  return typed(read, () => selectionType(branches), 'selection');
}

export function field(row: unknown, key: string) {
  if (row == null) return null;
  if (isRow(row)) {
    if (Object.hasOwn(row, key)) return row[key];
    const matches = Object.keys(row).filter((k) => k.toLowerCase() === key.toLowerCase());
    if (matches.length === 1) return row[matches[0]!];
  }
  throw new SeaTunnelError('SQL', 'Missing or ambiguous column ' + key);
}

export function truth(value: unknown): boolean | null {
  if (value == null) return null;
  if (typeof value === 'boolean') return value;
  throw new SeaTunnelError('SQL', 'Expected a boolean predicate');
}

export function negate(value: unknown) {
  const result = truth(value);
  return result === null ? null : !result;
}

function exact(value: unknown): Decimal {
  if (Decimal.isDecimal(value)) return value;
  if (
    typeof value === 'bigint' ||
    (typeof value === 'number' && Number.isFinite(value)) ||
    (typeof value === 'string' && /^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(value))
  )
    return new Exact(String(value));
  throw new SeaTunnelError('SQL', 'Expected a finite numeric value');
}

export function compare(op: string, row: Row, left: Expr, right: Expr, a = left(row)) {
  const b = right(row);
  if (a == null || b == null) return null;
  let order: number;
  if (
    typeof a === 'string' &&
    typeof b === 'string' &&
    left.type?.()?.kind !== 'decimal' &&
    right.type?.()?.kind !== 'decimal' &&
    !floating(left) &&
    !floating(right)
  )
    order = a < b ? -1 : a > b ? 1 : 0;
  else if (typeof a === 'boolean' && typeof b === 'boolean') order = Number(a) - Number(b);
  else order = exact(a).cmp(exact(b));
  switch (op) {
    case '=':
      return order === 0;
    case '<>':
    case '!=':
      return order !== 0;
    case '>':
      return order > 0;
    case '>=':
      return order >= 0;
    case '<':
      return order < 0;
    case '<=':
      return order <= 0;
    default:
      invalid('Unexpected comparison ' + op);
  }
}

export function arithmetic(op: string, a: unknown, b: unknown, floating = false): unknown {
  if (a == null || b == null) return null;
  if (op === '||') return String(a) + String(b);
  const x = exact(a);
  const y = exact(b);
  if ((op === '/' || op === '%') && y.isZero()) throw new SeaTunnelError('SQL', 'Division by zero');
  const integral =
    !floating &&
    (typeof a === 'bigint' || Number.isSafeInteger(a)) &&
    (typeof b === 'bigint' || Number.isSafeInteger(b));
  const result =
    op === '+'
      ? x.plus(y)
      : op === '-'
        ? x.minus(y)
        : op === '*'
          ? x.times(y)
          : op === '/'
            ? integral
              ? x.divToInt(y)
              : x.div(y)
            : x.mod(y);
  if (Decimal.isDecimal(a) || Decimal.isDecimal(b) || typeof a === 'string' || typeof b === 'string')
    return result;
  const n = result.toNumber();
  if (
    !floating &&
    result.isInteger() &&
    (!Number.isSafeInteger(n) || typeof a === 'bigint' || typeof b === 'bigint')
  )
    return BigInt(result.toFixed(0));
  if (!Number.isFinite(n)) throw new SeaTunnelError('SQL', 'Numeric overflow');
  return integral && n === 0 ? 0 : n;
}

export function cast(value: unknown, type: DataType) {
  if (value == null) return null;
  if (type.kind === 'decimal') {
    const n = exact(value).toDecimalPlaces(
      type.scale,
      typeof value === 'number' ? Decimal.ROUND_HALF_UP : Decimal.ROUND_CEIL,
    );
    convertValue(type, n.toFixed());
    return n;
  }
  if (['tinyint', 'smallint', 'int', 'bigint'].includes(type.kind))
    return convertValue(type, exact(value).trunc().toFixed());
  return convertValue(type, Decimal.isDecimal(value) ? value.toFixed() : value);
}

export function like(value: unknown, pattern: unknown) {
  if (value == null || pattern == null) return null;
  const source = String(pattern)
    .replace(/[.*+?^{}()|[\]\\]/g, '\\$&')
    .replaceAll('%', '.*')
    .replaceAll('_', '.');
  return new RegExp('^' + source + '$', 'su').test(String(value));
}

function whole(n: unknown) {
  const value = exact(n).toNumber();
  if (!Number.isSafeInteger(value)) throw new SeaTunnelError('SQL', 'Expected an integer argument');
  return value;
}

const size = (v: unknown) => String(v).length;
const signatures: Record<string, [number, number, (...args: unknown[]) => unknown]> = {
  UPPER: [1, 1, (a) => String(a).toUpperCase()],
  LOWER: [1, 1, (a) => String(a).toLowerCase()],
  TRIM: [1, 1, (a) => String(a).trim()],
  LTRIM: [1, 1, (a) => String(a).trimStart()],
  RTRIM: [1, 1, (a) => String(a).trimEnd()],
  LENGTH: [1, 1, size],
  CHAR_LENGTH: [1, 1, size],
  CONCAT: [1, Infinity, (...values) => values.join('')],
  REPLACE: [3, 3, (a, b, c) => String(a).split(String(b)).join(String(c))],
  SUBSTRING: [
    2,
    3,
    (a, b, c) => {
      const start = whole(b);
      const from = start < 0 ? start : Math.max(0, start - 1);
      const tail = String(a).slice(from);
      return tail.length ? (c === undefined ? tail : tail.slice(0, Math.max(0, whole(c)))) : null;
    },
  ],
  ABS: [1, 1, (a) => (exact(a).isNegative() ? arithmetic('-', 0, a) : a)],
  ROUND: [
    1,
    2,
    (a, b = 0) => {
      const places = whole(b);
      if (Math.abs(places) > 100) throw new SeaTunnelError('SQL', 'ROUND precision exceeds 100');
      const factor = new Exact(10).pow(places);
      const result = exact(a).mul(factor).toDecimalPlaces(0, Decimal.ROUND_HALF_UP).div(factor);
      return Decimal.isDecimal(a) || typeof a === 'string'
        ? result
        : typeof a === 'bigint'
          ? BigInt(result.toFixed(0))
          : result.toNumber();
    },
  ],
  FLOOR: [
    1,
    1,
    (a) => (typeof a === 'bigint' ? a : typeof a === 'number' ? Math.floor(a) : exact(a).floor()),
  ],
  CEIL: [1, 1, (a) => (typeof a === 'bigint' ? a : typeof a === 'number' ? Math.ceil(a) : exact(a).ceil())],
};

export function call(name: string, args: Expr[]): Expr {
  if ((name === 'COALESCE' && args.length) || (name === 'IFNULL' && args.length === 2)) {
    return selection((row) => {
      for (const fn of args) {
        const value = fn(row);
        if (value != null) return value;
      }
      return null;
    }, args);
  }
  if (name === 'NULLIF' && args.length === 2)
    return typed((row) => {
      const a = args[0]!(row);
      return compare('=', row, args[0]!, args[1]!, a) ? null : a;
    }, args[0]!.type);
  if (name === 'IF' && args.length === 3)
    return selection((row) => (truth(args[0]!(row)) ? args[1]!(row) : args[2]!(row)), args.slice(1));
  if (name === 'SUBSTR') name = 'SUBSTRING';
  if (name === 'CEILING') name = 'CEIL';
  const signature = signatures[name];
  if (!signature || args.length < signature[0] || args.length > signature[1])
    invalid('Unsupported function or argument count for ' + name);
  return typed(
    (row) => {
      const values = args.map((fn) => fn(row));
      return name !== 'CONCAT' && (values.includes(null) || values.includes(undefined))
        ? null
        : signature[2](...values);
    },
    () => {
      if (['ABS', 'ROUND', 'FLOOR', 'CEIL'].includes(name)) return args[0]!.type?.();
      return { kind: name === 'LENGTH' || name === 'CHAR_LENGTH' ? 'int' : 'string' };
    },
  );
}
