import { Decimal } from 'decimal.js';
import { invalid, SeaTunnelError } from './errors.js';
import { parseType, type DataType } from './schema.js';
import {
  arithmetic,
  call,
  cast,
  commonType,
  compare,
  field,
  floating,
  like,
  negate,
  selection,
  truth,
  typed,
  type Expr,
} from './sql/values.js';
import type { Options, Transform } from './types.js';
import { nonempty, only } from './values.js';

type Token = { text: string; kind: 'id' | 'word' | 'string' | 'symbol' | 'number' | 'end'; offset: number };
type Projection = { name: string; expr: Expr } | '*';
type SqlTransform = Transform & { outputTypes: Map<string, DataType> };
type ColumnReference = { path: string[]; offset: number; type: DataType | undefined };

// Unsupported clauses must not become implicit aliases, especially on empty inputs.
const reserved = new Set(
  (
    'SELECT DISTINCT ALL FROM AS WHERE JOIN INNER LEFT RIGHT FULL CROSS OUTER NATURAL ON USING ' +
    'UNION INTERSECT EXCEPT GROUP BY HAVING ORDER LIMIT OFFSET FETCH FOR WINDOW QUALIFY WITH INTO ' +
    'AND OR NOT BETWEEN IN LIKE IS WHEN THEN ELSE END'
  ).split(' '),
);

function lookup(columns: ReadonlyMap<string, DataType>, name: string): DataType | undefined {
  if (columns.has(name)) return columns.get(name);
  const matches = [...columns].filter(([key]) => key.toLowerCase() === name.toLowerCase());
  return matches.length === 1 ? matches[0]![1] : undefined;
}

function tokenize(query: string): Token[] {
  const tokens: Token[] = [];
  const pattern =
    /\s+|--[^\r\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|\x60(?:\x60\x60|[^\x60])*\x60|[a-z_$][a-z0-9_$]*|(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?|>=|<=|<>|!=|\|\||[.,()+*/%=<>;-]/iy;
  let offset = 0;
  while (offset < query.length) {
    const token = pattern.exec(query)?.[0];
    if (!token) invalid('Invalid SQL at character ' + (offset + 1));
    const start = offset;
    offset += token.length;
    const first = token[0]!;
    if (/\s/.test(first) || token.startsWith('--') || token.startsWith('/*')) continue;
    if (first === "'" || first === '"' || first === '\x60') {
      tokens.push({
        text: token.slice(1, -1).replaceAll(first + first, first),
        kind: first === "'" ? 'string' : 'id',
        offset: start,
      });
    } else
      tokens.push({
        text: token,
        kind: /^[a-z_$]/i.test(first) ? 'word' : /^(?:\d|\.\d)/.test(token) ? 'number' : 'symbol',
        offset: start,
      });
  }
  tokens.push({ text: '', kind: 'end', offset });
  return tokens;
}

class Query {
  private readonly tokens: Token[];
  private readonly references: ColumnReference[] = [];
  private index = 0;
  private table = '';
  private alias = '';

  constructor(
    query: string,
    private readonly columns: ReadonlyMap<string, DataType>,
    private readonly strictColumns: boolean,
  ) {
    this.tokens = tokenize(query);
  }
  private get token(): Token {
    return this.tokens[this.index]!;
  }
  private get keyword(): string {
    return ['word', 'symbol'].includes(this.token.kind) ? this.token.text.toUpperCase() : '';
  }
  private fail(message: string): never {
    invalid(message + ' at SQL character ' + (this.token.offset + 1));
  }
  private take(key: string) {
    if (this.keyword !== key) return false;
    this.index++;
    return true;
  }
  private expect(key: string) {
    if (!this.take(key)) this.fail('Expected ' + key);
  }
  private identifier() {
    if (!['word', 'id'].includes(this.token.kind) || !this.token.text || reserved.has(this.keyword))
      this.fail('Expected an identifier');
    return this.tokens[this.index++]!.text;
  }

  private qualifier(name: string): boolean {
    return [this.table, this.alias].some((key) => key.toLowerCase() === name.toLowerCase());
  }

  // Check every field, even inside a predicate or a branch that short-circuits.
  private bindColumns(): void {
    for (const ref of this.references) {
      const path = ref.path;
      if (path.length > 1 && this.qualifier(path[0]!)) ref.path = path.slice(1);
      let type = lookup(this.columns, ref.path[0]!);
      for (const key of ref.path.slice(1)) {
        if (type?.kind === 'json') break;
        if (type?.kind === 'map') type = type.value;
        else if (type?.kind === 'row')
          type = lookup(new Map(type.schema.columns.map((column) => [column.name, column.type])), key);
        else type = undefined;
      }
      if (!type && this.strictColumns)
        invalid(`Missing or ambiguous column ${path.join('.')} at SQL character ${ref.offset + 1}`);
      ref.type = type;
    }
  }

  compile(inputs: string[]): SqlTransform {
    this.expect('SELECT');
    const selections: Projection[] = [];
    const names = new Set<string>();
    let wildcard: Token | undefined;
    do {
      const dot = this.tokens[this.index + 1];
      const star = this.tokens[this.index + 2];
      const qualified =
        dot?.kind === 'symbol' && dot.text === '.' && star?.kind === 'symbol' && star.text === '*';
      if (qualified || this.keyword === '*') {
        if (wildcard) this.fail('Duplicate wildcard');
        wildcard = this.token;
        if (qualified) {
          this.identifier();
          this.expect('.');
        }
        this.expect('*');
        selections.push('*');
        continue;
      }
      const first = this.index;
      const expr = this.expression();
      const last = this.tokens[this.index - 1]!;
      let name =
        this.index === first + 1 || this.tokens[this.index - 2]?.text === '.'
          ? last.text
          : 'EXPR$' + selections.length;
      if (this.take('AS') || (this.keyword !== 'FROM' && ['word', 'id'].includes(this.token.kind)))
        name = this.identifier();
      if (names.has(name)) this.fail('Duplicate output column ' + name);
      names.add(name);
      selections.push({ name, expr });
    } while (this.take(','));
    this.expect('FROM');
    this.table = this.identifier();
    if (inputs.length !== 1) invalid('Sql requires exactly one input dataset');
    if (
      !/^(source|transform)\[\d+\]\./.test(inputs[0]!) &&
      this.table.toLowerCase() !== inputs[0]!.toLowerCase()
    )
      invalid('SQL FROM must match ' + inputs[0]);
    if (this.take('AS') || (this.keyword !== 'WHERE' && ['word', 'id'].includes(this.token.kind)))
      this.alias = this.identifier();
    const predicate = this.take('WHERE') ? this.expression() : undefined;
    this.take(';');
    if (this.token.kind !== 'end') this.fail('Unexpected token after SELECT');
    if (wildcard && wildcard.kind !== 'symbol' && !this.qualifier(wildcard.text))
      invalid(`Unknown wildcard qualifier ${wildcard.text} at SQL character ${wildcard.offset + 1}`);
    this.bindColumns();
    const outputTypes = new Map<string, DataType>();
    for (const selection of selections) {
      if (selection === '*') {
        for (const [key, type] of this.columns) {
          if (this.strictColumns && names.has(key)) invalid('Duplicate output column ' + key);
          outputTypes.set(key, type);
        }
      } else {
        const type = selection.expr.type?.();
        if (type) outputTypes.set(selection.name, type);
      }
    }
    const transform: Transform = (row) => {
      if (predicate && !truth(predicate(row))) return null;
      if (selections.length === 1 && selections[0] === '*') return row;
      const result = new Map<string, unknown>();
      const put = (key: string, value: unknown) => {
        if (result.has(key)) throw new SeaTunnelError('SQL', 'Duplicate output column ' + key);
        result.set(key, Decimal.isDecimal(value) ? value.toFixed() : value);
      };
      for (const select of selections) {
        if (select === '*') for (const [key, value] of Object.entries(row)) put(key, value);
        else put(select.name, select.expr(row));
      }
      return Object.fromEntries(result);
    };
    return Object.assign(transform, { outputTypes });
  }

  private expression(): Expr {
    let expr = this.and();
    while (this.take('OR')) {
      const left = expr;
      const right = this.and();
      expr = (row) => {
        const a = truth(left(row));
        if (a === true) return true;
        const b = truth(right(row));
        return b === true ? true : a === null ? null : b;
      };
    }
    return expr;
  }
  private and(): Expr {
    let expr = this.condition();
    while (this.take('AND')) {
      const left = expr;
      const right = this.condition();
      expr = (row) => {
        const a = truth(left(row));
        if (a === false) return false;
        const b = truth(right(row));
        return b === false ? false : a === null ? null : b;
      };
    }
    return expr;
  }

  private condition(): Expr {
    if (this.take('NOT')) {
      const inner = this.condition();
      return (row) => negate(inner(row));
    }
    const left = this.math();
    const op = this.keyword;
    if (['=', '<>', '!=', '>', '<', '>=', '<='].includes(op)) {
      this.index++;
      const right = this.math();
      return (row) => compare(op, row, left, right);
    }
    if (this.take('IS')) {
      const not = this.take('NOT');
      if (this.take('NULL')) return (row) => (left(row) == null) !== not;
      if (!['TRUE', 'FALSE'].includes(this.keyword)) this.fail('Expected NULL, TRUE or FALSE');
      const expected = this.keyword === 'TRUE';
      this.index++;
      return (row) => (truth(left(row)) === expected) !== not;
    }
    const not = this.take('NOT');
    let test: Expr;
    if (this.take('BETWEEN')) {
      const low = this.math();
      this.expect('AND');
      const high = this.math();
      test = (row) => {
        const value = left(row);
        const a = compare('>=', row, left, low, value);
        const b = compare('<=', row, left, high, value);
        return a === false || b === false ? false : a && b;
      };
    } else if (this.take('IN')) {
      this.expect('(');
      const list = this.arguments();
      if (!list.length) this.fail('Expected at least one IN value');
      test = (row) => {
        const value = left(row);
        let found: boolean | null = false;
        for (const item of list) {
          const result = compare('=', row, left, item, value);
          if (result) return true;
          if (result === null) found = null;
        }
        return found;
      };
    } else if (this.take('LIKE')) {
      const pattern = this.math();
      test = (row) => like(left(row), pattern(row));
    } else {
      if (not) this.fail('Expected BETWEEN, IN or LIKE');
      return left;
    }
    return not ? (row) => negate(test(row)) : test;
  }

  private math(level = 0): Expr {
    const ops = [['||'], ['+', '-'], ['*', '/', '%']][level];
    if (!ops) return this.primary();
    let expr = this.math(level + 1);
    while (ops.includes(this.keyword)) {
      const op = this.keyword;
      this.index++;
      const left = expr;
      const right = this.math(level + 1);
      expr = typed(
        (row) => arithmetic(op, left(row), right(row), floating(left) || floating(right)),
        () => {
          if (op === '||') return { kind: 'string' };
          const result = commonType([left, right]);
          if (result?.kind === 'float') return { kind: 'double' };
          return result;
        },
      );
    }
    return expr;
  }

  private arguments(): Expr[] {
    const args: Expr[] = [];
    if (!this.take(')')) {
      do {
        args.push(this.expression());
      } while (this.take(','));
      this.expect(')');
    }
    return args;
  }
  private primary(): Expr {
    if (this.take('(')) {
      const expr = this.expression();
      this.expect(')');
      return expr;
    }
    if (this.take('+')) return this.primary();
    if (this.take('-')) {
      const expr = this.primary();
      return typed((row) => arithmetic('-', 0, expr(row), floating(expr)), expr.type);
    }
    if (this.take('NULL')) return typed(() => null, { kind: 'null' });
    if (this.take('TRUE')) return typed(() => true, { kind: 'boolean' });
    if (this.take('FALSE')) return typed(() => false, { kind: 'boolean' });
    if (this.take('CASE')) return this.caseExpr();
    if (this.take('CAST')) {
      this.expect('(');
      const expr = this.expression();
      this.expect('AS');
      let name = this.identifier();
      if (this.take('(')) {
        const parts = [];
        do {
          if (this.token.kind !== 'number') this.fail('Expected type parameter');
          parts.push(this.token.text);
          this.index++;
        } while (this.take(','));
        name += '(' + parts.join(',') + ')';
        this.expect(')');
      }
      const type = parseType(name);
      this.expect(')');
      return typed((row) => cast(expr(row), type), type);
    }
    const token = this.token;
    if (token.kind === 'string') {
      this.index++;
      return typed(() => token.text, { kind: 'string' });
    }
    if (token.kind === 'number') {
      this.index++;
      const n = Number(token.text);
      const value = !Number.isSafeInteger(n) && /^\d+$/.test(token.text) ? BigInt(token.text) : n;
      if (typeof value === 'number' && !Number.isFinite(value)) this.fail('Non-finite SQL number');
      return typed(() => value, {
        kind: /[.e]/i.test(token.text) ? 'double' : typeof value === 'bigint' ? 'bigint' : 'int',
      });
    }
    const name = this.identifier();
    if (this.take('(')) return call(name.toUpperCase(), this.arguments());
    const path = [name];
    while (this.take('.')) path.push(this.identifier());
    const ref: ColumnReference = { path, offset: token.offset, type: undefined };
    this.references.push(ref);
    return typed(
      (row) => {
        let value: unknown = row;
        for (const key of ref.path) value = field(value, key);
        return value;
      },
      () => ref.type,
    );
  }
  private caseExpr(): Expr {
    const base = this.keyword === 'WHEN' ? undefined : this.expression();
    const cases: [Expr, Expr][] = [];
    do {
      this.expect('WHEN');
      const predicate = this.expression();
      this.expect('THEN');
      cases.push([predicate, this.expression()]);
    } while (this.keyword === 'WHEN');
    const fallback = this.take('ELSE') ? this.expression() : typed(() => null, { kind: 'null' });
    this.expect('END');
    return selection(
      (row) => {
        const value = base?.(row);
        for (const [when, then] of cases) {
          if (base ? compare('=', row, base, when, value) : truth(when(row))) return then(row);
        }
        return fallback(row);
      },
      [...cases.map(([, then]) => then), fallback],
    );
  }
}

export function sql(
  options: Options,
  inputs: string[],
  columns: ReadonlyMap<string, DataType> = new Map(),
  strictColumns = false,
): SqlTransform {
  only(options, ['query', 'engine']);
  if (!['ZETA', 'INTERNAL'].includes(String(options.engine ?? 'ZETA').toUpperCase()))
    invalid('Expected ZETA or INTERNAL');
  return new Query(nonempty(options.query, 'query'), columns, strictColumns).compile(inputs);
}
