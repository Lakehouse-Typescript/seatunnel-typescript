import { invalid } from './errors.js';
import type { JobConfig, Options, PluginConfig } from './types.js';
import { isRow, nonempty, parseJson } from './values.js';

export interface ParseOptions {
  /** HOCON also accepts JSON syntax. Use json for strict JSON and literal strings. */
  format?: 'json' | 'hocon';
  /** Only explicitly supplied values participate in substitution. */
  variables?: Readonly<Record<string, string>>;
}

type Section = 'source' | 'transform' | 'sink';

function section(key: string): key is Section {
  return key === 'source' || key === 'transform' || key === 'sink';
}

function record(value: unknown, path: string): Options {
  if (!isRow(value)) invalid(`${path} must be a plain object`);
  return value;
}

function namedPlugin(name: string, value: unknown, path: string): PluginConfig {
  const options = record(value, path);
  if (Object.hasOwn(options, 'plugin_name') && options.plugin_name !== name) {
    invalid(`${path}.plugin_name conflicts with the plugin block name`);
  }
  return { ...options, plugin_name: name };
}

function plugin(value: unknown, path: string, kind: Section): PluginConfig {
  const options = { ...record(value, path) };
  const name = nonempty(options.plugin_name, `${path}.plugin_name`);
  for (const [legacy, current] of [
    ['source_table_name', 'plugin_input'],
    ['result_table_name', 'plugin_output'],
  ] as const) {
    if (!Object.hasOwn(options, legacy)) continue;
    if (Object.hasOwn(options, current)) invalid(`${path} specifies both ${legacy} and ${current}`);
    options[current] = options[legacy];
    delete options[legacy];
  }
  if (Object.hasOwn(options, 'plugin_input')) {
    if (kind === 'source') invalid(`${path} is a source and cannot have plugin_input`);
    const input = options.plugin_input;
    const names = Array.isArray(input) ? Array.from(input) : [input];
    if (!names.length) invalid(`${path}.plugin_input requires at least one name`);
    for (const name of names) nonempty(name, `${path}.plugin_input`);
    if (Array.isArray(input)) options.plugin_input = names;
  }
  if (Object.hasOwn(options, 'plugin_output')) {
    if (kind === 'sink') invalid(`${path} is a sink and cannot have plugin_output`);
    nonempty(options.plugin_output, `${path}.plugin_output`);
  }
  return { ...options, plugin_name: name };
}

function plugins(value: unknown, kind: Section): PluginConfig[] {
  const entries = Array.isArray(value)
    ? value
    : Object.entries(record(value, kind)).map(([name, options]) =>
        namedPlugin(name, options, `${kind}.${name}`),
      );
  if (kind !== 'transform' && !entries.length) invalid(`${kind} requires at least one plugin`);
  return Array.from(entries, (value, index) => plugin(value, `${kind}[${index}]`, kind));
}

/** Convert named plugin maps and legacy wiring keys to SeaTunnel's ordered JSON form. */
export function normalizeConfig(value: unknown): JobConfig {
  const job = record(value, 'Job');
  for (const key of Object.keys(job)) {
    if (key !== 'env' && !section(key)) invalid(`Unknown job section ${JSON.stringify(key)}`);
  }
  const config: JobConfig = {
    source: plugins(job.source, 'source'),
    sink: plugins(job.sink, 'sink'),
  };
  if (job.env !== undefined) config.env = { ...record(job.env, 'env') };
  if (job.transform !== undefined) config.transform = plugins(job.transform, 'transform');
  return config;
}

/** Read a SeaTunnel job in memory. No file includes or environment access are performed. */
export function parseConfig(text: string, options: ParseOptions = {}): JobConfig {
  if (typeof text !== 'string') invalid('Configuration text must be a string');
  if (options.format !== undefined && options.format !== 'json' && options.format !== 'hocon') {
    invalid('Configuration format must be json or hocon');
  }
  return normalizeConfig(new Parser(text.replace(/^\uFEFF/u, ''), options).parse());
}

const numberLiteral = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;

// SeaTunnel treats the members of each plugin section as a sequence. Building an
// ordinary object first would silently overwrite repeated plugins such as Console.
class Parser {
  private pos = 0;
  private readonly json: boolean;

  constructor(
    private readonly text: string,
    private readonly options: ParseOptions,
  ) {
    this.json = options.format === 'json';
  }

  parse(): unknown {
    this.skip();
    const result = !this.json && this.peek() !== '{' ? this.object(0, undefined, false) : this.value(0);
    this.skip();
    if (this.pos !== this.text.length) this.fail('Unexpected text after configuration');
    return result;
  }

  private fail(message: string, at = this.pos): never {
    const lines = this.text.slice(0, at).split(/\r\n?|\n/u);
    invalid(`${message} at line ${lines.length}, column ${lines.at(-1)!.length + 1}`);
  }

  private peek(): string {
    return this.text.charAt(this.pos);
  }

  private take(token: string): boolean {
    if (!this.text.startsWith(token, this.pos)) return false;
    this.pos += token.length;
    return true;
  }

  private skip(): void {
    while (this.pos < this.text.length) {
      if (/[ \t\r\n]/u.test(this.peek())) {
        this.pos++;
      } else if (!this.json && (this.take('#') || this.take('//'))) {
        while (this.pos < this.text.length && !/[\r\n]/u.test(this.peek())) this.pos++;
      } else {
        break;
      }
    }
  }

  private value(depth: number, kind?: Section): unknown {
    if (depth > 128) this.fail('Configuration nesting exceeds 128 levels');
    if (this.take('{')) return this.object(depth, kind, true);
    if (this.take('[')) {
      const values: unknown[] = [];
      this.skip();
      while (!this.take(']')) {
        values.push(this.value(depth + 1));
        this.separator(']');
      }
      return values;
    }
    const start = this.pos;
    if (this.peek() === '"') {
      const text = this.string();
      return this.json ? text : this.interpolate(text, start);
    }
    let raw = this.word();
    if (!this.json && raw.includes('${')) {
      const result = this.interpolate(raw, start);
      if (!/^\$\{[^}]+\}$/u.test(raw)) return result;
      if (result.startsWith('[') || result.startsWith('{') || result.startsWith('"')) {
        try {
          return parseJson(result);
        } catch {
          this.fail('Expected a JSON value for the variable', start);
        }
      }
      raw = result;
    }
    if (raw === 'true') return true;
    if (raw === 'false') return false;
    if (raw === 'null') return null;
    if (numberLiteral.test(raw)) {
      const number = Number(raw);
      if (!Number.isSafeInteger(number) && /^-?\d+$/u.test(raw)) return BigInt(raw);
      if (!Number.isFinite(number)) this.fail('Number is out of range', start);
      return number;
    }
    if (this.json) this.fail('Expected a JSON value', start);
    return raw;
  }

  private object(depth: number, kind: Section | undefined, braced: boolean): Options | PluginConfig[] {
    const members: Options = {};
    const ordered: PluginConfig[] = [];
    this.skip();
    while (braced ? !this.take('}') : this.pos < this.text.length) {
      const start = this.pos;
      if (this.json && this.peek() !== '"') this.fail('Expected a quoted JSON key');
      const key = this.peek() === '"' ? this.string() : this.word();
      this.skip();
      if (!this.take(':') && (this.json || (!this.take('=') && this.peek() !== '{'))) {
        this.fail(this.json ? 'Expected :' : 'Expected =, : or a block');
      }
      this.skip();
      const value = this.value(depth + 1, !this.json && depth === 0 && section(key) ? key : undefined);
      if (kind) {
        ordered.push(namedPlugin(key, value, `${kind}.${key}`));
      } else {
        this.assign(members, key, value, start);
      }
      this.separator(braced ? '}' : '');
    }
    return kind ? ordered : members;
  }

  private assign(target: Options, key: string, value: unknown, start: number): void {
    // SeaTunnel uses arrows for nested paths and preserves dots in option names.
    const parts = key.split('->');
    if (parts.length > 128) this.fail('Configuration path exceeds 128 segments', start);
    for (const [index, part] of parts.entries()) {
      const last = index === parts.length - 1;
      if (!Object.hasOwn(target, part)) {
        Object.defineProperty(target, part, {
          value: last ? value : {},
          enumerable: true,
          configurable: true,
          writable: true,
        });
      } else if (last) {
        this.fail(`Duplicate key ${JSON.stringify(key)}`, start);
      }
      if (!last) target = record(target[part], key);
    }
  }

  private separator(close: string): void {
    const start = this.pos;
    this.skip();
    if (this.peek() === close) return;
    if (this.take(',')) {
      this.skip();
      if (this.json && this.peek() === close) this.fail('Trailing comma in JSON');
      return;
    }
    if (this.json || start === this.pos) this.fail(`Expected a comma or ${close || 'end of file'}`);
    if (close === ']' && !/[\r\n]/u.test(this.text.slice(start, this.pos))) {
      this.fail('Expected a comma or a newline in the array');
    }
  }

  private word(): string {
    const start = this.pos;
    while (this.pos < this.text.length) {
      if (!this.json && this.take('${')) {
        const end = this.text.indexOf('}', this.pos);
        if (end < 0) this.fail('Unterminated variable', start);
        this.pos = end + 1;
      } else if (/[\s{}[\],:=#"]/u.test(this.peek()) || this.text.startsWith('//', this.pos)) {
        break;
      } else {
        this.pos++;
      }
    }
    if (start === this.pos) this.fail('Expected a key or value');
    return this.text.slice(start, this.pos);
  }

  private string(): string {
    const start = this.pos;
    if (!this.json && this.take('"""')) {
      const end = this.text.indexOf('"""', this.pos);
      if (end < 0) this.fail('Unterminated multiline string', start);
      this.pos = end + 3;
      return this.text.slice(start + 3, end);
    }
    this.pos++;
    while (this.pos < this.text.length) {
      if (this.take('"')) {
        try {
          return JSON.parse(this.text.slice(start, this.pos)) as string;
        } catch {
          this.fail('Invalid quoted string', start);
        }
      }
      this.pos += this.peek() === '\\' ? 2 : 1;
    }
    this.fail('Unterminated quoted string', start);
  }

  private interpolate(text: string, start: number): string {
    return text.replace(
      /\$\{([^{}:]+)(?::([^}]*))?\}|\$\{/gu,
      (_, key: string | undefined, fallback: string | undefined) => {
        if (key === undefined || !key.trim()) this.fail('Malformed variable', start);
        const vars = this.options.variables;
        if (vars && Object.hasOwn(vars, key)) {
          const value = vars[key];
          if (typeof value !== 'string') this.fail(`Expected a string for variable ${key}`, start);
          return value;
        }
        if (fallback !== undefined) return fallback.trim();
        this.fail(`Missing variable ${key}`, start);
      },
    );
  }
}
