import { failure, invalid, SeaTunnelError } from './errors.js';
import type { Schema } from './schema.js';
import { Change, type Row, type RowKind } from './types.js';
import { isRow, nonempty, only, parseJson } from './values.js';

export type DebeziumField =
  'topic' | 'op' | 'ts_ms' | 'ts_us' | 'ts_ns' | `source.${string}` | `transaction.${string}`;

export type DebeziumOptions = {
  /** Map envelope fields to additional output columns. */
  readonly metadata?: Readonly<Partial<Record<DebeziumField, string>>>;
  /** Convert the image and selected metadata together. */
  readonly schema?: Schema;
};

function bad(message: string): never {
  throw new SeaTunnelError('ROW', message);
}

// Read Connect Struct through its public methods so the connector remains optional.
interface ConnectStruct {
  readonly schema: { type: string; field(name: string): unknown };
  entries(): readonly (readonly [string, unknown])[];
  has(name: string): boolean;
  get(name: string): unknown;
}

function struct(value: unknown): value is ConnectStruct {
  const v = value as ConnectStruct | null;
  return (
    v?.schema?.type === 'struct' &&
    typeof v.entries === 'function' &&
    typeof v.schema.field === 'function' &&
    typeof v.get === 'function' &&
    typeof v.has === 'function'
  );
}

function fields(value: unknown, label: string): Row {
  if (isRow(value)) {
    return value;
  }
  if (struct(value)) {
    return Object.fromEntries(value.entries());
  }
  return bad('Expected a Debezium ' + label + ' object');
}

type Reader = (name: string) => unknown;
function reader(value: unknown, label: string): Reader {
  if (struct(value)) {
    return (name) => (value.schema.field(name) && value.has(name) ? value.get(name) : undefined);
  }
  const row = fields(value, label);
  return (name) => (Object.hasOwn(row, name) ? row[name] : undefined);
}

const utf8 = new TextDecoder('utf-8', { fatal: true });

function json(value: unknown): unknown {
  if (value instanceof Uint8Array) {
    value = utf8.decode(value);
  }
  return typeof value === 'string' ? parseJson(value) : value;
}

function payload(parsed: unknown): unknown {
  // Composite keys can themselves contain columns named schema and payload.
  return isRow(parsed) &&
    Object.hasOwn(parsed, 'payload') &&
    Object.hasOwn(parsed, 'schema') &&
    (parsed.schema === null || isRow(parsed.schema)) &&
    Object.keys(parsed).length === 2
    ? parsed.payload
    : parsed;
}

function mapping({ metadata = {}, schema }: DebeziumOptions) {
  if (
    schema !== undefined &&
    (!schema ||
      !Array.isArray(schema.names) ||
      !Array.isArray(schema.primaryKey) ||
      typeof schema.convert !== 'function')
  ) {
    invalid('Expected a schema produced by parseSchema');
  }
  if (!isRow(metadata)) {
    invalid('Expected a Debezium metadata map');
  }
  const outputs = new Set<string>();
  return Object.entries(metadata).map(([path, name]) => {
    if (!/^(?:op|topic|ts_ms|ts_us|ts_ns|(?:source|transaction)\.[^.]+)$/.test(path)) {
      invalid('Unknown Debezium metadata field ' + path);
    }
    const alias = nonempty(name, 'Debezium metadata column');
    if (outputs.has(alias)) {
      invalid('Duplicate Debezium metadata column ' + alias);
    }
    if (schema && !schema.names.includes(alias)) {
      invalid('Missing Debezium metadata column in schema: ' + alias);
    }
    outputs.add(alias);
    const [root, field] = path.split('.');
    return { root: root!, field, alias };
  });
}

// A Connect JSON batch often repeats a large schema before each payload.
// Keep one exact, validated prefix for this iterable. Every payload still goes
// through the lossless parser, including its duplicate-name checks.
function payloadReader() {
  const start = '{"schema":';
  const separator = ',"payload":';
  let prefix: string | undefined;
  return (value: unknown): unknown => {
    if (value instanceof Uint8Array) value = utf8.decode(value);
    if (typeof value !== 'string') return payload(value);
    if (prefix && value.startsWith(prefix) && value.endsWith('}')) {
      try {
        return parseJson(value.slice(prefix.length, -1));
      } catch {
        // Additional fields belong to the outer record. Validate it in full.
      }
    }
    const parsed = parseJson(value);
    if (
      value.length <= 1_048_576 &&
      value.startsWith(start) &&
      isRow(parsed) &&
      isRow(parsed.schema) &&
      Object.hasOwn(parsed, 'payload') &&
      Object.keys(parsed).length === 2
    ) {
      const end = value.indexOf(separator, start.length);
      if (end >= 0) {
        try {
          // A nested field can also be named payload. Cache only a whole schema.
          JSON.parse(value.slice(start.length, end));
          prefix = value.slice(0, end + separator.length);
        } catch {
          prefix = undefined;
        }
      }
    }
    return payload(parsed);
  };
}

function decode(
  input: unknown,
  columns: ReturnType<typeof mapping>,
  readValue: ReturnType<typeof payloadReader>,
  schema?: Schema,
): Change[] {
  let event = json(input);
  if (event === null) {
    return [];
  }
  if (!event || typeof event !== 'object') {
    return bad('Expected a Debezium record or envelope');
  }
  // Engine events retain the native record even when their wire format is JSON.
  if ('sourceRecord' in event && event.sourceRecord && typeof event.sourceRecord === 'object') {
    event = event.sourceRecord;
  }
  const record = event as { value?: unknown; topic?: unknown; key?: unknown };
  const value = Object.hasOwn(record, 'value') ? readValue(record.value) : payload(record);
  if (value === null) {
    return [];
  }
  const envelope = reader(value, 'envelope');
  const op = envelope('op');
  if (op !== 'c' && op !== 'r' && op !== 'u' && op !== 'd') {
    return bad('Expected a Debezium row operation (c, r, u or d)');
  }

  const extra: Row = Object.create(null);
  let source: Reader | undefined, transaction: Reader | undefined;
  for (const { root, field, alias } of columns) {
    if (field === undefined) {
      extra[alias] = (root === 'topic' ? record.topic : envelope(root)) ?? null;
    } else {
      const nested =
        root === 'source'
          ? (source ??= reader(envelope(root) ?? {}, root))
          : (transaction ??= reader(envelope(root) ?? {}, root));
      extra[alias] = nested(field) ?? null;
    }
  }

  function change(image: unknown, kind: RowKind): Change {
    const native = struct(image);
    for (const { alias } of columns) {
      const present = native ? image.schema.field(alias) : image != null && Object.hasOwn(image, alias);
      if (present) {
        bad('Debezium metadata would replace column ' + alias);
      }
    }
    if (!schema) {
      return new Change({ ...fields(image, kind), ...extra }, kind);
    }
    // Read only projected fields from wide Connect records.
    const get = reader(image, kind);
    const values = schema.names.map((name) => (Object.hasOwn(extra, name) ? extra[name] : get(name)));
    const row = schema.convert(values);
    if (kind === 'DELETE') {
      for (const key of schema.primaryKey) {
        if (row[key] == null) {
          bad('Missing Debezium delete key ' + key);
        }
      }
    }
    return new Change(row, kind);
  }

  if (op === 'd') {
    const image = envelope('before') ?? payload(json(record.key));
    if (image == null) {
      return bad('Debezium delete requires a before image or a key');
    }
    return [change(image, 'DELETE')];
  }
  if (op === 'u') {
    const before = envelope('before'),
      current = change(envelope('after'), 'UPDATE_AFTER');
    return before == null ? [current] : [change(before, 'UPDATE_BEFORE'), current];
  }
  return [change(envelope('after'), 'INSERT')];
}

/** Stream Debezium row records into a SeaTunnel pipeline, preserving order and change kinds. */
export function debeziumChanges(
  records: AsyncIterable<unknown>,
  options?: DebeziumOptions,
): AsyncIterable<Change>;
export function debeziumChanges(records: Iterable<unknown>, options?: DebeziumOptions): Iterable<Change>;
export function debeziumChanges(
  records: Iterable<unknown> | AsyncIterable<unknown>,
  options?: DebeziumOptions,
): Iterable<Change> | AsyncIterable<Change>;
export function debeziumChanges(
  records: Iterable<unknown> | AsyncIterable<unknown>,
  options: DebeziumOptions = {},
): Iterable<Change> | AsyncIterable<Change> {
  if (
    !records ||
    typeof records !== 'object' ||
    records instanceof Uint8Array ||
    (!(Symbol.iterator in records) && !(Symbol.asyncIterator in records))
  ) {
    invalid('Expected an iterable of Debezium records');
  }
  only(options, ['schema', 'metadata']);
  const columns = mapping(options);
  const readValue = payloadReader();
  const { schema } = options;
  function changes(input: unknown, index: number) {
    try {
      return decode(input, columns, readValue, schema);
    } catch (cause) {
      throw failure('ROW', 'Debezium record ' + index, cause);
    }
  }
  if (Symbol.asyncIterator in records) {
    const input = records;
    return {
      async *[Symbol.asyncIterator]() {
        let index = 0;
        for await (const event of input) {
          yield* changes(event, ++index);
        }
      },
    };
  }
  return {
    *[Symbol.iterator]() {
      let index = 0;
      for (const event of records) {
        yield* changes(event, ++index);
      }
    },
  };
}
