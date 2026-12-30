import assert from 'node:assert/strict';
import test from 'node:test';
import { Change, debeziumChanges, parseSchema, pipeline, SeaTunnelError } from '../dist/index.js';

const low = -(1n << 63n),
  high = (1n << 63n) - 1n;
const metadata = {
  topic: 'topic',
  op: 'op',
  'source.change_id': 'position',
  'source.snapshot': 'snapshot',
};
const schema = parseSchema({
  fields: {
    id: 'bigint',
    qty: 'int',
    note: 'string',
    topic: 'string',
    op: 'string',
    position: 'bigint',
    snapshot: 'string',
  },
});
const old = { id: high, qty: 4n, note: null };
const edited = { id: high, qty: 3n, note: '' };
const topic = 'stock.inventory';
const record = (op, before, after, position) => ({
  topic,
  key: { id: high },
  value: { op, before, after, source: { change_id: position, snapshot: op === 'r' ? 'last' : 'false' } },
});

test('CDC preserves order and repeated deliveries across creates, edits, deletes and snapshots', async () => {
  const read = record('r', null, old, 0n);
  const events = [
    read,
    read,
    record('u', old, edited, 1n),
    record('d', edited, null, 2n),
    { topic, key: { id: high }, value: null },
    record('c', null, old, 3n),
    record('u', null, edited, 4n),
  ];
  const result = [];
  await pipeline(debeziumChanges(events, { metadata, schema })).write((row, context) => {
    result.push([context.kind, row.op, row.position, row.qty, row.note, row.snapshot]);
    assert.equal(row.topic, topic);
    assert.equal(row.id, high);
    row.qty = 100;
  });
  assert.equal(old.qty, 4n);
  assert.deepEqual(result, [
    ['INSERT', 'r', 0n, 4, null, 'last'],
    ['INSERT', 'r', 0n, 4, null, 'last'],
    ['UPDATE_BEFORE', 'u', 1n, 4, null, 'false'],
    ['UPDATE_AFTER', 'u', 1n, 3, '', 'false'],
    ['DELETE', 'd', 2n, 3, '', 'false'],
    ['INSERT', 'c', 3n, 4, null, 'false'],
    ['UPDATE_AFTER', 'u', 4n, 3, '', 'false'],
  ]);
});

test('Kafka bytes and Connect JSON keep signed 64-bit keys, source offsets and transaction order', () => {
  const envelope =
    '{"op":"c","after":{"id":-9223372036854775808,"note":"東京"},"source":{"lsn":9223372036854775807},"transaction":{"total_order":2},"ts_ns":9007199254740993}';
  const options = {
    metadata: {
      'source.lsn': 'lsn',
      'transaction.total_order': 'n',
      ts_ns: 'created',
      'source.unknown': 'absent',
    },
  };
  const bytes = Buffer.from('x{"schema":{},"payload":' + envelope + '}').subarray(1);
  const expected = new Change({
    id: low,
    note: '東京',
    lsn: high,
    n: 2,
    created: 9007199254740993n,
    absent: null,
  });
  for (const event of [envelope, bytes, { topic, value: bytes }, { topic, value: envelope }]) {
    assert.deepEqual([...debeziumChanges([event], options)], [expected]);
  }
  const key = Buffer.from('{"schema":{},"payload":{"id":-9223372036854775808}}');
  const remove = { topic, key, value: '{"op":"d","before":null,"after":null}' };
  const tombstones = [
    { topic, key, value: null },
    { topic, key, value: 'null' },
    { topic, key, value: { schema: null, payload: null } },
  ];
  assert.deepEqual([...debeziumChanges([remove, ...tombstones])], [new Change({ id: low }, 'DELETE')]);
});

test('native Connect records and engine events use the structural Struct API', () => {
  class Struct {
    schema = { type: 'struct', field: (name) => Object.hasOwn(this.fields, name) };
    has(name) {
      return Object.hasOwn(this.fields, name);
    }
    get(name) {
      return this.fields[name];
    }
    constructor(values) {
      this.fields = values;
    }
    entries() {
      return Object.entries(this.fields);
    }
  }
  class SourceRecord {
    topic = 'stock.inventory';
    key = new Struct({ id: high });
    value = new Struct({
      op: 'u',
      before: new Struct(old),
      after: new Struct(edited),
      source: new Struct({ change_id: 10n, snapshot: 'false' }),
    });
  }
  const sourceRecord = new SourceRecord();
  const expected = [...debeziumChanges([record('u', old, edited, 10n)], { metadata, schema })];
  for (const input of [sourceRecord, sourceRecord.value, { value: sourceRecord, sourceRecord }]) {
    const changes = [...debeziumChanges([input], { metadata, schema })];
    if (input === sourceRecord.value) {
      for (const c of changes) {
        assert.equal(c.row.topic, null);
      }
    } else {
      assert.deepEqual(changes, expected);
    }
  }
});

test('async input closes on early exit and a full pair validates before its first image is yielded', async () => {
  let pulls = 0,
    closes = 0;
  async function* input() {
    try {
      pulls++;
      yield record('u', old, edited, 10n);
      pulls++;
      yield record('d', edited, null, 11n);
    } finally {
      closes++;
    }
  }
  for await (const value of debeziumChanges(input())) {
    assert.deepEqual(value, new Change(old, 'UPDATE_BEFORE'));
    break;
  }
  assert.deepEqual({ pulls, closes }, { pulls: 1, closes: 1 });
  const bad = record('u', old, { ...edited, id: Number(high) }, 1n);
  const it = debeziumChanges([bad], { schema })[Symbol.iterator]();
  assert.throws(() => it.next(), /Debezium record 1: Column id/);
});

test('metadata names keep literal data keys and reject ambiguous output', () => {
  const after = { ['__proto__']: high, constructor: 3, payload: 4, schema: 5 };
  const records = [{ op: 'r', after, source: { ['__proto__']: 9 } }];
  const options = { metadata: { 'source.__proto__': 'x', 'source.constructor': 'y' } };
  assert.deepEqual([...debeziumChanges(records, options)], [new Change({ ...after, x: 9, y: null })]);
  const [c] = debeziumChanges([{ op: 'c', after: { a: 1 } }], { metadata: { op: '__proto__' } });
  assert.deepEqual(c.row, { a: 1, ['__proto__']: 'c' });
  assert.throws(
    () => [...debeziumChanges(records, { metadata: { op: 'constructor' } })],
    /would replace column/,
  );
  for (const invalid of [
    { metadata: { op: 'same', topic: 'same' } },
    { metadata: { 'unknown.path': 'x' } },
    { metadata: { 'transaction.': '' } },
    { metadata: { op: 'missing' }, schema },
    { metadata: { op: null } },
    { metadta: {} },
  ]) {
    assert.throws(
      () => debeziumChanges([], invalid),
      (e) => e instanceof SeaTunnelError && e.code === 'CONFIG',
    );
  }
});

test('malformed rows and unsupported operations identify the input index', () => {
  for (const invalid of [
    { topic, value: {} },
    { op: 'd', before: null },
    { op: 'u', before: old, after: null },
    { op: 't' },
    { op: 'm' },
    { op: 'c', after: [] },
    { op: 'r' },
    { topic, value: Buffer.of(255) },
    { topic, value: '{"op":"r","op":"c","after":{}}' },
  ]) {
    assert.throws(
      () => [...debeziumChanges([{ value: null }, invalid])],
      (e) => e instanceof SeaTunnelError && e.code === 'ROW' && /Debezium record 2/.test(e.message),
    );
  }
});

test('a replayable record list can feed multiple pipeline writes', async () => {
  const input = [record('r', null, old, 1n), record('u', old, edited, 2n)];
  const job = pipeline(debeziumChanges(input));
  assert.deepEqual(await job.collect(), [old, old, edited]);
  assert.deepEqual(await job.collect(), [old, old, edited]);
});

test('projected inputs read the selected fields and distinguish absent defaults from explicit nulls', () => {
  let reads = 0;
  class WideRow {
    schema = { type: 'struct', field: (name) => ['a', 'b', 'other'].includes(name) };
    get(name) {
      reads++;
      assert.equal(name, 'a');
      return null;
    }
    has(name) {
      return name !== 'b';
    }
    entries() {
      assert.fail('read the whole image');
    }
  }
  const schema = parseSchema({
    columns: [
      { name: 'a', type: 'string', defaultValue: 'default' },
      { name: 'b', type: 'string', defaultValue: 'missing' },
    ],
  });
  assert.deepEqual(
    [...debeziumChanges([{ op: 'r', after: new WideRow() }], { schema })],
    [new Change({ a: null, b: 'missing' })],
  );
  assert.equal(reads, 1);
});

test('a composite delete key must supply each projected identifier', () => {
  const schema = parseSchema({
    fields: { tenant: 'string', id: 'bigint', note: 'string' },
    primaryKey: { columnNames: ['tenant', 'id'] },
  });
  const remove = (key) => ({ key, value: { op: 'd', before: null, after: null } });
  assert.deepEqual(
    [...debeziumChanges([remove({ tenant: 'north', id: low })], { schema })],
    [new Change({ tenant: 'north', id: low, note: null }, 'DELETE')],
  );
  for (const key of [{ tenant: 'north' }, { tenant: 'north', id: null }]) {
    assert.throws(() => [...debeziumChanges([remove(key)], { schema })], /Missing Debezium delete key id/);
  }
  assert.throws(() => debeziumChanges([], { schema: { fields: { id: 'bigint' } } }), /parseSchema/);
  for (const invalid of [null, '[]', Buffer.of(1), {}]) {
    assert.throws(() => debeziumChanges(invalid), /iterable of Debezium records/);
  }
});

test('composite key names also used by Connect JSON stay literal', () => {
  const key = { schema: 'catalog', payload: high };
  const record = { key, value: { op: 'd', before: null } };
  assert.deepEqual([...debeziumChanges([record])], [new Change(key, 'DELETE')]);
});

test('repeated Connect schemas preserve exact payloads, escaped fields and schema changes', () => {
  const prefix = '{"schema":{"name":"x","fields":[{"name":"nested"}]},"payload":';
  const other = '{"schema":{"name":"x","payload":{"op":"d"}},"payload":';
  const event = (p, id) => ({
    value: Buffer.from(p + '{"op":"c","after":{"id":' + id + ',"n":"p,}\\""}}}'),
  });
  const rows = Array.from(
    debeziumChanges([
      event(prefix, low),
      event(prefix, high),
      { value: prefix + 'null}' },
      event(other, high),
      event(other, low),
      { value: '{"payload":{"op":"r","after":{"id":0}},"schema":null}' },
      { value: prefix + '{"op":"c","after":{"id":1}},"op":"c","after":{"id":2}}' },
    ]),
  );
  assert.deepEqual(
    rows.map((r) => r.row.id),
    [low, high, high, low, 0, 2],
  );
  assert.equal(rows[1].row.n, 'p,}"');
});

test('repeat decoding validates duplicate fields inside and outside the payload', () => {
  const p = '{"schema":{"name":"id"},"payload":';
  const valid = { value: p + '{"op":"c","after":{"id":1}}}' };
  for (const text of [
    p + '{"op":"c","after":{"id":1,"\\u0069d":2}}}',
    p + '{"op":"c","after":{"id":1}},"payload":null}',
    p + '{"op":"c","after":{"id":1e400}}}',
    '{"schema":{"a":1,"a":2},"payload":null}',
    p + '{"op":"c","after":{"id":1}}',
    p + '{"op":"c","after":{"id":1}}} trailing',
  ])
    assert.throws(() => Array.from(debeziumChanges([valid, { value: text }])), /Debezium record 2/);
});

test('an encoded string is not interpreted as a second envelope', () => {
  const encoded = JSON.stringify(JSON.stringify({ op: 'c', after: { id: 1 } }));
  assert.throws(() => Array.from(debeziumChanges([{ value: encoded }])), /Debezium record 1/);
});
