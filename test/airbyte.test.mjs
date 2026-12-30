import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { airbyteRows, parseSchema, pipeline } from '../dist/index.js';

const record = (data, namespace = 'shop') => ({
  stream: 'orders',
  namespace,
  emitted_at: 1700000000000,
  data,
});
const schema = parseSchema({
  fields: {
    id: 'bigint',
    amount: 'decimal(38,9)',
    receipt: 'bytes',
    ordered: 'timestamp_tz',
    source: 'string',
    tenant: 'string',
    seen: 'bigint',
  },
});
const metadata = { stream: 'source', namespace: 'tenant', emitted_at: 'seen' };
const data = {
  id: '9223372036854775807',
  amount: '12345678901234567890123456789.000000001',
  receipt: '/wAB',
  ordered: '2026-01-02T02:03:04.123456789+08:00',
};

test('typed Airbyte records preserve identifiers, decimal text, bytes and time through SQLite replay', async (t) => {
  const baseDir = await mkdtemp(join(tmpdir(), 'seatunnel-airbyte-'));
  t.after(() => rm(baseDir, { recursive: true, force: true }));
  const sink = {
    plugin_name: 'Jdbc',
    url: 'jdbc:sqlite:orders.db',
    table: 'orders',
    primary_keys: ['tenant', 'id'],
  };
  const write = (records) => pipeline(airbyteRows(records, { schema, metadata })).write(sink, { baseDir });
  const orders = [record(data), record(data, 'store')];
  await write(orders);
  await write(orders);
  await assert.rejects(
    write([record({ ...data, amount: '1' }), record({ ...data, id: '9223372036854775808' })]),
    /Airbyte record 2: Column id/u,
  );
  const db = new DatabaseSync(join(baseDir, 'orders.db'), { readOnly: true });
  try {
    const statement = db.prepare('SELECT * FROM orders ORDER BY tenant');
    statement.setReadBigInts(true);
    const rows = statement.all().map((row) => ({ ...row }));
    assert.deepEqual(
      rows,
      ['shop', 'store'].map((tenant) => ({
        ...data,
        id: 9223372036854775807n,
        receipt: new Uint8Array([255, 0, 1]),
        source: 'orders',
        tenant,
        seen: 1700000000000n,
      })),
    );
  } finally {
    db.close();
  }
});

test('metadata keeps null namespaces and user keys intact', async () => {
  const item = record({ stream: 'merchandise', tags: [null, false, ''] }, null);
  const result = await pipeline(
    airbyteRows([item], { metadata: { stream: '__proto__', namespace: 'origin' } }),
  ).collect();
  assert.deepEqual(result, [{ ...item.data, ['__proto__']: 'orders', origin: null }]);
  assert.deepEqual(await Array.fromAsync(airbyteRows([item])), [item.data]);
  assert.equal(Object.hasOwn(item.data, 'origin'), false);
});

test('a projection reads just its columns and preserves missing-field defaults', async () => {
  const input = record({
    id: '9007199254740993',
    get unused() {
      throw new Error('read an unselected field');
    },
  });
  const projection = parseSchema({
    columns: [
      { name: 'id', type: 'bigint' },
      { name: 'tenant', type: 'string' },
      { name: 'constructor', type: 'int', defaultValue: 42 },
    ],
  });
  const rows = airbyteRows([input], { schema: projection, metadata: { namespace: 'tenant' } });
  assert.deepEqual(await Array.fromAsync(rows), [
    { id: 9007199254740993n, tenant: 'shop', constructor: 42 },
  ]);
});

test('the pipeline closes an async record source before pulling past cancellation', async () => {
  const controller = new AbortController();
  let closed = false;
  let pulled = 0;
  async function* records() {
    try {
      for (;;) {
        yield record({ id: ++pulled });
      }
    } finally {
      closed = true;
    }
  }
  await assert.rejects(
    pipeline(airbyteRows(records())).write(() => controller.abort(), { signal: controller.signal }),
    { code: 'CANCELLED' },
  );
  assert.equal(closed, true);
  assert.equal(pulled, 1);
});

test('invalid metadata, file references and protocol envelopes fail before a writer can commit', async () => {
  for (const [options, error] of [
    [{ typo: true }, /Unknown option/u],
    [{ schema: {} }, /parseSchema/u],
    [{ metadata: null }, /metadata map/u],
    [{ metadata: { type: 'op' } }, /Unknown option/u],
    [{ metadata: { stream: 'x', namespace: 'x' } }, /Duplicate Airbyte/u],
    [{ schema, metadata: { stream: 'x' } }, /Missing Airbyte/u],
    [{ metadata: { stream: 'id' } }, /replace column id/u],
  ]) {
    await assert.rejects(Array.fromAsync(airbyteRows([record(data)], options)), error);
  }
  for (const invalid of [
    { type: 'STATE', state: {} },
    { type: 'RECORD', record: record(data) },
    record([]),
    record(data, 1),
    { ...record(data), emitted_at: 1.25 },
    { ...record(data), file_reference: { staging_file_url: '/tmp/photo' } },
  ]) {
    await assert.rejects(Array.fromAsync(airbyteRows([invalid])), { code: 'ROW' });
  }
});
