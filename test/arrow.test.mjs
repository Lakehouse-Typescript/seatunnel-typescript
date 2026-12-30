import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import * as arrow from 'arrow-typescript';
import { planJob, runJob } from 'seatunnel-typescript';

const id = 9007199254740993n;
const file = 'events.arrows';
const schema = {
  fields: {
    id: 'bigint',
    amount: 'decimal(20,4)',
    city: 'string',
    coordinates: 'array<float>',
    sent: 'timestamp_tz',
    bytes: 'bytes',
    flags: 'map<string,boolean>',
    details: { day: 'date', at: 'time', event: 'timestamp' },
  },
};
const event = {
  id,
  amount: '1234567890123456.7890',
  city: 'Zürich',
  coordinates: [1, 0, null],
  sent: '1970-01-01T00:59:59.999999+01:00',
  bytes: Uint8Array.of(0, 255, 254),
  flags: { a: true, b: null },
  details: { day: '1900-02-28', at: '23:59:59.000003', event: '1969-12-31T23:59:59.999999' },
};
const expected = { ...event, sent: '1969-12-31T23:59:59.999999Z' };

async function workspace(t) {
  const baseDir = await mkdtemp(join(tmpdir(), 'seatunnel-arrow-'));
  t.after(() => rm(baseDir, { recursive: true, force: true }));
  const run = (job, opts = {}) => runJob(job, { baseDir, ...opts });
  const write = (rows, options = {}) =>
    run({ source: { Memory: { rows } }, sink: { LocalFile: { path: file, schema, ...options } } });
  const read = async (options = {}, transform) =>
    (await run({ source: { LocalFile: { path: file, ...options } }, transform, sink: { Memory: {} } }))
      .outputs.result;
  return { baseDir, run, read, write, path: (name = file) => join(baseDir, name) };
}

for (const codec of ['none', 'lz4', 'zstd']) {
  test('Arrow IPC round trips nested values and exact decimals with compress_codec=' + codec, async (t) => {
    const { read, write, path } = await workspace(t);
    const other = { ...event, id: id + 1n, amount: '-0.0001', city: null };
    const result = await write([event, {}, other], { arrow_batch_rows: 2, compress_codec: codec });
    assert.equal(result.rowsWritten, 3);
    const bytes = await readFile(path());
    const table = arrow.tableFromIPC(bytes);
    assert.deepEqual(
      table.batches.map((batch) => batch.numRows),
      [2, 1],
    );
    assert.equal(table.get(0).id, id);
    assert.equal(table.get(0).sent, -1n);
    assert.equal(table.get(0).amount, 12345678901234567890n);
    assert.equal(table.get(2).amount, -1n);
    assert.deepEqual(table.schema.fields[4].type, arrow.timestamp('us', 'UTC'));
    const rows = [
      expected,
      Object.fromEntries(Object.keys(event).map((k) => [k, null])),
      { ...other, sent: expected.sent },
    ];
    assert.deepEqual(await read(), rows);
    assert.deepEqual(
      await read({ read_columns: ['amount', 'id'] }),
      rows.map(({ amount, id }) => ({ amount, id })),
    );
    assert.deepEqual(
      await read({ schema, read_columns: ['sent', 'id'] }),
      rows.map(({ sent, id }) => ({ sent, id })),
    );
    await assert.rejects(read({ read_columns: ['missing'] }), /missing/);
  });
}

test('CDC column restores all four change kinds after projection and source restart', async (t) => {
  const { read, run, path } = await workspace(t);
  const kinds = ['INSERT', 'UPDATE_BEFORE', 'UPDATE_AFTER', 'DELETE'];
  const schema = { fields: { id: 'bigint', amount: 'decimal(20,4)' } };
  const options = { path: file, row_kind_column: '_change' };
  await run({
    source: { FakeSource: { schema, rows: kinds.map((kind, i) => ({ kind, fields: [id, String(i)] })) } },
    sink: { LocalFile: { ...options, schema, arrow_batch_rows: 1 } },
  });
  const table = arrow.tableFromIPC(await readFile(path()));
  assert.equal(table.schema.fields.at(-1).nullable, false);
  assert.deepEqual(
    table.toArray().map((r) => r._change),
    kinds,
  );
  assert.deepEqual(
    await read({ ...options, read_columns: ['amount'] }, { RowKindExtractor: { transform_type: 'FULL' } }),
    kinds.map((row_kind, i) => ({ amount: i + '.0000', row_kind })),
  );
  assert.deepEqual(await read(options, { FilterRowKind: { include_kinds: ['DELETE'] } }), [
    { id, amount: '3.0000' },
  ]);
  await assert.rejects(read({ row_kind_column: 'city' }), /INSERT|city/);
});

test('external IPC honors signed scales and timestamp units, including negative instants', async (t) => {
  const { path, read } = await workspace(t);
  const { schema, field, decimal, timestamp, recordBatchFromArrays, tableToIPC } = arrow;
  const external = schema([
    field('amount', decimal(8, -2)),
    field('at', timestamp('ns', 'UTC')),
    field('local', timestamp('ms')),
    field('bad', 'utf8'),
  ]);
  const batch = recordBatchFromArrays({ amount: [-123n], at: [-1n], local: [-1n], bad: ['X'] }, external);
  await writeFile(path(), tableToIPC(batch, 'stream'));
  assert.deepEqual(await read(), [
    { amount: '-12300', at: '1969-12-31T23:59:59.999999999Z', local: '1969-12-31T23:59:59.999', bad: 'X' },
  ]);
  await assert.rejects(read({ row_kind_column: 'bad' }), /INSERT/);
});

test('Arrow nanoseconds preserve adjacent ticks and reject out-of-range time', async (t) => {
  const { read, write } = await workspace(t);
  const schema = { fields: { at: 'timestamp_tz', clock: 'time' } };
  const options = { schema, arrow_timestamp_unit: 'nanos' };
  const rows = [
    { at: '1969-12-31T23:59:59.999999999Z', clock: '00:00:00.000000001' },
    { at: '1970-01-01T00:00:00Z', clock: null },
  ];
  await assert.rejects(write(rows, { schema }), /microsecond/);
  await assert.rejects(write([{ at: '2500-01-01T00:00:00Z' }], options), /64-bit/);
  await write(rows, options);
  assert.deepEqual(await read(), rows);
});

test('directory appends publish independent streams and empty files carry the selected schema', async (t) => {
  const { read, write, path } = await workspace(t);
  const opts = { file_format_type: 'ArrowStream', path: 'events', sink_columns: ['city', 'id'] };
  await write([event], opts);
  await write([{ ...event, id: id + 1n }], opts);
  const parts = await readdir(path('events'));
  assert.equal(parts.length, 2);
  for (const name of parts) {
    assert.match(name, /\.arrows$/);
    const table = arrow.tableFromIPC(await readFile(path('events/' + name)));
    assert.equal(table.numRows, 1);
    assert.deepEqual(
      table.schema.fields.map((f) => f.name),
      ['city', 'id'],
    );
  }
  assert.deepEqual((await read({ path: 'events', file_format_type: 'arrow' })).map((r) => r.id).sort(), [
    id,
    id + 1n,
  ]);
  await write([], { sink_columns: ['id'], create_empty_file_when_no_data: true });
  const empty = arrow.tableFromIPC(await readFile(path()));
  assert.equal(empty.numRows, 0);
  assert.equal(empty.schema.fields[0].name, 'id');
  assert.deepEqual(await read(), []);
});

test('late failures roll back Arrow output and leave the previous stream intact', async (t) => {
  const { run, read, write, path, baseDir } = await workspace(t);
  const sink = { path: file, schema, arrow_batch_rows: 1, data_save_mode: 'DROP_DATA' };
  await write([event], sink);
  const before = await readFile(path());
  await assert.rejects(write([event, event, { ...event, amount: '0.00001' }], sink), /amount/);
  await assert.rejects(write([event]), /data exists/);
  await assert.rejects(
    write([{ ...event, _kind: 'DELETE' }], { ...sink, row_kind_column: '_kind' }),
    /conflicts/,
  );
  const oracle = {
    source: { Memory: { rows: [event, event] } },
    sink: [{ plugin_name: 'LocalFile', ...sink }, { plugin_name: 'Peer' }],
  };
  const plugins = {
    sinks: {
      Peer: () => () => ({
        write() {},
        commit() {
          throw new Error('peer failed');
        },
      }),
    },
  };
  await assert.rejects(run(oracle, { plugins }), /peer failed/);
  const controller = new AbortController();
  const sources = {
    Changes: () =>
      async function* () {
        yield event;
        yield event;
        controller.abort();
      },
  };
  await assert.rejects(
    run(
      { source: { Changes: {} }, sink: { LocalFile: sink } },
      { signal: controller.signal, plugins: { sources } },
    ),
    { code: 'CANCELLED' },
  );
  assert.deepEqual(await readFile(path()), before);
  assert.deepEqual(await readdir(baseDir), [file]);
  assert.deepEqual(await read(), [expected]);
});

for (const [fault, corrupt] of Object.entries({
  'truncated batch': (bytes) => bytes.subarray(0, -24),
  'missing end marker': (bytes) => bytes.subarray(0, -8),
  'one trailing byte': (bytes) => Buffer.concat([bytes, Buffer.of(0)]),
  'concatenated streams': (bytes) => Buffer.concat([bytes, bytes]),
})) {
  test('Arrow input with ' + fault + ' rolls back downstream files', async (t) => {
    const { run, write, path, baseDir } = await workspace(t);
    // The final int64 has the same bytes as an IPC end marker. Only the decoder knows the boundary.
    await write([{ id }, { id: 4294967295n }], {
      schema: { fields: { id: 'bigint' } },
      arrow_batch_rows: 1,
    });
    const bytes = await readFile(path());
    assert.deepEqual(bytes.subarray(-16, -8), bytes.subarray(-8));
    await writeFile(path(), corrupt(bytes));
    const target = path('saved.jsonl');
    await writeFile(target, '{"original":true}\n');
    await assert.rejects(
      run({
        source: { LocalFile: { path: file } },
        sink: { LocalFile: { path: target, data_save_mode: 'DROP_DATA' } },
      }),
      { code: 'FILE' },
    );
    assert.equal(await readFile(target, 'utf8'), '{"original":true}\n');
    assert.deepEqual(await readdir(baseDir), [file, 'saved.jsonl']);
  });
}

test('Arrow options and column conflicts are rejected when planning the job', () => {
  const source = { Memory: { rows: [] } };
  for (const patch of [
    { schema: undefined },
    { schema: { fields: { a: 'json' } } },
    { schema: { fields: { a: 'map<int,int>' } } },
    { row_kind_column: 'id' },
    { row_kind_column: ' ' },
    { arrow_batch_rows: 0 },
    { arrow_timestamp_unit: 'ms' },
    { parquet_batch_rows: 2 },
    { delimiter: ',' },
    { data_save_mode: 'APPEND_DATA' },
    { compress_codec: 'snappy' },
    { sink_columns: ['absent'] },
    { path: 'a.csv', row_kind_column: '_kind' },
  ])
    assert.throws(() => planJob({ source, sink: { LocalFile: { path: file, schema, ...patch } } }), {
      code: 'CONFIG',
    });
  for (const patch of [
    { row_kind_column: 'id' },
    { compress_codec: 'none' },
    { skip_header_row_number: 1 },
    { row_kind_column: 'extra', read_columns: ['extra'] },
  ]) {
    assert.throws(
      () => planJob({ source: { LocalFile: { path: file, schema, ...patch } }, sink: { Memory: {} } }),
      { code: 'CONFIG' },
    );
  }
});

test('a checkpointed Arrow replay compares the logical CDC prefix across batch sizes', async (t) => {
  const { run } = await workspace(t);
  const schema = { fields: { id: 'int', amount: 'decimal(20,4)' } };
  const options = { path: file, row_kind_column: '_kind' };
  const materialize = (kinds, arrow_batch_rows) =>
    run({
      source: { FakeSource: { schema, rows: kinds.map((kind, i) => ({ kind, fields: [i, String(i)] })) } },
      sink: { LocalFile: { ...options, schema, arrow_batch_rows, data_save_mode: 'DROP_DATA' } },
    });
  const url = 'jdbc:sqlite:log.sqlite';
  const job = {
    env: { 'job.name': 'changes', 'checkpoint.rows': 2 },
    source: { LocalFile: options },
    transform: { RowKindExtractor: { transform_type: 'FULL' } },
    sink: { Jdbc: { url, table: 'changes' } },
  };
  const kinds = ['INSERT', 'INSERT', 'INSERT'];
  await materialize(kinds, 1);
  assert.equal((await run(job)).rowsWritten, 3);
  await materialize([...kinds, 'INSERT'], 3);
  const next = await run(job);
  assert.equal(next.rowsReplayed, 3);
  assert.equal(next.rowsWritten, 1);
  await materialize(['INSERT', 'DELETE', 'INSERT', 'INSERT'], 2);
  await assert.rejects(run(job), { code: 'CHECKPOINT' });
  const saved = await run({
    source: { Jdbc: { url, query: 'SELECT id FROM changes ORDER BY id' } },
    sink: { Memory: {} },
  });
  assert.deepEqual(
    saved.outputs.result.map((row) => row.id),
    [0, 1, 2, 3],
  );
});

test('native scalar batches keep typed IDs, projected order, binary slices and own names', async (t) => {
  const { read, write, path } = await workspace(t);
  const schema = {
    fields: { ['__proto__']: 'bigint', id: 'bigint', city: 'string', active: 'boolean', bytes: 'bytes' },
  };
  const ids = [-(1n << 63n), 9007199254740992n, 9007199254740993n, (1n << 63n) - 1n];
  const rows = ids.map((id, i) => ({
    ['__proto__']: id,
    id,
    city: ['東京', 'A\nB', 'a,b', null][i],
    active: !!(i % 2),
    bytes: Uint8Array.of(5, i, 0, 255, 33).subarray(1, 4),
  }));
  await write(
    rows.map((row) => ({ ...row, extra: 1 })),
    { schema, compress_codec: 'lz4', arrow_batch_rows: 2 },
  );
  assert.deepEqual(await read(), rows);
  assert.deepEqual(
    await read({ read_columns: ['city', 'id'] }),
    rows.map(({ city, id }) => ({ city, id })),
  );
  const table = arrow.tableFromIPC(await readFile(path()));
  assert.deepEqual(
    table.schema.fields.map((f) => f.name),
    Object.keys(schema.fields),
  );
  assert.deepEqual(table.toArray(), rows);
  await write(rows, { schema, sink_columns: ['city', 'id'], data_save_mode: 'DROP_DATA' });
  assert.deepEqual(
    await read(),
    rows.map(({ city, id }) => ({ city, id })),
  );
});
