import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { planJob, runJob } from '../dist/index.js';

function job(rows) {
  return {
    env: { 'job.name': 'orders', 'job.mode': 'STREAMING', 'checkpoint.rows': 2 },
    source: { Memory: { rows } },
    transform: {
      DataValidator: { field_rules: [{ field_name: 'qty', rule_type: 'RANGE', min_value: 0 }] },
    },
    sink: { Jdbc: { url: 'jdbc:sqlite:db.sqlite', table: 'orders' } },
  };
}
async function workspace(t) {
  const baseDir = await mkdtemp(join(tmpdir(), 'seatunnel-state-'));
  t.after(() => rm(baseDir, { recursive: true, force: true }));
  return { baseDir };
}
async function table(options, query = 'SELECT * FROM orders ORDER BY id') {
  return (
    await runJob(
      { source: { Jdbc: { url: 'jdbc:sqlite:db.sqlite', query } }, sink: { Memory: {} } },
      options,
    )
  ).outputs.result;
}
const rows = Array.from({ length: 5 }, (_, i) => ({ id: i + 1, qty: i * 2 }));

test('SQLite checkpoints commit rows and position together, then replay without duplicates', async (t) => {
  const options = await workspace(t);
  await assert.rejects(runJob(job([...rows.slice(0, 3), { id: 4, qty: -1 }]), options), /qty/);
  assert.deepEqual(await table(options), rows.slice(0, 2));
  assert.deepEqual(await table(options, 'SELECT offset FROM __seatunnel_checkpoints'), [{ offset: 2 }]);
  const result = await runJob(job(rows), options);
  assert.equal(result.rowsReplayed, 2);
  assert.equal(result.rowsWritten, 3);
  assert.equal(result.checkpoints, 2);
  assert.deepEqual(await table(options), rows);
  const rerun = await runJob(job(rows), options);
  assert.equal(rerun.rowsReplayed, 5);
  assert.equal(rerun.rowsWritten, 0);
  assert.equal(rerun.checkpoints, 0);
  assert.deepEqual(await table(options), rows);
});

test('changed or truncated prefixes and changed jobs fail before publishing new rows', async (t) => {
  const options = await workspace(t);
  await runJob(job(rows), options);
  for (const input of [[], rows.slice(0, 4), [...rows.slice(0, 4), { id: 5, qty: 999 }, { id: 6, qty: 1 }]])
    await assert.rejects(runJob(job(input), options), { code: 'CHECKPOINT' });
  await assert.rejects(runJob({ ...job(rows), transform: {} }, options), /signature/);
  assert.deepEqual(await table(options), rows);
});

test('checkpoint offsets advance over dropped rows and support a changed interval', async (t) => {
  const options = await workspace(t);
  const spec = { ...job(rows), transform: { Sql: { query: 'SELECT * FROM orders WHERE id > 2' } } };
  await runJob(spec, options);
  assert.deepEqual(await table(options), rows.slice(2));
  spec.env['checkpoint.rows'] = 5;
  spec.source.Memory.rows = [...rows, { id: 6, qty: 8 }];
  const result = await runJob(spec, options);
  assert.equal(result.rowsReplayed, 5);
  assert.equal(result.rowsWritten, 1);
});

test('custom transactional writers can publish at a time interval', async () => {
  const seen = [];
  const spec = {
    env: { 'job.name': 'feed', 'checkpoint.interval': 1 },
    source: { Events: {} },
    sink: { Out: {} },
  };
  const plugins = {
    sources: {
      Events: () =>
        async function* () {
          for (const row of rows) {
            await delay(5);
            yield row;
          }
        },
    },
    sinks: {
      Out: () => () => ({
        write() {},
        restore() {
          return null;
        },
        checkpoint(name, signature, position, digest) {
          assert.equal(name, 'feed');
          assert.equal(signature.length, 64);
          assert.equal(digest.length, 64);
          seen.push(position);
        },
      }),
    },
  };
  const result = await runJob(spec, { plugins });
  assert.equal(result.checkpoints, 5);
  assert.deepEqual(seen, [1, 2, 3, 4, 5]);
  plugins.sinks.Out = () => () => ({ write() {} });
  await assert.rejects(runJob(spec, { plugins }), { code: 'CHECKPOINT' });
  plugins.sinks.Out = () => () => ({
    write() {},
    checkpoint() {},
    restore() {
      return { offset: -1, digest: '' };
    },
  });
  await assert.rejects(runJob(spec, { plugins }), { code: 'CHECKPOINT' });
});

test('planning accepts checkpoints only with a job name and compatible sink', () => {
  const spec = job(rows);
  for (const change of [
    { env: { 'checkpoint.rows': 2 } },
    { env: { ...spec.env, 'checkpoint.interval': 0 } },
    { sink: { Console: {} } },
    { sink: { Memory: {} } },
    { sink: { LocalFile: { path: 'a.jsonl' } } },
    { sink: { Jdbc: { ...spec.sink.Jdbc, data_save_mode: 'DROP_DATA' } } },
    { source: { Jdbc: { url: spec.sink.Jdbc.url, table_path: 'other' } } },
    { sink: { ...spec.sink, Console: {} } },
  ])
    assert.throws(() => planJob({ ...spec, ...change }), { code: 'CONFIG' });
});

test('checkpoint replay distinguishes values that have the same JSON representation', async (t) => {
  const options = await workspace(t);
  const payload = {
    bytes: Uint8Array.of(0, 1),
    id: 42n,
    items: [undefined, , -0],
    when: new Date(1234),
    nested: { field: undefined },
  };
  const first = { id: 1, qty: 1, payload };
  const next = { ...first, id: 2 };
  await runJob(job([first]), options);
  for (const changes of [
    { bytes: 'AAE=' },
    { bytes: ['bytes', 'AAE='] },
    { id: 42 },
    { items: [null, , -0] },
    { items: [undefined, undefined, -0] },
    { items: [undefined, , 0] },
    { when: payload.when.toISOString() },
    { nested: {} },
  ]) {
    const changed = { ...first, payload: { ...payload, ...changes } };
    await assert.rejects(runJob(job([changed, next]), options), { code: 'CHECKPOINT' });
  }
  assert.deepEqual(await table(options, 'SELECT offset FROM __seatunnel_checkpoints'), [{ offset: 1 }]);
  assert.equal((await table(options)).length, 1);
  const same = { ...first, payload: { ...payload, bytes: Buffer.from([9, 0, 1]).subarray(1) } };
  const result = await runJob(job([same, next]), options);
  assert.equal(result.rowsReplayed, 1);
  assert.equal(result.rowsWritten, 1);
});

test('checkpoint signatures include typed plugin settings and reject ambiguous inputs', async (t) => {
  const options = await workspace(t);
  const spec = job(rows);
  options.plugins = { transforms: { Identity: () => (row) => row } };
  spec.transform = { Identity: { partition: Uint8Array.of(0, 1) } };
  await runJob(spec, options);
  spec.transform.Identity.partition = 'AAE=';
  await assert.rejects(runJob(spec, options), /signature/);
  const cycle = {};
  cycle.self = cycle;
  for (const payload of [new Map(), new Date(NaN), NaN, cycle]) {
    const invalid = job([{ id: 1, qty: 1, payload }]);
    invalid.env['job.name'] = 'other';
    await assert.rejects(runJob(invalid, options), { code: 'CHECKPOINT' });
  }
  assert.deepEqual(await table(options), rows);
});

test('an entirely filtered prefix can resume and create its first SQLite output', async (t) => {
  const options = await workspace(t);
  const spec = job(rows.slice(0, 2));
  spec.transform = { Sql: { query: 'SELECT * FROM orders WHERE id > 2' } };
  assert.equal((await runJob(spec, options)).rowsWritten, 0);
  assert.equal((await runJob(spec, options)).rowsReplayed, 2);
  spec.source.Memory.rows = rows;
  assert.equal((await runJob(spec, options)).rowsWritten, 3);
  assert.equal((await runJob(spec, options)).rowsReplayed, 5);
  assert.deepEqual(await table(options), rows.slice(2));
});
