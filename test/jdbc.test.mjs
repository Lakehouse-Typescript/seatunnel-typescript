import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { planJob, runJob } from '../dist/index.js';

const url = 'jdbc:sqlite:sample.db';
const target = { url, table: 'contacts' };
const keyed = { ...target, primary_keys: ['id'] };

async function fixture(t) {
  const baseDir = await mkdtemp(join(tmpdir(), 'seatunnel-sqlite-'));
  t.after(() => rm(baseDir, { recursive: true, force: true }));
  const file = join(baseDir, 'sample.db');
  const run = (job, opts) => runJob(job, { baseDir, ...opts });
  const write = (rows, options = target) => run({ source: { Memory: { rows } }, sink: { Jdbc: options } });
  const read = async (options = { table_path: 'contacts' }) => {
    const result = await run({ source: { Jdbc: { url, ...options } }, sink: { Memory: {} } });
    return result.outputs.result;
  };
  function sql(statement) {
    const db = new DatabaseSync(file);
    try {
      db.exec(statement);
    } finally {
      db.close();
    }
  }
  return { file, run, write, read, sql };
}

test('Jdbc resolves relative paths and round trips SQLite storage classes, JSON and 64-bit integers', async (t) => {
  const { write, read, file } = await fixture(t);
  const blob = new Uint8Array([0, 128, 255]);
  const rows = [
    {
      id: 9223372036854775807n,
      code: '001',
      value: 1.25,
      flag: true,
      other: null,
      blob,
      info: { key: 9223372036854775807n },
    },
    { id: -9223372036854775808n, code: '002', value: 2, flag: false, other: '', blob, info: [1, 'a'] },
  ];
  const result = await write(rows, {
    ...keyed,
    driver: 'org.sqlite.JDBC',
    database: 'main',
    dialect: 'sqlite',
    generate_sink_sql: true,
  });
  assert.equal(result.rowsWritten, 2);
  assert.equal(existsSync(file), true);
  assert.deepEqual(await read({ query: 'SELECT * FROM contacts ORDER BY id DESC;' }), [
    { ...rows[0], flag: 1, info: '{"key":9223372036854775807}' },
    { ...rows[1], flag: 0, info: '[1,"a"]' },
  ]);
  assert.deepEqual(
    await read({
      url: 'jdbc:sqlite:' + file,
      table_path: 'main.contacts',
      where_condition: "WHERE code = '002'",
    }),
    [{ ...rows[1], flag: 0, info: '[1,"a"]' }],
  );
});

test('Jdbc reads expressions and CTEs with aliases and filters while keeping the database read-only', async (t) => {
  const { read, sql, file } = await fixture(t);
  await assert.rejects(read());
  assert.equal(existsSync(file), false);
  sql("CREATE TABLE contacts(id INTEGER, label TEXT); INSERT INTO contacts VALUES(3,'A'), (4,'B')");
  const query = "WITH x AS (SELECT id, label || ';' AS value FROM contacts) SELECT * FROM x";
  assert.deepEqual(await read({ query, table_path: 'main.cte', where_condition: 'where cte.id > 3' }), [
    { id: 4, value: 'B;' },
  ]);
  await assert.rejects(read({ query: 'SELECT 1; SELECT 2' }));
  await assert.rejects(read({ query: 'SELECT :id' }), /bind all values/);
  assert.deepEqual(await read({ query: "SELECT '?' AS literal" }), [{ literal: '?' }]);
  await assert.rejects(read({ query: 'WITH c AS (SELECT 1) DELETE FROM contacts RETURNING *' }));
  await assert.rejects(
    read({ table_path: 'contacts', where_condition: 'WHERE 1; DELETE FROM contacts' }),
    /one statement/,
  );
  assert.deepEqual(await read(), [
    { id: 3, label: 'A' },
    { id: 4, label: 'B' },
  ]);
});

test('Jdbc quotes identifiers, binds values, and maps rows in the first input column order', async (t) => {
  const { read, write } = await fixture(t);
  const table = 'user "data"';
  const rows = [
    { ['__proto__']: 'value', select: "don't", 'a"b': 'SQL;' },
    { 'a"b': '二', select: '', ['__proto__']: null },
  ];
  await write(rows, { url, table });
  assert.deepEqual(await read({ table_path: table }), rows);
});

test('Composite keys apply upserts, updates, deletes and ignored before-images in one transaction', async (t) => {
  const { read, write, run } = await fixture(t);
  const sink = { Jdbc: { ...target, primary_keys: ['store', 'id'] } };
  const job = {
    source: {
      FakeSource: {
        schema: { fields: { store: 'string', id: 'int', label: 'string' } },
        rows: [
          { fields: ['A', 1, 'old'] },
          { fields: ['B', 1, 'kept'] },
          { kind: 'UPDATE_BEFORE', fields: ['A', 1, 'old'] },
          { kind: 'UPDATE_AFTER', fields: ['A', 1, 'new'] },
          { kind: 'DELETE', fields: ['B', 1, null] },
          { fields: ['A', 2, 'kept'] },
          { kind: 'UPDATE_BEFORE', fields: ['A', 2, 'kept'] },
        ],
      },
    },
    sink,
  };
  await run(job);
  await run(job);
  assert.deepEqual(await read({ query: 'SELECT * FROM contacts ORDER BY id' }), [
    { store: 'A', id: 1, label: 'new' },
    { store: 'A', id: 2, label: 'kept' },
  ]);
  await write([{ id: 1 }, { id: 1 }], { ...keyed, table: 'only_id' });
  assert.deepEqual(await read({ table_path: 'only_id' }), [{ id: 1 }]);
});

test('enable_upsert=false applies change kinds individually to an existing table', async (t) => {
  const { read, run, write } = await fixture(t);
  await write([{ id: 1, label: 'old' }], keyed);
  const sink = { Jdbc: { ...keyed, enable_upsert: false } };
  const job = {
    source: {
      FakeSource: {
        schema: { fields: { id: 'int', label: 'string' } },
        rows: [
          { kind: 'UPDATE_AFTER', fields: [1, 'new'] },
          { kind: 'UPDATE_AFTER', fields: [2, 'absent'] },
          { kind: 'INSERT', fields: [3, 'inserted'] },
        ],
      },
    },
    sink,
  };
  await run(job);
  assert.deepEqual(await read({ query: 'SELECT * FROM contacts ORDER BY id' }), [
    { id: 1, label: 'new' },
    { id: 3, label: 'inserted' },
  ]);
  await assert.rejects(run(job), /UNIQUE/);
  await assert.rejects(run({ ...job, sink: { Jdbc: target } }), /primary_keys/);
});

test('Save modes apply atomically including empty input and column changes', async (t) => {
  const { write, read, file } = await fixture(t);
  const requireTable = { ...target, schema_save_mode: 'ERROR_WHEN_SCHEMA_NOT_EXIST' };
  await assert.rejects(write([], requireTable), /does not exist/);
  assert.equal(existsSync(file), false);
  await write([{ id: 1 }]);
  await assert.rejects(write([], { ...requireTable, table: 'unknown' }), /Missing table/);
  await assert.rejects(write([], { ...target, data_save_mode: 'ERROR_WHEN_DATA_EXISTS' }), /contains data/);
  await write([{ id: 2 }], requireTable);
  assert.deepEqual(await read(), [{ id: 1 }, { id: 2 }]);
  const replace = { ...target, schema_save_mode: 'RECREATE_SCHEMA' };
  await assert.rejects(write([], replace), /needs an input row/);
  assert.deepEqual(await read(), [{ id: 1 }, { id: 2 }]);
  await write([{ label: 'v' }], replace);
  assert.deepEqual(await read(), [{ label: 'v' }]);
  await write([], { ...target, data_save_mode: 'DROP_DATA' });
  assert.deepEqual(await read(), []);
  await write([{ label: 'new' }], { ...target, data_save_mode: 'ERROR_WHEN_DATA_EXISTS' });
  assert.deepEqual(await read(), [{ label: 'new' }]);
});

test('Invalid rows roll back DDL and earlier writes, releasing the database for the next job', async (t) => {
  const { write, read, sql } = await fixture(t);
  await write([{ id: 1 }], keyed);
  const replace = { ...keyed, schema_save_mode: 'RECREATE_SCHEMA' };
  for (const invalid of [
    { id: 2n ** 65n },
    { id: null },
    { id: NaN },
    { id: 2, extra: false },
    {},
    { id: undefined },
    { id: 2 ** 60 },
  ]) {
    await assert.rejects(write([{ id: 3 }, invalid], replace));
    assert.deepEqual(await read(), [{ id: 1 }]);
  }
  await assert.rejects(write([{ id: 4, ID: 5 }]), /distinct/);
  await assert.rejects(write([{ '': 1 }]), /distinct/);
  await assert.rejects(write([{}]), /distinct/);
  sql('CREATE TABLE duplicates(id INTEGER); INSERT INTO duplicates VALUES(1),(1)');
  await assert.rejects(write([{ id: 1 }], { ...keyed, table: 'duplicates' }), /PRIMARY KEY or UNIQUE/);
  await write([{ id: 4 }], keyed);
  assert.deepEqual(await read({ query: 'SELECT * FROM contacts ORDER BY id' }), [{ id: 1 }, { id: 4 }]);
});

test('Database commits last and rolls back a data replacement when another writer fails', async (t) => {
  const { write, read, run } = await fixture(t);
  await write([{ id: 1 }], keyed);
  const job = {
    source: { Memory: { rows: [{ id: 2 }] } },
    sink: [{ plugin_name: 'Jdbc', ...keyed, data_save_mode: 'DROP_DATA' }, { plugin_name: 'Other' }],
  };
  const plugins = {
    sinks: {
      Other: () => () => ({
        write() {},
        commit() {
          throw Error('peer failed');
        },
      }),
    },
  };
  await assert.rejects(run(job, { plugins }), /peer failed/);
  assert.deepEqual(await read(), [{ id: 1 }]);
});

test('Jdbc validates options before opening a database', () => {
  const source = { Memory: { rows: [] } };
  for (const options of [
    { url },
    { url, query: 'DELETE FROM contacts' },
    { url, query: 'SELECT 1', driver: 'com.mysql.cj.jdbc.Driver' },
    { url, table_path: 'wrong.contacts' },
    { url, table_path: 'contacts', where_condition: 'id=2' },
    { url: 'jdbc:sqlite::memory:', query: 'SELECT 1' },
    { url: 'jdbc:mysql:test', table_path: 't' },
    { url, query: 'SELECT 1', partition_column: 'id' },
  ])
    assert.throws(() => planJob({ source: { Jdbc: options }, sink: { Memory: {} } }), { code: 'CONFIG' });
  for (const overrides of [
    { table: 'main.__SEATUNNEL_checkpoints' },
    { database: 'other' },
    { dialect: 'PostgreSQL' },
    { generate_sink_sql: false },
    { primary_keys: ['ID', 'id'] },
    { primary_keys: [] },
    { enable_upsert: 'false' },
    { schema_save_mode: 'CREATE' },
    { data_save_mode: 'CUSTOM_PROCESSING' },
    { query: 'INSERT INTO t VALUES (?)' },
  ])
    assert.throws(() => planJob({ source, sink: { Jdbc: { ...target, ...overrides } } }), {
      code: 'CONFIG',
    });
  assert.throws(
    () =>
      planJob({
        source,
        sink: [
          { plugin_name: 'Jdbc', ...target },
          { plugin_name: 'Jdbc', ...target, table: 'other' },
        ],
      }),
    /single Jdbc/,
  );
});

test('SQLite files stay separate from LocalFile destinations, in either sink order', () => {
  const source = { Memory: { rows: [] } };
  const db = { plugin_name: 'Jdbc', ...target };
  const file = {
    plugin_name: 'LocalFile',
    path: './dir/../sample.db',
    path_type: 'file',
    file_format_type: 'json',
  };
  for (const sink of [
    [db, file],
    [file, db],
  ]) {
    assert.throws(() => planJob({ source, sink }), /Duplicate .*destination/);
  }
  assert.throws(
    () => planJob({ source: { Jdbc: { url, table_path: 'contacts' } }, sink: [file] }),
    /Duplicate .*destination/,
  );
});

test('A bounded source can read a stable snapshot while the sink refreshes a peer table in the same file', async (t) => {
  const { run, write, read } = await fixture(t);
  await write([{ id: 1 }, { id: 2 }]);
  const job = {
    source: { Jdbc: { url, query: 'SELECT id FROM contacts ORDER BY id' } },
    sink: { Jdbc: { url, table: 'copy', data_save_mode: 'DROP_DATA' } },
  };
  await run(job);
  await run(job);
  assert.deepEqual(await read({ query: 'SELECT * FROM copy ORDER BY id' }), [{ id: 1 }, { id: 2 }]);
});

test('A deferred database constraint failure restores the previous LocalFile output', async (t) => {
  const { run, sql, read, file } = await fixture(t);
  const path = file + '.jsonl';
  await writeFile(path, '{"old":true}\n');
  sql(
    'CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE contacts(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)',
  );
  await assert.rejects(
    run({
      source: { Memory: { rows: [{ id: 99 }] } },
      sink: [
        { plugin_name: 'Jdbc', ...target },
        { plugin_name: 'LocalFile', path, data_save_mode: 'DROP_DATA' },
      ],
    }),
    /commit.*FOREIGN KEY/i,
  );
  assert.equal(await readFile(path, 'utf8'), '{"old":true}\n');
  assert.deepEqual(await read(), []);
});

test('A damaged checkpoint fails before later rows are written', async (t) => {
  const { run, sql, read } = await fixture(t);
  const job = {
    env: { 'checkpoint.rows': 1, 'job.name': 'restore' },
    source: { Memory: { rows: [{ id: 1 }] } },
    sink: { Jdbc: target },
  };
  await run(job);
  sql('UPDATE __seatunnel_checkpoints SET offset = -1');
  job.source.Memory.rows.push({ id: 2 });
  await assert.rejects(run(job), { code: 'CHECKPOINT' });
  assert.deepEqual(await read(), [{ id: 1 }]);
});

test('SQLite rejects missing, replaced, or edited checkpointed tables before continuing a job', async (t) => {
  for (const change of [
    'DROP TABLE contacts',
    'DROP TABLE contacts; CREATE TABLE contacts(id, label)',
    'DELETE FROM contacts',
    "UPDATE contacts SET label = 'changed'",
    "INSERT INTO contacts VALUES (99, 'extra')",
    'ALTER TABLE contacts RENAME TO original; CREATE TABLE contacts(id, label)',
  ]) {
    const { run, sql, read } = await fixture(t);
    const rows = [{ id: 1, label: 'first' }];
    const job = {
      env: { 'checkpoint.rows': 1, 'job.name': 'restore' },
      source: { Memory: { rows } },
      sink: { Jdbc: target },
    };
    await run(job);
    sql(change);
    rows.push({ id: 2, label: 'next' });
    await assert.rejects(run(job), { code: 'CHECKPOINT' }, change);
    assert.deepEqual(await read({ query: 'SELECT offset FROM __seatunnel_checkpoints' }), [{ offset: 1 }]);
    if (change === 'DROP TABLE contacts') {
      assert.deepEqual(await read({ query: "SELECT name FROM sqlite_schema WHERE name='contacts'" }), []);
    } else {
      assert.deepEqual(await read({ query: 'SELECT * FROM contacts WHERE id=2' }), []);
    }
  }
});

test('SQLite checkpoints accept committed CDC, rolled-back edits and unrelated writers', async (t) => {
  const { run, sql, read } = await fixture(t);
  const name = 'odd "table"';
  const rows = [{ fields: [1, 'first'] }];
  const job = {
    env: { 'checkpoint.rows': 1, 'job.name': "owner's feed" },
    source: { FakeSource: { schema: { fields: { id: 'int', label: 'string' } }, rows } },
    sink: { Jdbc: { ...keyed, table: name } },
  };
  await run(job);
  sql('BEGIN; DELETE FROM "odd ""table"""; ROLLBACK; CREATE TABLE other(id); INSERT INTO other VALUES(1)');
  rows.push({ kind: 'UPDATE_AFTER', fields: [1, 'new'] }, { kind: 'DELETE', fields: [1, null] });
  assert.equal((await run(job)).rowsWritten, 2);
  assert.deepEqual(await read({ table_path: name }), []);
  rows.push({ fields: [2, 'after'] });
  assert.equal((await run(job)).rowsReplayed, 3);
  assert.deepEqual(await read({ table_path: name }), [{ id: 2, label: 'after' }]);
  assert.equal((await run(job)).rowsWritten, 0);
  assert.deepEqual(await read({ query: "SELECT count(*) AS n FROM sqlite_schema WHERE type='trigger'" }), [
    { n: 3 },
  ]);
});

test('older SQLite checkpoints stay intact while a fresh target adopts typed replay', async (t) => {
  const { run, sql, read } = await fixture(t);
  sql(`CREATE TABLE __seatunnel_checkpoints(name TEXT PRIMARY KEY, signature TEXT NOT NULL, offset INTEGER NOT NULL, digest TEXT NOT NULL);
      INSERT INTO __seatunnel_checkpoints VALUES('old', 'legacy', 1, 'digest');
      CREATE TABLE contacts(id); INSERT INTO contacts VALUES(1)`);
  const job = {
    env: { 'checkpoint.rows': 1, 'job.name': 'old' },
    source: { Memory: { rows: [{ id: 1 }, { id: 2 }] } },
    sink: { Jdbc: target },
  };
  await assert.rejects(run(job), { code: 'CHECKPOINT' });
  job.env['job.name'] = 'fresh';
  job.sink.Jdbc = { ...target, table: 'replacement' };
  assert.equal((await run(job)).rowsWritten, 2);
  assert.equal((await run(job)).rowsReplayed, 2);
  assert.deepEqual(await read(), [{ id: 1 }]);
  assert.deepEqual(await read({ query: "SELECT digest FROM __seatunnel_checkpoints WHERE name='old'" }), [
    { digest: 'digest' },
  ]);
});

test('SQLite preserves existing output when checkpoint metadata or table columns change', async (t) => {
  for (const change of [
    'DELETE FROM __seatunnel_checkpoints',
    'DROP TABLE __seatunnel_checkpoints',
    'ALTER TABLE __seatunnel_checkpoints RENAME TO archive',
    'UPDATE __seatunnel_checkpoints SET guard=NULL; DROP TABLE contacts',
    'ALTER TABLE contacts RENAME COLUMN label TO previous; ALTER TABLE contacts ADD COLUMN label TEXT',
    'rename job',
  ]) {
    const { run, sql, read } = await fixture(t);
    const rows = [{ id: 1, label: 'first' }];
    const job = {
      env: { 'checkpoint.rows': 1, 'job.name': 'import' },
      source: { Memory: { rows } },
      sink: { Jdbc: target },
    };
    await run(job);
    if (change === 'rename job') job.env['job.name'] = 'renamed';
    else sql(change);
    rows.push({ id: 2, label: 'next' });
    await assert.rejects(run(job), { code: 'CHECKPOINT' }, change);
    if (!change.includes('DROP TABLE contacts')) {
      assert.deepEqual(await read({ query: 'SELECT id FROM contacts' }), [{ id: 1 }]);
    }
  }
});

test('a checkpointed column keeps its data across an attempted drop and identical re-add', async (t) => {
  const { run, sql, read } = await fixture(t);
  sql('CREATE TABLE contacts(id, label)');
  const rows = [{ id: 1, label: 'first' }];
  const job = {
    env: { 'checkpoint.rows': 1, 'job.name': 'import' },
    source: { Memory: { rows } },
    sink: { Jdbc: target },
  };
  await run(job);
  assert.throws(
    () => sql('ALTER TABLE contacts DROP COLUMN label; ALTER TABLE contacts ADD COLUMN label'),
    /trigger/i,
  );
  rows.push({ id: 2, label: 'next' });
  assert.equal((await run(job)).rowsReplayed, 1);
  assert.deepEqual(await read(), rows);
});
