import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { fileSource, fileSink } from '../dist/files.js';

async function workspace(t) {
  const baseDir = await mkdtemp(join(tmpdir(), 'seatunnel-files-'));
  t.after(() => rm(baseDir, { recursive: true, force: true }));
  const controller = new AbortController();
  const context = { baseDir, signal: controller.signal };
  const path = (filename) => join(baseDir, filename);
  return {
    context,
    controller,
    path,
    set: (filename, data) => writeFile(path(filename), data),
    get: (filename) => readFile(path(filename), 'utf8'),
    read: (options) => Array.fromAsync(fileSource(options)(context)),
    write: async (options, rows) => {
      const writer = await fileSink(options)(context);
      try {
        for (const row of rows) await writer.write(row);
        await writer.prepare();
        await writer.commit();
      } catch (error) {
        await writer.abort(error);
        throw error;
      } finally {
        await writer.close();
      }
    },
  };
}

test('CSV skips a physical preamble and maps multiline fields by name in schema order', async (t) => {
  const { set, read } = await workspace(t);
  await set('in.csv', '\uFEFFreport "title\r\nextra,name,id\r\nx,"Ada ""Ace""\r\nL.",8\r\ny,NULL,9');
  const options = {
    path: 'in.csv',
    skip_header_row_number: 1,
    csv_use_header_line: true,
    null_format: 'NULL',
    'schema.fields': { id: 'int', name: 'string' },
  };
  assert.deepEqual(await read(options), [
    { id: 8, name: 'Ada "Ace"\r\nL.' },
    { id: 9, name: null },
  ]);
  assert.deepEqual(await read({ ...options, read_columns: ['name'] }), [
    { name: 'Ada "Ace"\r\nL.' },
    { name: null },
  ]);
});

test('CSV streams quoting, Unicode, long fields and embedded separators across chunks', async (t) => {
  const { read, write } = await workspace(t);
  const rows = [
    { id: 1, note: '☕'.repeat(65536) + ';"hi"\n' },
    { note: '', id: 2 },
  ];
  const options = { path: 'out.csv', field_delimiter: ';' };
  await write({ ...options, enable_header_write: true }, rows);
  assert.deepEqual(
    await read({
      ...options,
      csv_use_header_line: true,
      schema: { fields: { id: 'int', note: 'string' } },
    }),
    rows,
  );
  await write({ ...options, enable_header_write: true }, [{ id: 3, note: 'Café' }]);
  const result = await read({ ...options, csv_use_header_line: true });
  assert.equal(result.length, 3);
  assert.deepEqual(result.at(-1), { id: '3', note: 'Café' });
});

test('text and CSV allow raw lines, with nullable delimited data when a schema is supplied', async (t) => {
  const { set, get, read, write } = await workspace(t);
  await set('raw.csv', 'a,b\r\n\r\n1,2');
  assert.deepEqual(await read({ path: 'raw.csv' }), [
    { content: 'a,b' },
    { content: '' },
    { content: '1,2' },
  ]);
  const options = { path: 'typed.txt', field_delimiter: '|', row_delimiter: '##', null_format: 'NULL' };
  await write({ ...options, sink_columns: ['flag', 'amount'] }, [
    { amount: 3, flag: true, extra: 1 },
    { flag: false, amount: null },
  ]);
  assert.equal(await get('typed.txt'), 'true|3##false|NULL##');
  assert.deepEqual(
    await read({
      ...options,
      'schema.columns': [
        { name: 'flag', type: 'boolean' },
        { name: 'amount', type: 'int' },
      ],
    }),
    [
      { flag: true, amount: 3 },
      { flag: false, amount: null },
    ],
  );
});

test('JSON Lines preserves exact integers, nested values, own properties and null', async (t) => {
  const { read, write, get, path } = await workspace(t);
  const row = { id: 9223372036854775807n, nested: [null, true, { s: 'text' }], ['__proto__']: 'column' };
  await write({ path: 'rows.ndjson' }, [row]);
  assert.match(await get('rows.ndjson'), /"id":9223372036854775807/);
  assert.deepEqual(await read({ path: pathToFileURL(path('rows.ndjson')).href }), [row]);
  const keys = ['nested', 'id'];
  await write({ path: 'copy.jsonl', sink_columns: keys }, [row]);
  assert.deepEqual(await read({ path: 'copy.jsonl' }), [{ nested: row.nested, id: row.id }]);
});

test('JSON Lines reports duplicate fields before projecting columns', async (t) => {
  const { read, set } = await workspace(t);
  await set('rows.jsonl', '{"id":1}\n{"id":2,"extra":{"x":1,"x":2}}\n');
  await assert.rejects(read({ path: 'rows.jsonl', read_columns: ['id'] }), {
    code: 'FILE',
    message: /rows\.jsonl record 2: Duplicate JSON field$/,
  });
});

test('JSON Lines preserves binary slices and nested bytes alongside literal Buffer-shaped data', async (t) => {
  const { write, read, get } = await workspace(t);
  const path = 'receipts.jsonl';
  const bytes = Buffer.from([8, 255, 1, 9]).subarray(1, 3);
  const literal = { type: 'Buffer', data: [255, 1] };
  await write({ path }, [{ key: bytes, parts: [bytes, Uint8Array.of(255, 1), Buffer.alloc(0)], literal }]);
  assert.deepEqual(JSON.parse(await get(path)), { key: '/wE=', parts: ['/wE=', '/wE=', ''], literal });
  const key = Uint8Array.of(255, 1);
  assert.deepEqual(await read({ path, 'schema.fields': { key: 'bytes', parts: 'array<bytes>' } }), [
    { key, parts: [key, key, new Uint8Array()] },
  ]);
});

test('directory scans are deterministic, filter by file name and append partition columns', async (t) => {
  const { set, read, path } = await workspace(t);
  await mkdir(path('input/region=west'), { recursive: true });
  await set('input/region=west/part-b.json', '{"id":3}\n');
  await set('input/region=west/part-a.json', '{"id":2}\n');
  await set('input/region=west/.partial.json', 'not a record');
  await set('input/part-0.json', '{"id":1}');
  await set('input/ignore.json', 'meta');
  await set('input/part-1.csv', 'name');
  const options = {
    path: 'input',
    file_format_type: 'json',
    file_filter_pattern: '^part-',
    filename_extension: '.json',
  };
  assert.deepEqual(await read(options), [{ id: 1 }, { id: 2, region: 'west' }, { id: 3, region: 'west' }]);
  assert.deepEqual(await read({ ...options, recursive_file_scan: false }), [{ id: 1 }]);
  assert.deepEqual(await read({ ...options, parse_partition_from_path: false }), [
    { id: 1 },
    { id: 2 },
    { id: 3 },
  ]);
  await set('input/region=west/part-c.json', '{"region":"east"}');
  await assert.rejects(read(options), /partition column region/);
});

test('append fills in a missing row separator and rejects mismatched headers and conflicting writers', async (t) => {
  const { set, get, write, context } = await workspace(t);
  const options = { path: 'data.csv', enable_header_write: true };
  await set('data.csv', 'id,name\n1,Ada');
  await write(options, [{ id: 2, name: 'Tia' }]);
  await assert.rejects(write(options, [{ id: 3, other: 'C' }]), /header differs/);
  await assert.rejects(
    write({ ...options, data_save_mode: 'ERROR_WHEN_DATA_EXISTS' }, [{ id: 4, name: 'A' }]),
    /data exists/,
  );
  const first = await fileSink(options)(context);
  try {
    await assert.rejects(fileSink(options)(context), /writer already active/);
  } finally {
    await first.abort();
    await first.close();
  }
  assert.equal(await get('data.csv'), 'id,name\n1,Ada\n2,Tia\n');
  assert.deepEqual(await readdir(context.baseDir), ['data.csv']);
});

test('an exact file stays intact through prepare and can roll back a committed replacement', async (t) => {
  const { set, get, context } = await workspace(t);
  await set('data.jsonl', '{"id":1}\n');
  const writer = await fileSink({ path: 'data.jsonl', data_save_mode: 'DROP_DATA' })(context);
  await writer.write({ id: 2 });
  await writer.prepare();
  assert.equal(await get('data.jsonl'), '{"id":1}\n');
  await writer.commit();
  assert.equal(await get('data.jsonl'), '{"id":2}\n');
  await writer.abort(new Error('peer sink failed'));
  await writer.close();
  assert.equal(await get('data.jsonl'), '{"id":1}\n');
  assert.deepEqual(await readdir(context.baseDir), ['data.jsonl']);
});

test('directory restarts append, roll back, or replace generated part files and preserve unrelated data', async (t) => {
  const { read, write, path, context, set, get } = await workspace(t);
  const options = { path: 'events', file_format_type: 'json' };
  await write(options, [{ id: 1 }]);
  await write(options, [{ id: 2 }]);
  const before = await read(options);
  assert.deepEqual(before.map(({ id }) => id).sort(), [1, 2]);
  const replace = { ...options, data_save_mode: 'DROP_DATA' };
  const writer = await fileSink(replace)(context);
  await writer.write({ id: 3 });
  await writer.prepare();
  await writer.commit();
  assert.deepEqual(await read(options), [{ id: 3 }]);
  await writer.abort(new Error('peer failed'));
  await writer.close();
  assert.deepEqual(await read(options), before);
  await write(replace, [{ id: 4 }]);
  assert.deepEqual(await read(options), [{ id: 4 }]);
  await set('events/preserve.txt', 'mine');
  await assert.rejects(write(replace, []), /only generated part files/);
  assert.equal(await get('events/preserve.txt'), 'mine');
  assert.equal((await readdir(path('events'))).length, 2);
});

test('empty results and file extensions obey explicit sink controls', async (t) => {
  const { get, write, read, path, context } = await workspace(t);
  await write({ path: 'skip.json' }, []);
  assert.deepEqual(await readdir(context.baseDir), []);
  await write({ path: 'empty.json', create_empty_file_when_no_data: true }, []);
  assert.equal(await get('empty.json'), '');
  await write({ path: 'empty.json' }, [{ id: 1 }]);
  await write({ path: 'empty.json', data_save_mode: 'DROP_DATA' }, []);
  assert.equal(await get('empty.json'), '');
  await write(
    { path: 'data.csv', path_type: 'directory', filename_extension: 'dat', csv_string_quote_mode: 'ALL' },
    [{ id: 5 }],
  );
  assert.match((await readdir(path('data.csv')))[0], /\.dat$/);
  assert.deepEqual(await read({ path: 'data.csv', schema: { fields: { id: 'int' } } }), [{ id: 5 }]);
  await assert.rejects(
    write({ path: 'missing', schema_save_mode: 'ERROR_WHEN_SCHEMA_NOT_EXIST' }, []),
    /must exist/,
  );
});

test('read failures include location, reject malformed data and propagate cancellation', async (t) => {
  const { set, read, controller } = await workspace(t);
  const csv = { path: 'bad.csv', csv_use_header_line: true };
  await set('bad.csv', 'a,a\n1,2');
  await assert.rejects(read(csv), /distinct/);
  await set('bad.csv', 'x,y\na,"unclosed');
  await assert.rejects(read(csv), { code: 'FILE', message: /bad\.csv.*[Qq]uote/ });
  await assert.rejects(read({ ...csv, skip_header_row_number: 10 }), /skip_header/);
  await set('bad.json', '{"id":1}\nnull');
  await assert.rejects(read({ path: 'bad.json' }), /bad\.json record 2/);
  await set('bad.json', Buffer.of(0xff));
  await assert.rejects(read({ path: 'bad.json' }), { code: 'FILE' });
  await assert.rejects(read({ path: 'missing.txt' }), { code: 'FILE' });
  controller.abort(new Error('stop reading'));
  await assert.rejects(read(csv), /stop reading/);
});

test('staging preserves externally edited targets, and refuses symlink destinations', async (t) => {
  const { set, get, write, path, context } = await workspace(t);
  await set('original.txt', 'old');
  const writer = await fileSink({ path: 'original.txt', data_save_mode: 'DROP_DATA' })(context);
  await writer.write({ content: 'ours' });
  await writer.prepare();
  await set('original.txt', 'changed outside');
  await assert.rejects(writer.commit(), /destination changed/);
  await writer.abort();
  await writer.close();
  assert.equal(await get('original.txt'), 'changed outside');
  if (process.platform !== 'win32') {
    await symlink(path('original.txt'), path('link.txt'));
    await assert.rejects(write({ path: 'link.txt' }, [{ content: 'new' }]), /regular file/);
    assert.equal(await get('original.txt'), 'changed outside');
  }
});

test('validation rejects malformed options before accessing storage', () => {
  for (const options of [
    {},
    { path: '' },
    { path: 'https://example.com' },
    { path: 'in.csv', skip_header_row_number: -1 },
    { path: 'in.csv', read_columns: ['id'] },
    { path: 'data.csv', schema: { fields: { x: 'int' } }, read_columns: ['missing'] },
    { path: 'in.csv', csv_use_header_line: 'yes' },
    { path: 'input', file_filter_pattern: '[' },
    { path: 'rows.json', encoding: 'latin1' },
    { path: 'raw', file_format_type: 'pdf' },
    { path: 'in.csv', quote_char: 'AB' },
    { path: 'x', unknown: true },
  ])
    assert.throws(() => fileSource(options), { code: 'CONFIG' });
  for (const options of [
    { path: 'out', path_type: 'dir' },
    { path: 'out', data_save_mode: 'unknown' },
    { path: 'out', schema_save_mode: 'unknown' },
    { path: 'out', filename_extension: '../bad' },
    { path: 'out', sink_columns: ['id', 'id'] },
    { path: 'out', is_enable_transaction: false },
    { path: 'out.json', enable_header_write: true },
    { path: 'out', unknown: true },
  ])
    assert.throws(() => fileSink(options), { code: 'CONFIG' });
});

test('simultaneous opens grant exactly one writer and release the lock on close', async (t) => {
  const { context, path } = await workspace(t);
  const openWriter = fileSink({ path: 'target.jsonl' });
  const attempts = await Promise.allSettled(Array.from({ length: 8 }, () => openWriter(context)));
  const ready = attempts.filter((result) => result.status === 'fulfilled');
  assert.equal(ready.length, 1);
  for (const result of attempts)
    if (result.status === 'rejected') assert.match(result.reason.message, /already active/);
  if (process.platform !== 'win32')
    assert.equal((await stat(path('.target.jsonl.seatunnel-stage'))).mode & 0o777, 0o700);
  await ready[0].value.close();
  await (await openWriter(context)).close();
  assert.deepEqual(await readdir(context.baseDir), []);
});

test(
  'replace and append preserve destination permissions',
  { skip: process.platform === 'win32' },
  async (t) => {
    const { path, set, write } = await workspace(t);
    await set('target.txt', 'prior\n');
    for (const mode of [0o600, 0o660]) {
      await chmod(path('target.txt'), mode);
      for (const data_save_mode of ['DROP_DATA', 'APPEND_DATA']) {
        await write({ path: 'target.txt', data_save_mode }, [{ s: 'row' }]);
        assert.equal((await stat(path('target.txt'))).mode & 0o777, mode);
      }
    }
  },
);

test('a rollback conflict preserves both the new external version and the backup', async (t) => {
  const { set, get, context } = await workspace(t);
  await set('target.txt', 'original');
  const writer = await fileSink({ path: 'target.txt', data_save_mode: 'DROP_DATA' })(context);
  await writer.write({ s: 'ours' });
  await writer.prepare();
  await writer.commit();
  await set('target.txt', 'changed after commit');
  await assert.rejects(writer.abort(), /destination changed/);
  await writer.close();
  assert.equal(await get('target.txt'), 'changed after commit');
  assert.equal(await get('.target.txt.seatunnel-stage/original'), 'original');
});

test('directory rollback restores any parts already moved when a later part changed', async (t) => {
  const { write, path, set, get, context } = await workspace(t);
  const options = { path: 'out', file_format_type: 'json' };
  await write(options, [{ id: 1 }]);
  await write(options, [{ id: 2 }]);
  const names = await readdir(path('out'));
  const before = await get('out/' + names[0]);
  const writer = await fileSink({ ...options, data_save_mode: 'DROP_DATA' })(context);
  await writer.write({ id: 3 });
  await writer.prepare();
  await set('out/' + names[1], '{"id":777}');
  await assert.rejects(writer.commit(), /destination changed/);
  await writer.abort();
  await writer.close();
  assert.equal(await get('out/' + names[0]), before);
  assert.equal(await get('out/' + names[1]), '{"id":777}');
  assert.deepEqual(await readdir(context.baseDir), ['out']);
});

test('Parquet round-trips typed records in bounded batches with projected range reads', async (t) => {
  const { write, read, path } = await workspace(t);
  const schema = {
    fields: {
      id: 'bigint',
      amount: 'decimal(19, 2)',
      active: 'boolean',
      count: 'int',
      score: 'double',
      weight: 'float',
      label: 'string',
      blob: 'bytes',
      tags: 'array<string>',
      attrs: 'map<string,int>',
      address: { city: 'string' },
      day: 'date',
      time: 'time',
      event: 'timestamp',
      at: 'timestamp_tz',
    },
  };
  const row = {
    id: 9223372036854775807n,
    amount: '12345678901234567.19',
    active: true,
    count: -3,
    score: 0.125,
    weight: 1.25,
    label: 'Café',
    blob: Uint8Array.of(255, 3, 0),
    tags: ['a', null, 'b'],
    attrs: { x: 1 },
    address: { city: 'London' },
    day: '1900-02-28',
    time: '23:59:59.000005',
    event: '1969-12-31T23:59:59.999999',
    at: '2024-01-01T02:00:00.000001+02:00',
  };
  const expected = { ...row, at: '2024-01-01T00:00:00.000001Z' };
  const empty = Object.fromEntries(Object.keys(row).map((k) => [k, null]));
  await write({ path: 'rows.parquet', schema, parquet_batch_rows: 2, compress_codec: 'gzip' }, [
    row,
    {},
    row,
  ]);
  const { readParquetMetadata } = await import('parquet-typescript');
  const info = await readParquetMetadata(await readFile(path('rows.parquet')));
  assert.equal(info.rowCount, 3n);
  assert.equal(info.rowGroups.length, 2);
  assert.deepEqual(await read({ path: 'rows.parquet' }), [expected, empty, expected]);
  assert.deepEqual(
    await read({ path: 'rows.parquet', read_columns: ['amount', 'id'] }),
    [expected, empty, expected].map(({ amount, id }) => ({ amount, id })),
  );
  await assert.rejects(read({ path: 'rows.parquet', read_columns: ['misspelled'] }), /misspelled/);
});

test('Parquet nanosecond timestamps keep adjacent events, negative instants and nested offsets', async (t) => {
  const { write, read, path } = await workspace(t);
  const options = {
    path: 'activity.parquet',
    parquet_timestamp_unit: 'NANOS',
    parquet_batch_rows: 1,
    schema: {
      fields: {
        at: 'timestamp',
        details: { changes: 'array<timestamp_tz>' },
        clocks: 'map<string,timestamp>',
        time: 'time',
      },
    },
  };
  const row = {
    at: '2025-01-01T00:00:00.000000001',
    details: { changes: ['1970-01-01T01:59:59.999999999+02:00', null] },
    clocks: { start: '1969-12-31T23:59:59.999999999' },
    time: '23:59:59.999999',
  };
  const next = { ...row, at: '2025-01-01T00:00:00.000000002', details: null };
  await write(options, [row, next]);
  const { readParquet } = await import('parquet-typescript');
  const raw = await readParquet(await readFile(path(options.path)));
  assert.deepEqual(
    raw.map(({ at }) => at),
    [1735689600000000001n, 1735689600000000002n],
  );
  assert.equal(raw[0].clocks.get('start'), -1n);
  assert.equal(raw[0].time, 86399999999n);
  assert.deepEqual(raw[0].details.changes, [-1n, null]);
  const expected = [{ ...row, details: { changes: ['1969-12-31T23:59:59.999999999Z', null] } }, next];
  assert.deepEqual(await read({ path: options.path }), expected);
  assert.deepEqual(await read({ path: options.path, read_columns: ['at'] }), [
    { at: row.at },
    { at: next.at },
  ]);
  await assert.rejects(
    write({ ...options, data_save_mode: 'DROP_DATA' }, [
      row,
      { ...next, at: '2262-04-11T23:47:16.854775808' },
    ]),
    /range|overflow|64-bit/,
  );
  assert.deepEqual(await read({ path: options.path }), expected);
});

test('Parquet file reruns use explicit replacement and directories append complete parts', async (t) => {
  const { write, read } = await workspace(t);
  const options = {
    path: 'rows.parquet',
    'schema.fields': { id: 'int', label: 'string' },
    sink_columns: ['id'],
  };
  await write(options, [{ id: 7, label: 'seven' }]);
  await assert.rejects(write(options, [{ id: 9 }]), /data exists/);
  assert.deepEqual(await read({ path: options.path }), [{ id: 7 }]);
  await write({ ...options, data_save_mode: 'DROP_DATA' }, []);
  assert.deepEqual(await read({ path: options.path }), []);
  const directory = { ...options, path: 'events', file_format_type: 'parquet' };
  await write(directory, [{ id: 1 }]);
  await write(directory, [{ id: 2 }]);
  assert.deepEqual(
    (await read({ path: 'events', file_format_type: 'parquet' })).map((row) => row.id).sort(),
    [1, 2],
  );
  await write({ ...directory, data_save_mode: 'DROP_DATA' }, [{ id: 3 }]);
  assert.deepEqual(await read({ path: 'events', file_format_type: 'parquet' }), [{ id: 3 }]);
});

test('Parquet job rolls back on peer failure, bad input or cancellation', async (t) => {
  const { write, read, context, controller } = await workspace(t);
  const { runJob } = await import('../dist/index.js');
  const options = {
    path: 'audit.parquet',
    schema: { fields: { when: 'timestamp' } },
    data_save_mode: 'DROP_DATA',
    parquet_batch_rows: 1,
  };
  const valid = { when: '2024-04-17T04:00:00' };
  await write(options, [valid]);
  const job = {
    source: [{ plugin_name: 'Memory', rows: [{ when: '2025-01-01T00:00:00' }] }],
    sink: [{ plugin_name: 'LocalFile', ...options }, { plugin_name: 'Peer' }],
  };
  const plugins = {
    sinks: {
      Peer: () => () => ({
        write() {},
        commit() {
          throw new Error('peer commit failed');
        },
      }),
    },
  };
  await assert.rejects(runJob(job, { baseDir: context.baseDir, plugins }), /peer commit failed/);
  assert.deepEqual(await read({ path: options.path }), [valid]);
  await assert.rejects(write(options, [valid, { when: '2024-04-17T04:00:00.1234567' }]), /microsecond/);
  assert.deepEqual(await read({ path: options.path }), [valid]);
  const writer = await fileSink(options)(context);
  await writer.write(valid);
  controller.abort(new Error('cancel transfer'));
  await assert.rejects(writer.write(valid), /cancel transfer/);
  await writer.abort();
  await writer.close();
  assert.deepEqual(await readdir(context.baseDir), ['audit.parquet']);
});

test('Parquet validates schema, format options, codecs and append behavior at planning time', () => {
  const options = { path: 'rows.parquet', schema: { fields: { id: 'int' } } };
  for (const patch of [
    { schema: undefined },
    { schema: { fields: { x: 'json' } } },
    { schema: { fields: { x: 'map<int,string>' } } },
    { data_save_mode: 'APPEND_DATA' },
    { compress_codec: 'unknown' },
    { parquet_batch_rows: 0 },
    { parquet_timestamp_unit: 'seconds' },
    { enable_header_write: true },
    { sink_columns: ['absent'] },
  ])
    assert.throws(() => fileSink({ ...options, ...patch }), { code: 'CONFIG' });
  assert.throws(() => fileSource({ path: 'rows.parquet', skip_header_row_number: 1 }), { code: 'CONFIG' });
  assert.throws(() => fileSink({ path: 'rows.csv', parquet_timestamp_unit: 'nanos' }), { code: 'CONFIG' });
});

test('package loads with the optional Parquet peer absent and reports an install command on use', () => {
  const script = `
    import {registerHooks} from 'node:module';
    import assert from 'node:assert/strict';
    registerHooks({resolve(name,context,next){
      if(name==='parquet-typescript') throw Object.assign(new Error('peer absent'), {code:'ERR_MODULE_NOT_FOUND'});
      return next(name,context);
    }});
    const {runJob} = await import('seatunnel-typescript');
    const source = [{plugin_name:'Memory',rows:[{id:1}]}];
    const ok = await runJob({source,sink:[{plugin_name:'Memory'}]});
    assert.equal(ok.rowsWritten,1);
    await assert.rejects(runJob({source,sink:[{plugin_name:'LocalFile',path:'events.parquet',schema:{fields:{id:'int'}}}]}),
      /npm install parquet-typescript/);
  `;
  const result = spawnSync(process.execPath, ['--input-type=module', '--eval', script], {
    encoding: 'utf8',
    cwd: new URL('..', import.meta.url),
  });
  assert.equal(result.status, 0, result.stderr);
});

test('CSV preserves a single null row separately from a quoted empty string', async (t) => {
  const { read, write, set } = await workspace(t);
  const rows = [{ name: null }, { name: '' }, { name: 'Ada' }, { name: null }];
  for (const header of [false, true]) {
    const path = header ? 'with.csv' : 'without.csv';
    await write({ path, enable_header_write: header }, rows);
    const source = header
      ? { path, csv_use_header_line: true }
      : { path, schema: { fields: { name: 'string' } } };
    assert.deepEqual(await read(source), rows);
  }
  await set('multiple.csv', '\nid,name\n\n1,\n2,""\n');
  const options = { path: 'multiple.csv', csv_use_header_line: true };
  assert.deepEqual(await read(options), [
    { id: '1', name: null },
    { id: '2', name: '' },
  ]);
  await set('multiple.csv', 'id,name\n1\n');
  await assert.rejects(read(options), /expected 2 CSV fields/);
});
