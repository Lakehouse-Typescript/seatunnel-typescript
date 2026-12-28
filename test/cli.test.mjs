import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

function cli(args, input = '') {
  const result = spawnSync(process.execPath, ['dist/cli.js', ...args], {
    input,
    encoding: 'utf8',
    timeout: 30000,
  });
  assert.ifError(result.error);
  return { status: result.status, out: result.stdout.trim(), err: result.stderr.trim() };
}
async function workspace(t) {
  const dir = await mkdtemp(join(tmpdir(), 'seatunnel-cli-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

test('CLI exposes usage, version and clear errors for unsupported flags', async () => {
  assert.match(cli(['--help']).out, /--explain/);
  assert.equal(cli(['-v']).out, JSON.parse(await readFile('package.json', 'utf8')).version);
  for (const flags of [
    [],
    ['--missing'],
    ['-c', '-', '-m', 'cluster'],
    ['-c', '-', '--check', '--explain'],
    ['-c', '-', '--metrics', '--check'],
    ['-c', '-', '-i', 'bad'],
    ['-c', '-', '-i', 'amount=1', '-i', 'amount=2'],
  ]) {
    const { out, err, status } = cli(flags);
    assert.equal(status, 2, err);
    assert.equal(out, '');
    assert.match(err, /^\[(CONFIG|CLI)\]/);
  }
});

test('check and explain validate plugins and graph without opening files or exposing options', async (t) => {
  const dir = await workspace(t);
  const config = join(dir, 'job.conf');
  const text =
    'source { LocalFile {path="missing-file.csv" plugin_output=users} } sink {LocalFile {path="people.jsonl"}}';
  await writeFile(config, text);
  assert.match(cli(['-c', config, '--check']).out, /Valid job/);
  const explained = cli(['-c', config, '--explain']);
  assert.equal(explained.status, 0);
  assert.doesNotMatch(explained.out, /missing-file|people\.jsonl/);
  assert.deepEqual(JSON.parse(explained.out).stages[1].inputs, ['users']);
  const failed = cli(['-c', config]);
  assert.equal(failed.status, 1);
  assert.match(failed.err, /missing-file/);
  assert.deepEqual(await readdir(dir), ['job.conf']);
  const invalid = cli(['-c', '-', '--check'], text.replace('LocalFile', 'Invalid'));
  assert.equal(invalid.status, 2);
  assert.match(invalid.err, /source.*Unknown plugin Invalid/);
});

test('Console outputs JSON rows and keeps metrics separate', () => {
  const { status, out, err } = cli([
    '--config',
    'examples/orders.conf',
    '-i',
    'minimum=3000',
    '-m',
    'local',
    '--metrics',
  ]);
  assert.equal(status, 0, err);
  assert.deepEqual(JSON.parse(out), { id: 103, customer: 'SAM', cents: 3100 });
  const report = JSON.parse(err);
  assert.equal(report.rowsRead, 3);
  assert.equal(report.rowsWritten, 1);
  assert.equal(report.outputs, undefined);
  const stdin = cli(['-c', '-'], 'source { Memory {rows=[{id=1}]} } sink {Console {}}');
  assert.equal(stdin.out, '{"id":1}');
});

test('JSON jobs resolve paths relative to the config and accept a base directory override', async (t) => {
  const dir = await workspace(t);
  const override = await workspace(t);
  const job = join(dir, 'local.json');
  const input = {
    source: [{ plugin_name: 'Memory', rows: [{ x: 'literal' }] }],
    sink: [{ plugin_name: 'LocalFile', path: 'file.jsonl' }],
  };
  await writeFile(job, JSON.stringify(input));
  assert.equal(cli(['-c', job, '-i', 'value=custom']).status, 2);
  for (const [path, args] of [
    [dir, []],
    [override, ['--base-dir', override]],
  ]) {
    const result = cli(['-c', job, ...args]);
    assert.equal(result.status, 0, result.err);
    assert.equal(await readFile(join(path, 'file.jsonl'), 'utf8'), '{"x":"literal"}\n');
  }
});
