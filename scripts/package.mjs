import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFileSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const cwd = mkdtempSync(join(tmpdir(), 'seatunnel-consumer-'));
const run = (binary, ...args) => execute(cwd, binary, args);

function execute(directory, binary, args) {
  const proc = spawnSync(binary, args, { cwd: directory, encoding: 'utf8', timeout: 120_000 });
  if (proc.error) throw proc.error;
  assert.equal(proc.status, 0, `${binary} failed\n${proc.stdout}\n${proc.stderr}`);
  return proc.stdout.trim();
}

try {
  const [archive] = JSON.parse(
    execute(root, 'npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', cwd]),
  );
  const files = new Set(archive.files.map((file) => file.path));
  for (const path of [
    'package.json',
    'dist/cli.js',
    'dist/index.js',
    'dist/index.d.ts',
    'dist/errors.js',
    'dist/errors.d.ts',
    'examples/pipeline.ts',
    'examples/orders.conf',
    'LICENSE',
    'NOTICE',
    'docs/files.md',
    'README.md',
  ])
    assert.ok(files.has(path), 'Missing ' + path);
  for (const path of ['FEATURES.md', 'GUIDE.md']) {
    if (existsSync(join(root, path))) assert.ok(files.has(path), 'Missing ' + path);
  }
  for (const file of files)
    assert.match(
      file,
      /^(?:dist\/.*\.(?:js|d\.ts)|examples\/.+|docs\/.+\.md|package\.json|README\.md|FEATURES\.md|GUIDE\.md|LICENSE|NOTICE)$/,
    );

  const manifest = join(cwd, 'package.json');
  writeFileSync(manifest, JSON.stringify({ type: 'module', private: true }));
  run(
    'npm',
    'install',
    '--ignore-scripts',
    '--prefer-offline',
    '--no-audit',
    '--no-fund',
    './' + archive.filename,
    '@types/node@>=22.15',
  );
  const consumer = createRequire(manifest);
  const library = join(cwd, 'node_modules', 'seatunnel-typescript');
  assert.equal(consumer.resolve('seatunnel-typescript'), join(library, 'dist/index.js'));
  assert.equal(consumer.resolve('seatunnel-typescript/errors'), join(library, 'dist/errors.js'));
  assert.throws(() => consumer.resolve('arrow-typescript'), { code: 'MODULE_NOT_FOUND' });
  assert.throws(() => consumer.resolve('parquet-typescript'), { code: 'MODULE_NOT_FOUND' });
  run(
    process.execPath,
    '--input-type=module',
    '--eval',
    `
    import assert from 'node:assert/strict';
    import { SeaTunnelError, pipeline, planJob, runJob } from 'seatunnel-typescript';
    import { SeaTunnelError as ExportedError } from 'seatunnel-typescript/errors';
    assert.equal(SeaTunnelError, ExportedError);
    assert.throws(()=>planJob({}),ExportedError);
    await assert.rejects(runJob({
      source: {Memory: {rows: [{id:1}]}},
      sink: {LocalFile: {path:'optional.arrows',schema:{fields:{id:'int'}}}},
    }), /npm install arrow-typescript/);
    assert.deepEqual(await pipeline([{id:1}]).map(row=>({id:row.id+1})).collect(),[{id:2}]);
  `,
  );

  copyFileSync(join(root, 'test/public-api.ts'), join(cwd, 'contracts.ts'));
  for (const name of ['orders.conf', 'pipeline.ts'])
    copyFileSync(join(library, 'examples', name), join(cwd, name));
  const snippets = [];
  const readme = readFileSync(join(library, 'README.md'), 'utf8');
  for (const [, language, code] of readme.matchAll(
    /^```(ts|typescript|js|javascript|hocon)\s*\n([\s\S]*?)^```/gm,
  )) {
    const extension = language === 'hocon' ? 'conf' : language.startsWith('t') ? 'ts' : 'mjs';
    const filename = 'readme-' + snippets.length + '.' + extension;
    writeFileSync(join(cwd, filename), code);
    snippets.push(filename);
  }
  assert.ok(snippets.length >= 3, 'Expected the HOCON and TypeScript README examples');
  writeFileSync(
    join(cwd, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        strict: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
        noEmit: true,
        verbatimModuleSyntax: true,
        target: 'ES2023',
        module: 'NodeNext',
        types: ['node'],
        lib: ['ES2023'],
      },
      include: ['*.ts'],
    }),
  );
  run(resolve(root, 'node_modules/.bin/tsc'), '-p', 'tsconfig.json');

  const cli = join(cwd, 'node_modules', '.bin', 'seatunnel-ts');
  const alias = join(cwd, 'node_modules', '.bin', 'seatunnel-typescript');
  assert.equal(run(alias, '--version'), archive.version);
  assert.match(run(cli, '--config', 'orders.conf', '--check'), /Paid orders/);
  const expected = [
    { id: 101, customer: 'ADA', cents: 2500 },
    { id: 103, customer: 'SAM', cents: 3100 },
  ];
  const rows = run(cli, '--config', 'orders.conf')
    .split(/\r?\n/)
    .map((line) => JSON.parse(line));
  assert.deepEqual(rows, expected);
  assert.deepEqual(JSON.parse(run(cli, '--config', 'orders.conf', '-i', 'minimum=3000')), expected[1]);
  const example = run(process.execPath, '--experimental-strip-types', 'pipeline.ts').split(/\r?\n/);
  assert.equal(example.pop(), 'Receipts written: 2');
  assert.deepEqual(
    example.map((line) => JSON.parse(line)),
    expected,
  );
  const results = snippets.map((snippet) =>
    snippet.endsWith('.conf')
      ? run(cli, '--config', snippet)
      : run(process.execPath, '--experimental-strip-types', snippet),
  );
  assert.deepEqual(JSON.parse(results[0]), { id: 101, buyer: 'Ada' });
  assert.match(results[1], /buyer: 'Ada', cents: 2500/);
  assert.match(results[2], /buyer: 'Ada'/);
  console.log(
    `${archive.filename} passed consumer checks with ${files.size} files, ${archive.size} bytes and ${snippets.length} README examples.`,
  );
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
