import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { sql } from '../dist/sql.js';
import { transforms } from '../dist/transforms.js';

const steps = [
  [
    'Sql',
    {
      query: "SELECT id, CONCAT(name, name) AS doubled, CONCAT('X', name, 'Y') AS decorated FROM contacts",
    },
  ],
  [
    'Sql',
    { query: 'SELECT id, SUBSTRING(name, 1, 2) AS initial, SUBSTRING(name, -2) AS ending FROM contacts' },
  ],
  ['Sql', { query: 'SELECT id, LENGTH(name) AS len, CHAR_LENGTH(name) AS chars FROM contacts' }],
  ['Sql', { query: 'SELECT id, id / 2 AS half, (id - 4) / 3 AS signed FROM contacts' }],
  ['Sql', { query: "SELECT id, CASE WHEN id > 3 THEN 'new' ELSE 'old' END AS bucket FROM contacts" }],
  ['Sql', { query: "SELECT id, COALESCE(name, 'unknown') AS label FROM contacts" }],
  ['Sql', { query: "SELECT id, REPLACE(name, ' ', '-') AS slug FROM contacts" }],
  ['Sql', { query: "SELECT id, id * 2 + 1 AS calc FROM contacts WHERE name LIKE '% %'" }],
  ['Sql', { query: 'SELECT id, CAST(id AS STRING) AS str FROM contacts' }],
  ['Sql', { query: 'SELECT * FROM contacts WHERE id = 1 OR name IS NULL' }],
  ['Sql', { query: 'SELECT id, ABS(id-4) AS distance FROM contacts' }],
  ['Sql', { query: 'SELECT id, LOWER(TRIM(name)) AS label FROM contacts WHERE id >= 2 AND id <= 7' }],
  ['FilterRowKind', { exclude_kinds: ['UPDATE_BEFORE', 'DELETE'] }],
  ['Split', { split_field: 'name', separator: ' +', output_fields: ['one', 'two', 'three'] }],
  [
    'FieldRename',
    {
      convert_case: 'UPPER',
      suffix: '_x',
      replacements_with_regex: [{ replace_from: 'a', replace_to: 'oo' }],
    },
  ],
  ['Replace', { replace_fields: ['name', 'data'], pattern: '[aeiou]', replacement: '_', is_regex: true }],
  [
    'DataValidator',
    {
      row_error_handle_way: 'SKIP',
      field_rules: [{ field_name: 'id', rule_type: 'RANGE', min_value: 3, max_value: 7 }],
    },
  ],
  ['Sql', { query: 'SELECT id, UPPER(name) AS label FROM contacts WHERE id >= 3' }],
  ['Sql', { query: 'SELECT id + 1 AS next_id, name FROM contacts WHERE name IS NOT NULL' }],
  ['Copy', { fields: { backup: 'name' } }],
  ['FieldMapper', { field_mapper: { name: 'customer', id: 'key' } }],
  [
    'FieldRename',
    { convert_case: 'UPPER', prefix: 'src_', specific: [{ field_name: 'id', target_name: 'key' }] },
  ],
  ['Filter', { include_fields: ['name', 'id'] }],
  ['Filter', { exclude_fields: ['id'] }],
  ['Replace', { replace_fields: ['name'], pattern: ' ', replacement: '_' }],
  [
    'Replace',
    {
      replace_fields: ['name'],
      pattern: '([A-Z])',
      replacement: '<$1>',
      is_regex: true,
      replace_first: true,
    },
  ],
  ['Split', { split_field: 'name', separator: ' ', output_fields: ['first', 'last'] }],
  [
    'RegexExtract',
    {
      source_field: 'name',
      regex_pattern: '([^ ]+) (.+)',
      output_fields: ['given', 'family'],
      default_values: ['?', '?'],
    },
  ],
  ['FilterRowKind', { include_kinds: ['INSERT', 'UPDATE_AFTER'] }],
  ['RowKindExtractor', {}],
  ['RowKindExtractor', { transform_type: 'FULL', custom_field_name: 'op' }],
  [
    'JsonPath',
    { columns: [{ src_field: 'data', dest_field: 'score', dest_type: 'int', path: '$.metrics.score' }] },
  ],
  [
    'DataValidator',
    { field_rules: [{ field_name: 'id', rule_type: 'RANGE', min_value: 1, max_value: 100 }] },
  ],
].map(([name, options]) => ({ name, options }));

const rows = [
  'Sam van Dijk',
  'Zoë Lee',
  'Ana',
  '',
  null,
  '李 娜',
  ' A ',
  'B  C',
  'Renée Du Pré',
  '🌿 id',
].map((name, i) => ({
  kind: ['INSERT', 'UPDATE_BEFORE', 'UPDATE_AFTER', 'DELETE'][i % 4],
  values: [i + 1, name, JSON.stringify({ metrics: { score: i * 3 } })],
}));

const cwd = fileURLToPath(new URL('.', import.meta.url));
execFileSync(
  'mvn',
  [
    '-q',
    '-B',
    'org.apache.maven.plugins:maven-dependency-plugin:3.9.0:build-classpath',
    '-Dmdep.outputFile=target/classpath.txt',
  ],
  { cwd, stdio: 'inherit', timeout: 180_000 },
);
const classpath = readFileSync(new URL('target/classpath.txt', import.meta.url), 'utf8').trim();
const trace = execFileSync('java', ['-cp', classpath, 'Reference.java'], {
  cwd,
  input: JSON.stringify({ steps, rows }),
  encoding: 'utf8',
  timeout: 90_000,
});
const expected = trace
  .split(/\r?\n/)
  .filter((line) => line.startsWith('TRACE '))
  .map((line) => JSON.parse(line.slice(6)));
assert.equal(expected.length, steps.length);
for (const [index, { name, options }] of steps.entries()) {
  const transform = name === 'Sql' ? sql(options, ['contacts']) : transforms[name](options);
  const actual = [];
  for (const {
    kind,
    values: [id, label, data],
  } of rows) {
    const context = { kind };
    const row = await transform({ id, name: label, data }, context);
    actual.push(row === null ? null : [context.kind, Object.keys(row), Object.values(row)]);
  }
  assert.deepEqual(actual, expected[index], JSON.stringify({ name, options }));
}
console.log(
  `Matched ${steps.length * rows.length} row results across ${new Set(steps.map((step) => step.name)).size} Apache SeaTunnel transforms.`,
);
