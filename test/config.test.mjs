import assert from 'node:assert/strict';
import { test } from 'node:test';
import { normalizeConfig, parseConfig } from '../dist/config.js';
import { SeaTunnelError } from '../dist/errors.js';

const minimal = { source: [{ plugin_name: 'FakeSource' }], sink: [{ plugin_name: 'Console' }] };
const job = 'source { FakeSource {} } sink { Console {} }';

function rejectsConfig(run, message) {
  assert.throws(run, (error) => {
    assert.ok(error instanceof SeaTunnelError);
    assert.equal(error.code, 'CONFIG');
    if (message) assert.match(error.message, message);
    return true;
  });
}

test('HOCON and canonical JSON describe the same job', () => {
  const config = parseConfig(`\uFEFF# Example
    env { job.mode = "BATCH", parallelism = 1 }
    source {
      FakeSource {
        plugin_output = users
        row.num = 10 // preserve dotted keys
        schema = { fields { id = int, name = "string" } }
      }
    }
    transform { Filter {
      plugin_input = users
      plugin_output = ids
      include_fields = [id,]
    }}
    sink {
      Console { plugin_input = ids }
      Console { plugin_input = users }
    }
  `);
  const expected = {
    env: { 'job.mode': 'BATCH', parallelism: 1 },
    source: [
      {
        plugin_name: 'FakeSource',
        plugin_output: 'users',
        'row.num': 10,
        schema: { fields: { id: 'int', name: 'string' } },
      },
    ],
    transform: [
      { plugin_name: 'Filter', plugin_input: 'users', plugin_output: 'ids', include_fields: ['id'] },
    ],
    sink: [
      { plugin_name: 'Console', plugin_input: 'ids' },
      { plugin_name: 'Console', plugin_input: 'users' },
    ],
  };
  assert.deepEqual(config, expected);
  assert.deepEqual(parseConfig(JSON.stringify(expected), { format: 'json' }), expected);
  assert.deepEqual(parseConfig(JSON.stringify(expected)), expected);
});

test('ordered plugin declarations retain interleaved duplicates and list inputs', () => {
  const config = parseConfig(`{
    source {
      FakeSource { plugin_output = left }
      Memory { plugin_output = middle }
      FakeSource { plugin_output = right }
    }
    transform {}
    sink { Console { plugin_input = [left
      middle
      right] } }
  }`);
  assert.deepEqual(
    config.source.map((item) => item.plugin_output),
    ['left', 'middle', 'right'],
  );
  assert.deepEqual(config.transform, []);
  assert.deepEqual(config.sink[0].plugin_input, ['left', 'middle', 'right']);
});

test('normalize maps and legacy keys without changing the caller’s object', () => {
  const config = {
    source: { FakeSource: { result_table_name: 'initial' } },
    transform: [{ plugin_name: 'Sql', source_table_name: 'initial', result_table_name: 'final' }],
    sink: { Console: { source_table_name: ['initial', 'final'] } },
  };
  const expected = {
    source: [{ plugin_name: 'FakeSource', plugin_output: 'initial' }],
    transform: [{ plugin_name: 'Sql', plugin_input: 'initial', plugin_output: 'final' }],
    sink: [{ plugin_name: 'Console', plugin_input: ['initial', 'final'] }],
  };
  const original = structuredClone(config);
  const normalized = normalizeConfig(config);
  assert.deepEqual(normalized, expected);
  assert.deepEqual(normalizeConfig(normalized), expected);
  assert.deepEqual(parseConfig(JSON.stringify(config), { format: 'json' }), expected);
  normalized.sink[0].plugin_input.pop();
  assert.deepEqual(config, original);
  assert.deepEqual(parseConfig(job), minimal);
});

test('escaped and triple-quoted strings keep comment markers, line breaks and quotes', () => {
  const query = 'SELECT "id", \'#literal\'\nFROM "users" // note';
  const config = parseConfig(`
    env { job.name = "a\\tb\\"c\\\\d" }
    source { FakeSource { path = "https://example.org/#d" } }
    transform { Sql { query = """${query}""" } }
    sink { Console {} }
  `);
  assert.equal(config.env['job.name'], 'a\tb"c\\d');
  assert.equal(config.source[0].path, 'https://example.org/#d');
  assert.equal(config.transform[0].query, query);
});

test('HOCON placeholders work both in strings and as typed whole values', () => {
  const config = parseConfig(
    `
    env { job.mode = \${mode:BATCH} job.name = "\${name} \${name} #\${empty:}" }
    source { FakeSource {
      row.num = \${count:5}
      ratio = \${ratio:-0.25}
      enabled = \${enabled:true}
      path = \${name}/input
      numeric_text = "\${count:5}"
      url = "\${url:https://example.com:8443/path}"
      fields = \${list}
      extra = \${extra}
      query = """SELECT '\${name}'"""
    }}
    sink { Console {} }
  `,
    {
      variables: {
        name: '$&=a # b',
        count: '17',
        list: '["one", "two"]',
        extra: '{"id":9007199254740993}',
      },
    },
  );
  assert.deepEqual(config.env, { 'job.mode': 'BATCH', 'job.name': '$&=a # b $&=a # b #' });
  assert.deepEqual(config.source[0], {
    plugin_name: 'FakeSource',
    'row.num': 17,
    ratio: -0.25,
    enabled: true,
    path: '$&=a # b/input',
    numeric_text: '17',
    url: 'https://example.com:8443/path',
    fields: ['one', 'two'],
    extra: { id: 9007199254740993n },
    query: "SELECT '$&=a # b'",
  });
});

test('variables come only from explicit own keys and expand once', () => {
  const config = 'env { job.name = "${name}" } ' + job;
  const options = { variables: { name: '${example}' } };
  assert.equal(parseConfig(config, options).env['job.name'], '${example}');
  const json = JSON.stringify({ ...minimal, env: { 'job.name': '${name}' } });
  assert.equal(parseConfig(json, { ...options, format: 'json' }).env['job.name'], '${name}');
  for (const key of ['HOME', 'toString', '__proto__', 'name']) {
    rejectsConfig(
      () =>
        parseConfig(config.replace('name}', key + '}'), {
          variables: Object.create({ name: 'inherited' }),
        }),
      /Missing variable/,
    );
  }
  rejectsConfig(() => parseConfig(config, { variables: { name: 0 } }), /string/);
  rejectsConfig(
    () => parseConfig('env { items = ${items} } ' + job, { variables: { items: '[invalid]' } }),
    /JSON/,
  );
});

test('integer tokens are lossless in HOCON and strict JSON', () => {
  const text =
    '{"source":[{"plugin_name":"Memory","rows":[{"a":9007199254740991,"b":9007199254740993,"c":-9223372036854775808,"d":null,"e":-4.2E+3,"f":false}]}],"sink":[{"plugin_name":"Console"}]}';
  for (const format of ['hocon', 'json']) {
    assert.deepEqual(parseConfig(text, { format }).source[0].rows, [
      {
        a: Number.MAX_SAFE_INTEGER,
        b: 9007199254740993n,
        c: -9223372036854775808n,
        d: null,
        e: -4200,
        f: false,
      },
    ]);
  }
});

test('path expressions preserve dotted option names and arbitrary field keys', () => {
  const config = parseConfig(`source { FakeSource {
      schema->fields->customer.id = string
      "schema->fields->^tbl_.*$" = bigint
      schema->fields->__proto__ = string
      schema->fields->constructor = int
      schema->fields->toString = boolean
    } }
    sink { Console {} }`);
  const fields = config.source[0].schema.fields;
  assert.equal(Object.getPrototypeOf(fields), Object.prototype);
  assert.deepEqual(fields, {
    'customer.id': 'string',
    '^tbl_.*$': 'bigint',
    ['__proto__']: 'string',
    constructor: 'int',
    toString: 'boolean',
  });
});

test('malformed jobs fail validation before reaching a connector', () => {
  for (const input of [
    undefined,
    null,
    {},
    [],
    new Date(),
    { ...minimal, other: {} },
    { ...minimal, env: [] },
    { ...minimal, source: [] },
    { ...minimal, sink: {} },
    { ...minimal, transform: null },
    { ...minimal, source: [null] },
    { ...minimal, source: [{ plugin_name: ' ' }] },
    { ...minimal, source: { FakeSource: { plugin_name: 'LocalFile' } } },
    { ...minimal, sink: new Array(1) },
    { ...minimal, sink: ['Console'] },
    { ...minimal, source: { FakeSource: { plugin_input: 'in' } } },
    { ...minimal, sink: { Console: { plugin_output: 'out' } } },
    { ...minimal, sink: { Console: { plugin_input: 'x', source_table_name: 'x' } } },
    { ...minimal, transform: { Filter: { plugin_output: ['out'] } } },
    ...[[], ['x', ''], [99], true, undefined, ' ', new Array(1)].map((plugin_input) => ({
      ...minimal,
      sink: { Console: { plugin_input } },
    })),
  ]) {
    rejectsConfig(() => normalizeConfig(input));
  }
});

test('syntax errors include location and omit the source line', () => {
  rejectsConfig(() => parseConfig('env {\r\n  job.name = "secret\r\n}'), /line 2, column 14/);
  for (const broken of [
    'env { ',
    'env { job.name = """foo }',
    'env { x = "bad\\q" }',
    'env { x = 1e999 }',
    'env { x = ${missing }',
    'env { name = "${}" }',
    'env { name = "${bad" }',
    'env { x = [1 2] }',
    'env { x = [1,,2] }',
    'env { x = 1 x = 2 }',
    'env { x = 1"abc" = 3 }',
    'include "unexpected.conf"',
    'env { a = ${unterminated',
    'env { ' + 'a { '.repeat(130) + '}'.repeat(131),
  ]) {
    rejectsConfig(() => parseConfig(broken + ' ' + job), /line \d+, column \d+/);
  }
  rejectsConfig(() => parseConfig(1), /string/);
  rejectsConfig(() => parseConfig(job, { format: 'xml' }), /format/);
});

test('strict JSON rejects HOCON syntax, duplicate keys and trailing text', () => {
  const source = '"source":[{"plugin_name":"FakeSource"}]';
  const sink = '"sink":[{"plugin_name":"Console"}]';
  for (const text of [
    job,
    `{${source}, ${sink},}`,
    `{${source}, ${source}, ${sink}}`,
    `{${source} ${sink}}`,
    `{${source}, ${sink}, env:{}}`,
    `{${source}, ${sink}, "env" = {}}`,
    `{${source}, ${sink}, "env":{"x":NaN}}`,
    `{${source}, ${sink}} // comment`,
    `{${source}, ${sink}} {}`,
  ])
    rejectsConfig(() => parseConfig(text, { format: 'json' }), /line \d+, column \d+/);
});
