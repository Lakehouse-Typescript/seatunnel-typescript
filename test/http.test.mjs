import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { parseConfig, planJob, runJob } from '../dist/index.js';
import { httpSource } from '../dist/http.js';

async function server(t, handler) {
  const http = createServer(handler);
  http.listen(0, '127.0.0.1');
  await once(http, 'listening');
  t.after(() => {
    http.close();
    http.closeAllConnections();
  });
  return 'http://127.0.0.1:' + http.address().port + '/items';
}

async function collect(options, signal = new AbortController().signal) {
  return Array.fromAsync(httpSource(options)({ signal }));
}

test('a HOCON job plans offline and delivers paginated HTTP rows into a typed pipeline', async (t) => {
  let calls = 0;
  const endpoint = await server(t, (_req, res) => {
    calls++;
    res.end(JSON.stringify({ items: [{ id: String(calls), name: 'item ' + calls }] }));
  });
  const job = parseConfig(
    `
    source {
      Http {
        url = "\${endpoint}"
        format = json
        plugin_output = products
        content_field = "$.items"
        schema.fields { id = int, name = string }
        params { page = 1 }
        pageing { total_page_size = 2 }
      }
    }
    transform { FieldMapper { plugin_input = products field_mapper { id = product_id } } }
    sink { Memory { name = ids } }
  `,
    { variables: { endpoint } },
  );
  assert.deepEqual(
    planJob(job).stages.map((stage) => stage.plugin),
    ['Http', 'FieldMapper', 'Memory'],
  );
  assert.equal(calls, 0);
  const result = await runJob(job);
  assert.equal(calls, 2);
  assert.equal(result.rowsRead, 2);
  assert.equal(result.rowsWritten, 2);
  assert.deepEqual(result.outputs.ids, [{ product_id: 1 }, { product_id: 2 }]);
});

test('Http GET reads a nested array, converts schema types and preserves query parameters', async (t) => {
  let request;
  const url = await server(t, (req, res) => {
    request = req;
    res.end('{"data":{"items":[{"id":"1","sku":"å","extra":false},{"id":2,"sku":"山"}]}}');
  });
  const rows = await collect({
    url: url + '?lang=en&size=0',
    params: { q: 'a b&c', size: 2 },
    headers: { 'X-Trace': 'trace1' },
    format: 'JSON',
    content_field: '$.data.items.*',
    schema: { fields: { id: 'int', sku: 'string' } },
  });
  assert.deepEqual(rows, [
    { id: 1, sku: 'å' },
    { id: 2, sku: '山' },
  ]);
  assert.equal(request.method, 'GET');
  assert.equal(request.url, '/items?lang=en&size=2&q=a+b%26c');
  assert.equal(request.headers['x-trace'], 'trace1');
});

test('Http returns one text row by default and preserves JSON integers when requested', async (t) => {
  const text = '{"id":9223372036854775807, "name": "東京"}\n';
  const url = await server(t, (_req, res) => {
    const encoded = Buffer.from(text);
    const split = encoded.indexOf('東') + 1;
    res.write(encoded.subarray(0, split));
    setImmediate(() => res.end(encoded.subarray(split)));
  });
  assert.deepEqual(await collect({ url }), [{ content: text }]);
  assert.deepEqual(await collect({ url, format: 'json' }), [{ id: 9223372036854775807n, name: '東京' }]);
});

test('Http POST uses JSON and replaces page keys in request headers, params and body', async (t) => {
  const sent = [];
  const url = await server(t, async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    sent.push([req.method, req.url, req.headers['content-type'], req.headers.page, body]);
    res.end(JSON.stringify({ page: Number(req.headers.page) }));
  });
  const options = {
    url,
    method: 'post',
    headers: { Page: '0' },
    params: { tenant: 'north', page: 0 },
    body: '{"page":0,"min":9007199254740993}',
    format: 'json',
    pageing: { start_page_number: 3, total_page_size: 4 },
  };
  const before = structuredClone(options);
  assert.deepEqual(await collect(options), [{ page: 3 }, { page: 4 }]);
  assert.deepEqual(options, before);
  assert.deepEqual(
    sent,
    [3, 4].map((page) => [
      'POST',
      '/items?tenant=north&page=' + page,
      'application/json',
      String(page),
      '{"page":' + page + ',"min":9007199254740993}',
    ]),
  );
  await collect({ url, method: 'POST' });
  assert.equal(sent.at(-1)[4], '{}');
});

test('Http page number requests are lazy and end at a short page', async (t) => {
  const requests = [];
  const url = await server(t, (req, res) => {
    requests.push(req.url);
    res.end(requests.length === 1 ? '[{"id":1},{"id":2}]' : '[{"id":3}]');
  });
  const source = httpSource({
    url,
    format: 'json',
    keep_page_param_as_http_param: true,
    pageing: { page_field: 'offsetPage', start_page_number: 0, batch_size: 2 },
  });
  const stream = source({ signal: new AbortController().signal });
  assert.deepEqual(requests, []);
  assert.deepEqual((await stream.next()).value, { id: 1 });
  assert.deepEqual(requests, ['/items?offsetPage=0']);
  assert.deepEqual(await Array.fromAsync(stream), [{ id: 2 }, { id: 3 }]);
  assert.deepEqual(requests, ['/items?offsetPage=0', '/items?offsetPage=1']);
});

const cursor = {
  format: 'json',
  content_field: '$.items',
  keep_page_param_as_http_param: true,
  pageing: { page_type: 'Cursor', cursor_field: 'after', cursor_response_field: '$.paging.next' },
};

test('Http checks the entire page for duplicate fields before delivering its first row', async (t) => {
  const pages = [
    '{"items":[{"id":1},{"id":2,"\\u0069d":3}],"paging":{"next":"private"}}',
    '{"items":[{"id":1}],"paging":{"next":"private","next":null}}',
  ];
  const requests = [];
  const url = await server(t, (req, res) => {
    requests.push(req.url);
    res.end(pages.shift());
  });
  for (let i = 0; i < 2; i++) {
    const stream = httpSource({ ...cursor, url })({ signal: new AbortController().signal });
    await assert.rejects(stream.next(), { code: 'HTTP', message: 'Http: Duplicate JSON field' });
  }
  assert.deepEqual(requests, ['/items', '/items']);
});

test('Http cursor paging encodes tokens and stops on a missing or unchanged cursor', async (t) => {
  const requests = [];
  const url = await server(t, (req, res) => {
    requests.push(req.url);
    res.end(
      JSON.stringify({
        items: [{ id: requests.length }],
        paging: requests.length === 2 ? {} : { next: 'a&b=c' },
      }),
    );
  });
  assert.deepEqual(await collect({ ...cursor, url }), [{ id: 1 }, { id: 2 }]);
  assert.deepEqual(requests, ['/items', '/items?after=a%26b%3Dc']);
  assert.deepEqual(await collect({ ...cursor, url, params: { after: 'a&b=c' } }), [{ id: 3 }]);
});

test('Http stops a cursor cycle and an API returning full pages forever', async (t) => {
  let calls = 0;
  const url = await server(t, (_req, res) => {
    calls++;
    res.end(JSON.stringify({ items: [{ id: calls }], paging: { next: calls % 2 ? 'a' : 'b' } }));
  });
  await assert.rejects(collect({ ...cursor, url }), { code: 'HTTP', message: /cycle/ });
  assert.equal(calls, 3);
  await assert.rejects(collect({ ...cursor, url, pageing: { batch_size: 1 }, max_pages: 2 }), {
    code: 'HTTP',
    message: /max_pages/,
  });
  assert.equal(calls, 5);
});

test('Http checks cursors before using them in a header', async (t) => {
  const url = await server(t, (_req, res) => {
    res.end(JSON.stringify({ items: [], paging: { next: 'bad\nheader' } }));
  });
  await assert.rejects(
    collect({ ...cursor, url, headers: { after: 'start' }, keep_page_param_as_http_param: false }),
    {
      code: 'HTTP',
      message: /header value/,
    },
  );
});

test('Http enforces the decoded byte limit, requires object rows and treats 204 as empty', async (t) => {
  const results = ['[{"name":"été"}]', '[42]', '{bad', '{"missing":true}', Buffer.from([255])];
  const url = await server(t, (_req, res) => {
    if (!results.length) res.statusCode = 204;
    res.end(results.shift());
  });
  await assert.rejects(collect({ url, format: 'json', max_response_bytes: 16 }), {
    code: 'HTTP',
    message: /max_response_bytes/,
  });
  await assert.rejects(collect({ url, format: 'json' }), { code: 'HTTP', message: /array of objects/ });
  await assert.rejects(collect({ url, format: 'json' }), { code: 'HTTP', message: /valid JSON/ });
  await assert.rejects(collect({ url, format: 'json', content_field: '$.items' }), {
    code: 'HTTP',
    message: /content_field/,
  });
  await assert.rejects(collect({ url }), { code: 'HTTP', message: /UTF-8/ });
  assert.deepEqual(await collect({ url, format: 'json' }), []);
});

test('Http reports only the status on an unsuccessful response and does not follow a redirect', async (t) => {
  const calls = [];
  const url = await server(t, (req, res) => {
    calls.push(req.url);
    res.writeHead(calls.length === 1 ? 302 : 503, { Location: '/elsewhere' });
    res.end('sensitive response data');
  });
  for (const status of [302, 503]) {
    await assert.rejects(
      collect({ url, params: { q: 'private' }, headers: { Authorization: 'private' } }),
      {
        code: 'HTTP',
        message: 'Http: HTTP status ' + status,
      },
    );
  }
  assert.deepEqual(calls, ['/items?q=private', '/items?q=private']);
});

test('Http can time out before headers and while reading the response body', async (t) => {
  const url = await server(t, (req, res) => {
    if (req.url.includes('body')) res.write('partial');
  });
  await assert.rejects(collect({ url, connect_timeout_ms: 60 }), { code: 'HTTP', message: /timed out/ });
  await assert.rejects(collect({ url: url + '?body', socket_timeout_ms: 60 }), {
    code: 'HTTP',
    message: /timed out/,
  });
});

test('Http preserves cancellation while reading a response and before a request', async (t) => {
  const controller = new AbortController();
  const reason = new Error('cancel transfer');
  let calls = 0;
  const url = await server(t, (_req, res) => {
    calls++;
    res.write('partial');
    setImmediate(() => controller.abort(reason));
  });
  await assert.rejects(collect({ url }, controller.signal), (error) => error === reason);
  await assert.rejects(collect({ url }, controller.signal), (error) => error === reason);
  assert.equal(calls, 1);
});

test('Http validates all request options before opening the source', () => {
  const options = { url: 'http://127.0.0.1/items', format: 'json' };
  for (const invalid of [
    { url: 'wrong' },
    { url: 'file:///input' },
    { url: 'https://a:b@example.com/' },
    { method: 'DELETE' },
    { headers: { 'bad header': 'a' } },
    { params: { page: [] } },
    { headers: [] },
    { format: 'xml' },
    { body: '{}' },
    { method: 'POST', body: 'bad' },
    { method: 'POST', body: null },
    { pageing: false },
    { pageing: { page_type: 'Other' } },
    { pageing: { page_type: 'Cursor' } },
    { pageing: { batch_size: 0 } },
    { pageing: { start_page_number: 4, total_page_size: 2 } },
    { pageing: {} },
    { keep_page_param_as_http_param: true },
    { pageing: { use_placeholder_replacement: true } },
    { format: 'text', content_field: '$.items' },
    { schema: { fields: { id: 'int' } }, 'schema.fields': { id: 'int' } },
    { socket_timeout_ms: 0 },
    { connect_timeout_ms: 2 ** 31 },
    { max_pages: 0 },
    { max_response_bytes: -1 },
  ])
    assert.throws(() => httpSource({ ...options, ...invalid }), { code: 'CONFIG' });
});
