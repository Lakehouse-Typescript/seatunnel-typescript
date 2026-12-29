import { invalid, SeaTunnelError } from './errors.js';
import { parseSchema } from './schema.js';
import { compilePath } from './transforms/json-path.js';
import type { Options, Source } from './types.js';
import { integer, isRow, nonempty, only, parseJson, stringifyJson } from './values.js';

function fail(message: string): never {
  throw new SeaTunnelError('HTTP', 'Http: ' + message);
}

function strings(input: unknown, label: string) {
  if (input === undefined) return {};
  if (!isRow(input)) invalid(label + ' must be an object');
  return Object.fromEntries(
    Object.entries(input).map(([key, value]) => {
      if (
        !key.trim() ||
        !(
          typeof value === 'string' ||
          typeof value === 'boolean' ||
          (typeof value === 'number' && Number.isFinite(value)) ||
          typeof value === 'bigint'
        )
      ) {
        invalid(label + ' requires nonempty keys and scalar values');
      }
      return [key, String(value)];
    }),
  );
}

function paging(input: unknown) {
  if (input === undefined) return;
  if (!isRow(input)) invalid('pageing must be an object');
  if (input.use_placeholder_replacement !== undefined && input.use_placeholder_replacement !== false)
    invalid('Use key-based paging with use_placeholder_replacement=false');
  const mode = nonempty(input.page_type ?? 'PageNumber', 'page_type').toLowerCase();
  if (mode === 'cursor') {
    only(input, ['page_type', 'cursor_field', 'cursor_response_field', 'use_placeholder_replacement']);
    const field = nonempty(input.cursor_field, 'cursor_field');
    const next = compilePath(nonempty(input.cursor_response_field, 'cursor_response_field'), true);
    return { mode, field, next } as const;
  }
  if (mode !== 'pagenumber') invalid('Expected PageNumber or Cursor for page_type');
  only(input, [
    'page_type',
    'page_field',
    'start_page_number',
    'batch_size',
    'total_page_size',
    'use_placeholder_replacement',
  ]);
  const field = nonempty(input.page_field ?? 'page', 'page_field');
  const start = integer(input.start_page_number ?? 1, 'start_page_number');
  const batch = integer(input.batch_size ?? 100, 'batch_size', 1);
  const end = integer(input.total_page_size ?? 0, 'total_page_size');
  if (end && end < start) invalid('total_page_size must reach start_page_number');
  return { mode, field, start, batch, end } as const;
}

function postBody(body: unknown) {
  try {
    const parsed = typeof body === 'string' ? parseJson(body) : body;
    if (isRow(parsed) || Array.isArray(parsed)) return stringifyJson(parsed);
  } catch {
    // Request bodies may contain private data. Keep parser excerpts out of diagnostics.
  }
  invalid('Http body must be a JSON object or array');
}

interface HttpRequest {
  target: URL;
  init: RequestInit;
}

function requestTemplate(options: Options, field: string | undefined) {
  const url = URL.parse(nonempty(options.url, 'url'));
  if (!url || !['http:', 'https:'].includes(url.protocol) || url.username || url.password)
    invalid('Expected an HTTP(S) URL with credentials supplied separately in headers');
  const method = nonempty(options.method ?? 'GET', 'method').toUpperCase();
  if (method !== 'GET' && method !== 'POST') invalid('Http method must be GET or POST');
  if (method === 'GET' && options.body !== undefined) invalid('Http body requires POST');
  const body = method === 'POST' ? postBody(options.body === undefined ? {} : options.body) : undefined;
  const params = strings(options.params, 'params');
  for (const [key, value] of Object.entries(params)) url.searchParams.set(key, value);
  const headerMap = strings(options.headers, 'headers');
  let headers: Headers;
  try {
    headers = new Headers(headerMap);
  } catch {
    invalid('Invalid Http headers');
  }
  if (body !== undefined && !headers.has('content-type')) headers.set('content-type', 'application/json');
  const force = options.keep_page_param_as_http_param ?? false;
  if (typeof force !== 'boolean' || (force && !field))
    invalid('keep_page_param_as_http_param requires pageing and a boolean value');
  const query = field && (force || url.searchParams.has(field));
  const header = field && Object.keys(headerMap).find((key) => key.toLowerCase() === field.toLowerCase());
  const payload = body === undefined ? undefined : parseJson(body);
  const inBody = field && isRow(payload) && Object.hasOwn(payload, field);
  if (field && !query && !header && !inBody)
    invalid('Set the paging field in params, headers or body, or enable keep_page_param_as_http_param');

  const initial =
    field &&
    (url.searchParams.get(field) ??
      (header && headers.get(header)) ??
      (inBody && isRow(payload) ? payload[field] : undefined));
  const build = (token: string | number | undefined): HttpRequest => {
    const target = new URL(url);
    const requestHeaders = new Headers(headers);
    const init: RequestInit = { method, headers: requestHeaders, redirect: 'manual' };
    if (body !== undefined) init.body = body;
    if (field && token !== undefined) {
      if (query) target.searchParams.set(field, String(token));
      if (header) {
        try {
          requestHeaders.set(header, String(token));
        } catch {
          fail('Invalid header value for paging');
        }
      }
      if (inBody && isRow(payload)) init.body = stringifyJson({ ...payload, [field]: token });
    }
    return { target, init };
  };
  return { build, initial };
}

async function request(
  { target, init }: HttpRequest,
  signal: AbortSignal,
  connect: number,
  timeout: number,
  limit: number,
) {
  signal.throwIfAborted();
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(), timeout);
  const headersTimer = setTimeout(() => deadline.abort(), connect);
  try {
    const response = await fetch(target, { ...init, signal: AbortSignal.any([signal, deadline.signal]) });
    clearTimeout(headersTimer);
    if (!response.ok) {
      await response.body?.cancel();
      fail('HTTP status ' + response.status);
    }
    if (!response.body) return;
    let size = 0;
    let text = '';
    const decoder = new TextDecoder('utf-8', { fatal: true });
    for await (const bytes of response.body) {
      size += bytes.byteLength;
      if (size > limit) fail('Response exceeds max_response_bytes');
      text += decoder.decode(bytes, { stream: true });
    }
    return text + decoder.decode();
  } catch (error) {
    signal.throwIfAborted();
    if (deadline.signal.aborted) fail('HTTP request timed out');
    if (error instanceof SeaTunnelError) throw error;
    fail('Could not read a UTF-8 HTTP response');
  } finally {
    clearTimeout(timer);
    clearTimeout(headersTimer);
  }
}

export function httpSource(options: Options): Source {
  only(options, [
    'url',
    'method',
    'headers',
    'params',
    'body',
    'format',
    'content_field',
    'schema',
    'schema.fields',
    'pageing',
    'keep_page_param_as_http_param',
    'connect_timeout_ms',
    'socket_timeout_ms',
    'max_response_bytes',
    'max_pages',
  ]);
  const format = nonempty(options.format ?? 'text', 'format').toLowerCase();
  if (format !== 'json' && format !== 'text') invalid('Http format must be json or text');
  if (options.schema !== undefined && options['schema.fields'] !== undefined)
    invalid('Choose schema or schema.fields');
  const schemaValue =
    options['schema.fields'] !== undefined ? { fields: options['schema.fields'] } : options.schema;
  const schema = schemaValue === undefined ? undefined : parseSchema(schemaValue);
  const select =
    options.content_field === undefined
      ? undefined
      : compilePath(nonempty(options.content_field, 'content_field'));
  const page = paging(options.pageing);
  if (format === 'text' && (select || schema || page))
    invalid('Http schema, content_field and pageing require format=json');
  const { build, initial } = requestTemplate(options, page?.field);
  const connect = integer(options.connect_timeout_ms ?? 12000, 'connect_timeout_ms', 1, 2147483647);
  const timeout = integer(options.socket_timeout_ms ?? 60000, 'socket_timeout_ms', 1, 2147483647);
  const limit = integer(options.max_response_bytes ?? 16 * 1024 * 1024, 'max_response_bytes', 1);
  const maxPages = integer(options.max_pages ?? 10000, 'max_pages', 1);
  return async function* ({ signal }) {
    let token = page?.start ?? (typeof initial === 'string' ? initial : undefined);
    const seen = new Set<string>();
    if (typeof token === 'string') seen.add(token);
    for (let count = 0; count < maxPages; count++) {
      const text = await request(build(token), signal, connect, timeout, limit);
      if (text === undefined) return;
      if (format === 'text') {
        yield { content: text };
        return;
      }
      let data: unknown;
      let content: unknown;
      try {
        data = parseJson(text);
        content = select ? select(data) : data;
      } catch (error) {
        if (error instanceof SeaTunnelError && error.code === 'ROW') fail(error.message);
        fail('Expected valid JSON matching content_field');
      }
      // Capture the cursor before a downstream transform can mutate the selected row.
      const next = page?.next?.(data);
      const rows = Array.isArray(content) ? content : [content];
      for (const row of rows) {
        signal.throwIfAborted();
        if (!isRow(row)) fail('Expected a JSON object or array of objects');
        yield schema ? schema.convert(row) : row;
      }
      if (!page) return;
      if (page.mode === 'cursor') {
        if (next == null || next === '' || next === token) return;
        if (typeof next !== 'string' || next.length > 8192)
          fail('Expected a string cursor of at most 8192 characters');
        if (seen.has(next)) fail('Cursor cycle detected');
        seen.add(next);
        token = next;
      } else {
        const current = page.start + count;
        if (page.end ? current >= page.end : rows.length < page.batch) return;
        if (!Number.isSafeInteger(current + 1)) fail('Page number exceeds the safe integer range');
        token = current + 1;
      }
    }
    fail('Pagination exceeded max_pages');
  };
}
