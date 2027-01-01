# Read an HTTP API

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use the `Http` source for a single request or a sequence of pages. This job reads an API whose response
looks like `{"items":[{"id":1,"name":"Ada"}],"paging":{"next":"abc"}}`. Supply the API URL in the `endpoint`
variable.

```hocon
source {
  Http {
    url = "${endpoint}"
    method = GET
    format = json
    params { size = 100 }
    headers { Accept = "application/json" }
    content_field = "$.items"
    schema { fields { id = bigint, name = string } }
    keep_page_param_as_http_param = true
    pageing {
      page_type = Cursor
      cursor_field = after
      cursor_response_field = "$.paging.next"
    }
  }
}
sink { Console {} }
```

The first request sends `?size=100`. The next adds `&after=abc`. Each item becomes a separate row. The
reader requests the next page after the current page's rows reach their consumers.

## Choose a response format

- `format = text` is the default. It emits the UTF-8 response as a single `content` field.
- `format = json` reads a JSON object as one row or an array of objects as several rows. Use `content_field`
  to select a nested object or array with a [JSON path](transforms.md). Supply `schema` or `schema.fields`
  to select and convert columns. Omit the schema to preserve the original fields, including large integer
  IDs. The reader checks that each object has distinct field names across the full page before emitting the
  first row. Separate objects can use the same names.
- HTTP 204 and 205 finish the source with zero additional rows.

## Send a request

Use an HTTP or HTTPS `url` with optional `headers` and `params` maps. Both GET and POST send `params` in the
query string. A POST request accepts a JSON object, array, or JSON-encoded string in `body`. The default
POST body is `{}` and the default content type is `application/json`.

## Read multiple pages

The spelling `pageing` follows the
[Apache SeaTunnel Http connector](https://seatunnel.apache.org/docs/3.1.0/connectors/source/Http/). Select a
key in `params`, `headers` or the top level of a JSON request body. To add a new query parameter, set
`keep_page_param_as_http_param = true`.

- `Cursor` reads `cursor_response_field` from the full response, then sends the token under `cursor_field`.
  A missing, empty or unchanged token ends the sequence. Use string tokens of up to 8,192 characters.
- `PageNumber` starts at `start_page_number` (default 1) and increments `page_field` (default `page`). Set
  `total_page_size` to the final page number, inclusive. Its default of 0 stops on a page with fewer than
  `batch_size` rows (default 100). Set the API's own size parameter to match `batch_size`.

For example, these options request pages 2, 3 and 4 from a search endpoint.

```hocon
method = POST
format = json
body = """{"page":2,"size":50,"active":true}"""
pageing {
  page_type = PageNumber
  start_page_number = 2
  total_page_size = 4
}
```

## Bound each run

`connect_timeout_ms` allows 12,000 ms for headers. `socket_timeout_ms` allows 60,000 ms for the whole
request, including the body. Supply a job abort signal for cancellation. Use the final endpoint URL. The
connector accepts successful HTTP statuses and reports redirects and other statuses as `HTTP` errors.

The local options `max_response_bytes` (16 MiB per decoded page) and `max_pages` (10,000 requests per run)
bound the work. Exceeding a limit or detecting a cursor cycle raises an `HTTP` error. The connector makes
one request per page, using key-based pagination and keeping one response in memory at a time.
