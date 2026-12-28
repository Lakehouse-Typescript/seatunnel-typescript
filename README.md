# SeaTunnel TypeScript — Run local data integration jobs

Run SeaTunnel data integration jobs in Node.js. Read files, fetch paginated APIs and sync SQLite tables. Use
HOCON or JSON for a repeatable job, or build a typed pipeline in your application.

This independent TypeScript implementation follows the
[Apache SeaTunnel job model](https://seatunnel.apache.org/docs/3.1.0/introduction/concepts/config/). The
local runner executes in a single Node.js process. The [feature guide](FEATURES.md) describes its connector
coverage, SQL dialect and recovery guarantees.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](FEATURES.md) · [Guide](GUIDE.md) ·
[Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) ·
[Notice](NOTICE)

<a id="run-a-job"></a>

## Quick start

Run the [orders example](examples/orders.conf) from this checkout.

```sh
npm ci
npm run demo
```

The HOCON job and the typed pipeline each produce two paid orders. Raise the minimum to 3,000 cents to keep
just Sam's order.

```sh
node dist/cli.js --config examples/orders.conf -i minimum=3000 --metrics
```

The CLI sends records to standard output and metrics to standard error. Use `--check` to validate a job and
`--explain` to print its execution plan before opening any connections.

## Write a SeaTunnel job

Save this as `sales.conf`. The source emits two orders. The SQL transform keeps the paid order and renames
its customer to `buyer`.

```hocon
env { job.mode = BATCH }
source {
  FakeSource {
    plugin_output = orders
    schema.fields { id = bigint, customer = string, paid = boolean }
    rows = [
      { fields = [101, "Ada", true] }
      { fields = [102, "Sam", false] }
    ]
  }
}
transform {
  Sql {
    plugin_input = orders
    plugin_output = receipts
    query = "SELECT id, customer AS buyer FROM orders WHERE paid"
  }
}
sink {
  Console { plugin_input = receipts }
}
```

Run `node dist/cli.js -c sales.conf` to print `{"id":101,"buyer":"Ada"}`. For file output, use
`LocalFile { path = "receipts.jsonl", data_save_mode = DROP_DATA }` as the sink. Each successful run
replaces the prior result. Relative paths start at the configuration file's directory.

## Use TypeScript

Install the archive produced by `npm pack` in your application, or run the following in the built checkout.

```ts
import { pipeline } from 'seatunnel-typescript';

const receipts = await pipeline([
  { customer: 'Ada', paid: true, cents: 2500 },
  { customer: 'Sam', paid: false, cents: 900 },
])
  .filter((order) => order.paid)
  .map(({ customer, cents }) => ({ buyer: customer, cents }))
  .collect();

console.log(receipts); // [{ buyer: 'Ada', cents: 2500 }]
```

For large inputs, pass an async iterable to `pipeline` and use `.write()` for backpressure. Use `runJob`
with plugin configurations to run the same jobs as the CLI.

```ts
import { runJob } from 'seatunnel-typescript';

const result = await runJob({
  source: { Memory: { rows: [{ customer: 'Ada', total: 25 }] } },
  transform: { FieldMapper: { field_mapper: { customer: 'buyer' } } },
  sink: { Memory: { name: 'buyers' } },
});

console.log(result.outputs.buyers); // [{ buyer: 'Ada' }]
```

## Guides

- [Configuration and variables](docs/config.md) and [execution, plugins and checkpoints](GUIDE.md)
- [CSV, JSON Lines, text and Parquet](docs/files.md)
- [HTTP requests and pagination](docs/http.md) and [SQLite tables and change events](docs/jdbc.md)
- [Row transforms](docs/transforms.md) and [SQL](docs/sql.md)
- [Supported features and local verification](FEATURES.md)
