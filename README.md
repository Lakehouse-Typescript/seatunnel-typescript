# SeaTunnel TypeScript - Local data pipelines for files, HTTP APIs and SQLite

Write a SeaTunnel job in HOCON or JSON, or build a typed pipeline in your application.
Run the entire job in a single Node.js process.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) ·
[Features](https://github.com/Lakehouse-Typescript/seatunnel-typescript/blob/main/FEATURES.md) ·
[Guide](GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) ·
[Apache 2.0](LICENSE) · [Notice](NOTICE)

<a id="run-a-job"></a>

## Quick start

From the repository root, run the [orders example](examples/orders.conf) to compare a HOCON job with a
TypeScript pipeline.

```sh
npm ci
npm run demo
```

Both return two paid orders. Raise the minimum to 3,000 cents and only Sam’s order qualifies.

```sh
node dist/cli.js --config examples/orders.conf -i minimum=3000 --metrics
```

The CLI prints `{"id":103,"customer":"SAM","cents":3100}` to standard output and sends metrics to standard
error.

Use `--check` to validate a job and `--explain` to print its execution plan before opening any connections.

## Write a SeaTunnel job

Save this as `sales.conf`. Of the two sample orders, Ada’s is paid. The SQL query selects her order and
gives the `customer` column a new name, `buyer`.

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

Run `node dist/cli.js -c sales.conf`. The result is `{"id":101,"buyer":"Ada"}`.

To save the result next to `sales.conf`, replace the console sink with
`LocalFile { path = "receipts.jsonl", data_save_mode = DROP_DATA }`. Each successful run replaces the
previous file. Relative paths start in the configuration file’s directory.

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

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `seatunnel-ts`.

Run `node dist/cli.js --explain --config examples/orders.conf -i minimum=3000` to inspect the execution plan. Use `--check` to validate the same job before writing any rows.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `seatunnel-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `seatunnel-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/seatunnel-ts" --version
```

## Guides

This independent TypeScript implementation follows the
[Apache SeaTunnel job model](https://seatunnel.apache.org/docs/3.1.0/introduction/concepts/config/). See the
[feature guide](FEATURES.md) for connectors, SQL syntax and recovery guarantees.

- [Configuration and variables](docs/config.md) and [execution, plugins and checkpoints](GUIDE.md)
- [CSV, JSON Lines, text, Arrow IPC and Parquet](docs/files.md)
- [HTTP requests and pagination](docs/http.md) and [SQLite tables and change events](docs/jdbc.md)
- [Airbyte checkpoints and replay into SQLite](docs/airbyte.md)
- [Debezium row events, snapshots and keyed deletes](docs/debezium.md)
- [Row transforms](docs/transforms.md) and [SQL](docs/sql.md)
- [Supported features and local verification](FEATURES.md)
