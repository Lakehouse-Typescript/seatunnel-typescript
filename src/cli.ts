#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { dirname, extname, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { parseConfig } from './config.js';
import { runJob } from './engine.js';
import { invalid, SeaTunnelError } from './errors.js';
import { planJob } from './plan.js';
import { stringifyJson } from './values.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'seatunnel-typescript' ? invokedName : 'seatunnel-ts';

const help = `Run a local SeaTunnel job

Usage:
  ${cliName} --config job.conf [-i key=value] [--metrics]
  ${cliName} --check --config job.json
  ${cliName} --explain --config job.conf

  -c, --config FILE        Read HOCON or JSON. Use - for standard input.
  -i, --variable KEY=VALUE Bind a HOCON variable. Repeat for more keys.
      --base-dir DIR       Resolve file paths here (default: config directory).
      --check              Validate configuration, wiring and plugin options.
      --explain            Print the execution plan as JSON.
      --metrics            Write run metrics to standard error.
  -m, --mode local         Select local execution.
  -h, --help               Show this help.
  -v, --version            Print the installed version.

Example:
  ${cliName} --check --config job.conf -i region=eu`;

async function main() {
  const { values: args } = parseArgs({
    options: {
      config: { type: 'string', short: 'c' },
      variable: { type: 'string', short: 'i', multiple: true },
      'base-dir': { type: 'string' },
      mode: { type: 'string', short: 'm' },
      check: { type: 'boolean' },
      explain: { type: 'boolean' },
      metrics: { type: 'boolean' },
      help: { type: 'boolean', short: 'h' },
      version: { type: 'boolean', short: 'v' },
    },
  });
  if (args.help) return console.log(help);
  if (args.version) {
    const metadata = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));
    return console.log(metadata.version);
  }
  if (!args.config) invalid('Supply --config FILE. See --help for usage.');
  if (args.mode && args.mode !== 'local') invalid('Expected -m local');
  if (args.check && args.explain) invalid('Choose --check or --explain');
  if ((args.check || args.explain) && args.metrics) invalid('--metrics requires a run');
  const variables = new Map<string, string>();
  for (const item of args.variable ?? []) {
    const at = item.indexOf('=');
    const name = item.slice(0, at).trim();
    if (at < 1 || !name || variables.has(name)) invalid('Expected distinct -i key=value pairs');
    variables.set(name, item.slice(at + 1).trim());
  }
  const stdin = args.config === '-';
  const baseDir = args['base-dir'] ?? (stdin ? process.cwd() : dirname(resolve(args.config)));
  let text = '';
  if (stdin) {
    process.stdin.setEncoding('utf8');
    for await (const chunk of process.stdin) text += chunk;
  } else text = await readFile(args.config, 'utf8');
  const format = extname(args.config).toLowerCase() === '.json' ? 'json' : 'hocon';
  if (format === 'json' && variables.size) invalid('Use a HOCON config for variable substitution');
  const config = parseConfig(text, { format, variables: Object.fromEntries(variables) });
  if (args.check || args.explain) {
    const plan = planJob(config, { baseDir });
    return console.log(
      args.explain
        ? JSON.stringify(plan, null, 2)
        : 'Valid job: ' + plan.name + ' (' + plan.stages.length + ' stages)',
    );
  }
  const controller = new AbortController();
  const cancel = () => controller.abort(new Error('Received a termination signal'));
  process.once('SIGINT', cancel);
  process.once('SIGTERM', cancel);
  try {
    const result = await runJob(config, { baseDir, signal: controller.signal });
    if (args.metrics) {
      const { outputs: _, ...metrics } = result;
      console.error(stringifyJson(metrics));
    }
  } finally {
    process.off('SIGINT', cancel);
    process.off('SIGTERM', cancel);
  }
}

main().catch((error: unknown) => {
  const code = error instanceof SeaTunnelError ? error.code : 'CLI';
  let message = error instanceof Error ? error.message : String(error);
  if (error instanceof TypeError && 'code' in error && String(error.code).startsWith('ERR_PARSE_ARGS_')) {
    message = `${message.split('. To specify a positional argument')[0]}\nRun ${cliName} --help for usage.`;
  }
  console.error('[' + code + ']', message);
  process.exitCode = code === 'CANCELLED' ? 130 : code === 'CONFIG' || code === 'CLI' ? 2 : 1;
});
