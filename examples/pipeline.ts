// Run `npm run demo` from the repository root.

import { pipeline } from 'seatunnel-typescript';

const orders = [
  { id: 101, customer: 'Ada', cents: 2500, paid: true },
  { id: 102, customer: 'Kai', cents: 900, paid: false },
  { id: 103, customer: 'Sam', cents: 3100, paid: true },
];

const receipts = pipeline(orders)
  .filter((order) => order.paid && order.cents >= 1000)
  .map(({ id, customer, cents }) => ({ id, customer: customer.toUpperCase(), cents }));

const report = await receipts.write({ plugin_name: 'Console' });
console.log('Receipts written:', report.rowsWritten);
