#!/usr/bin/env node
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { startServer } from './server.mjs';
import { generateCsv } from './data.mjs';
import { OPENAPI } from './openapi.mjs';
import { README } from './readme.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const [cmd = 'serve', ...rest] = process.argv.slice(2);
const opt = (name, def) => {
  const i = rest.indexOf(`--${name}`);
  if (i === -1) return def;
  const v = rest[i + 1];
  return v === undefined || v.startsWith('--') ? true : v;
};
const seedOpt = () => {
  const s = Number(opt('seed', 42));
  if (!Number.isInteger(s)) { console.error('--seed must be an integer'); process.exit(2); }
  return s;
};

switch (cmd) {
  case 'serve':
    startServer({ seed: seedOpt(), brownout: rest.includes('--brownout'), port: Number(opt('port', 4000)) });
    for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => process.exit(0));
    break;
  case 'generate': {
    const file = opt('file'); const rows = opt('rows');
    if (!file && !rows) { console.error('usage: generate --seed N (--file load|small | --rows N)'); process.exit(2); }
    if (file && !['load', 'small'].includes(file)) { console.error('--file must be load or small'); process.exit(2); }
    try { process.stdout.write(generateCsv(seedOpt(), file ? { file } : { rows })); }
    catch (e) { console.error(e.message); process.exit(2); }
    break;
  }
  case 'scenario-script': process.stdout.write(readFileSync(join(here, 'run_scenario.sh'), 'utf8')); break;
  case 'openapi': process.stdout.write(OPENAPI); break;
  case 'readme': case 'help': case '--help': process.stdout.write(README); break;
  default: console.error(`unknown command: ${cmd}\n`); process.stdout.write(README); process.exit(2);
}
