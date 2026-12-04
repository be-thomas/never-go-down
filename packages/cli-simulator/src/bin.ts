#!/usr/bin/env -S node --disable-warning=ExperimentalWarning
import { parseArgs } from '@ngd/shared';
import { runDemo } from './demo.ts';

const [cmd, ...rest] = process.argv.slice(2);
const args = parseArgs(rest);
if (cmd !== 'demo') {
  console.log(`usage: nevergodown demo [--port 7777] [--realtime] [--script] [--json]

  demo        interactive chaos simulator (terminal UI + web dashboard at http://127.0.0.1:7777)
  --realtime  production timings (3s heartbeat, 10s dead timeout) instead of compressed demo timings
  --script    run a scripted tour (graceful, hammer, gray failure, partition + router restart) and exit
  --json      with --script: print raw structured JSON events`);
  process.exit(cmd ? 1 : 0);
}
await runDemo({ port: Number(args.port ?? 7777), realtime: !!args.realtime, script: !!args.script, json: !!args.json });
process.exit(0);
