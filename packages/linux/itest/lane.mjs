// One "connection lane" of the Phase 3/4 connection matrix: an ordinary, unmodified TCP client
// with NO reconnect logic. It sends "<name> <seq>\n" every --interval ms over ONE socket to
// --target and insists on in-order acks ("ack <seq>\n"): a duplicate, missing or reordered ack
// (i.e. a replayed or lost side effect) makes it exit. Every good ack is reported upstream as
// "<name> <ackedSeq>\n" over a second long-lived socket (--report), so the edge's counting
// server sees ONE connection, no dupes and no gaps for as long as both sockets survive.
//
//   --target host:port           the server end (a workload VIP, or the edge)
//   --report host:port           where progress goes (omit when --target already counts)
//   --spawn-server port          start a child server on 127.0.0.1:port and target it
//                                (intra-workload loopback: CRIU must move both ends)
//   --disk file                  journal every seq to `file` (fsync) BEFORE sending it, and
//                                check before every write that the file is exactly as long as
//                                this process remembers writing: if a restore ever pairs memory
//                                with older or newer disk state, it exits (code 8)
//   --name lane  --interval 100
import { fork } from 'node:child_process';
import { appendFileSync, fstatSync, fsyncSync, openSync, writeSync } from 'node:fs';
import { connect } from 'node:net';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const arg = (k, d) => {
  const i = process.argv.indexOf(`--${k}`);
  return i >= 0 ? process.argv[i + 1] : d;
};
const name = arg('name', 'lane');
const interval = Number(arg('interval', '100'));
const die = (code, why) => {
  const line = JSON.stringify({ ts: Date.now(), event: 'lane.exit', name, code, why });
  console.error(line);
  // Node-local (not in the checkpointed cwd), so the reason survives the process and failovers.
  try { appendFileSync('/var/log/ngd-lanes.log', line + '\n'); } catch {}
  process.exit(code);
};

let target = arg('target', '172.31.0.100:7000');
const spawnPort = arg('spawn-server');
if (spawnPort) {
  const here = dirname(fileURLToPath(import.meta.url));
  const child = fork(join(here, 'remote-server.ts'), ['--bind', '127.0.0.1', '--port', spawnPort, '--http-port', '0'], { stdio: 'ignore' });
  child.on('exit', (c) => die(6, `loopback server exited ${c}`));
  target = `127.0.0.1:${spawnPort}`;
  // Wait until it listens (no retries afterwards: from here on, one connection forever).
  for (let i = 0; ; i++) {
    const ok = await new Promise((r) => {
      const s = connect(Number(spawnPort), '127.0.0.1', () => (s.destroy(), r(true)));
      s.on('error', () => r(false));
    });
    if (ok) break;
    if (i > 100) die(7, 'loopback server never listened');
    await new Promise((r) => setTimeout(r, 50));
  }
}

const open = (hp, label) =>
  new Promise((resolve) => {
    const [h, p] = hp.split(':');
    const s = connect({ host: h, port: Number(p) }, () => resolve(s));
    s.setNoDelay(true);
    s.on('error', (e) => die(3, `${label}: ${e.message}`));
    s.on('close', () => die(4, `${label} closed`));
  });

const t = await open(target, 'target');
const reportTo = arg('report');
const report = reportTo ? await open(reportTo, 'report') : null;

const diskPath = arg('disk');
const disk = diskPath ? openSync(diskPath, 'w') : null;
let diskBytes = 0;
const journal = (n) => {
  const size = fstatSync(disk).size;
  if (size !== diskBytes) die(8, `disk/memory diverged: ${diskPath} is ${size} bytes, memory says ${diskBytes}`);
  const line = `${n}\n`;
  writeSync(disk, line);
  fsyncSync(disk);
  diskBytes += line.length;
};

let seq = 0;
let acked = 0;
let buf = '';
t.on('data', (d) => {
  buf += d.toString('utf8');
  let i;
  while ((i = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, i);
    buf = buf.slice(i + 1);
    const k = Number(line.split(' ')[1]);
    if (k !== acked + 1) die(5, `ack ${k} after ${acked}`);
    acked = k;
    report?.write(`${name} ${k}\n`);
  }
});
setInterval(() => {
  if (seq - acked >= 50) return; // bounded in-flight window
  if (disk !== null) journal(seq + 1);
  t.write(`${name} ${++seq}\n`);
}, interval);
