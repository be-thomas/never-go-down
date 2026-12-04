// Output-commit cost probe: one TCP connection to a counting server ("<name> <seq> [pad]\n" ->
// "ack <seq>\n"), run either as an ngd workload or directly on a node (the baseline).
//
//   --mode rtt    one message in flight: per-message round trip, p50/p90/p99/max
//   --mode tput   --window messages of --size bytes in flight: acknowledged bytes per second
//   --target host:port  --seconds 10  --name bench  --out result.json
//
// Writes the result as JSON to --out, then stays alive (an ngd workload that exits counts as a
// crash and would be failed over).
import { writeFileSync } from 'node:fs';
import { connect } from 'node:net';

const arg = (k, d) => {
  const i = process.argv.indexOf(`--${k}`);
  return i >= 0 ? process.argv[i + 1] : d;
};
const mode = arg('mode', 'rtt');
const name = arg('name', 'bench');
const seconds = Number(arg('seconds', '10'));
const window = Number(arg('window', '64'));
const size = Number(arg('size', '1024'));
const out = arg('out', 'result.json');
const [host, port] = arg('target', '172.31.0.100:7000').split(':');

const sock = await new Promise((resolve, reject) => {
  const s = connect({ host, port: Number(port) }, () => resolve(s));
  s.setNoDelay(true);
  s.on('error', reject);
});

const pad = mode === 'tput' ? ' ' + 'x'.repeat(Math.max(0, size - name.length - 12)) : '';
const sentAt = new Map();
const rtts = [];
let seq = 0;
let acked = 0;
let bytes = 0;
let measuring = false;
let t0 = 0;
const send = () => {
  const line = `${name} ${++seq}${pad}\n`;
  sentAt.set(seq, performance.now());
  bytes += line.length;
  sock.write(line);
};

const done = new Promise((resolve) => {
  let buf = '';
  sock.on('data', (d) => {
    buf += d.toString('utf8');
    let i;
    while ((i = buf.indexOf('\n')) >= 0) {
      const k = Number(buf.slice(0, i).split(' ')[1]);
      buf = buf.slice(i + 1);
      const now = performance.now();
      if (measuring) rtts.push(now - sentAt.get(k));
      sentAt.delete(k);
      acked = k;
      if (!measuring && k >= 20) {
        // Warm-up over (connection, JIT, first checkpoints): start the clock.
        measuring = true;
        t0 = now;
        bytes = 0;
        rtts.length = 0;
      }
      if (measuring && now - t0 >= seconds * 1000) return resolve(now);
      if (mode === 'rtt') send();
      else while (seq - acked < window) send();
    }
  });
});
if (mode === 'rtt') send();
else while (seq - acked < window) send();

const end = await done;
const sorted = rtts.slice().sort((a, b) => a - b);
const q = (p) => Math.round((sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))] ?? 0) * 100) / 100;
const elapsed = (end - t0) / 1000;
const result = {
  mode,
  seconds: Math.round(elapsed * 10) / 10,
  messages: rtts.length,
  msgPerSec: Math.round(rtts.length / elapsed),
  rttMs: { p50: q(0.5), p90: q(0.9), p99: q(0.99), max: q(1) },
  ...(mode === 'tput' ? { window, size, kbPerSec: Math.round((rtts.length * (pad.length + name.length + 8)) / 1024 / elapsed) } : {}),
};
writeFileSync(out, JSON.stringify(result));
sock.end();
setInterval(() => {}, 1 << 30);
