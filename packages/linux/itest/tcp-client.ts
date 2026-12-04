// An ordinary, unmodified long-lived TCP client (no reconnect logic on purpose): sends
// "<name> <seq>\n" every --interval ms over ONE socket and exits non-zero the moment that
// socket errors or closes. Runs inside a workload netns (ngd-wk-<id>).
import { connect } from 'node:net';

const arg = (k: string, d: string) => {
  const i = process.argv.indexOf(`--${k}`);
  return i >= 0 ? process.argv[i + 1]! : d;
};
const [host, port] = arg('remote', '172.30.0.100:7000').split(':');
const name = arg('name', 'client');
const interval = Number(arg('interval', '50'));

let seq = 0;
let acked = 0;
const sock = connect({ host: host!, port: Number(port) }, () => {
  console.log(JSON.stringify({ event: 'client.connected', local: `${sock.localAddress}:${sock.localPort}` }));
  setInterval(() => sock.write(`${name} ${++seq}\n`), interval);
});
sock.setNoDelay(true);
let buf = '';
sock.on('data', (d) => {
  buf += d.toString();
  let i;
  while ((i = buf.indexOf('\n')) >= 0) {
    acked = Number(buf.slice(4, i));
    buf = buf.slice(i + 1);
  }
});
setInterval(() => console.log(JSON.stringify({ event: 'client.progress', seq, acked })), 1000);
sock.on('error', (e) => {
  console.log(JSON.stringify({ event: 'client.error', error: e.message, seq, acked }));
  process.exit(3);
});
sock.on('close', () => {
  console.log(JSON.stringify({ event: 'client.closed', seq, acked }));
  process.exit(4);
});
