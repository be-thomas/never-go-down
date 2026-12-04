// "The internet" for Phase 2 integration tests: a TCP peer that records, per client name,
// how many connections it opened, every sequence number it received (dupes / gaps), and
// resets. Stats on :7001/stats. Runs in the `remote`/`edge` container, and (Phase 3/4
// connection matrix) also as an ngd workload: the server end of inbound/internal connections.
//   --bind 0.0.0.0 --port 7000 --http-port 7001
import { createServer as tcp } from 'node:net';
import { createServer as http } from 'node:http';

interface ClientStats {
  connections: number;
  lines: number;
  lastSeq: number;
  dupes: number;
  gaps: number;
  resets: number;
  closes: number;
  lastAt: number;
  peers: string[];
}
const arg = (k: string, d: string) => {
  const i = process.argv.indexOf(`--${k}`);
  return i >= 0 ? process.argv[i + 1]! : d;
};
const BIND = arg('bind', '0.0.0.0');
const PORT = Number(arg('port', '7000'));
const HTTP_PORT = Number(arg('http-port', '7001'));
const stats = new Map<string, ClientStats>();
const get = (name: string): ClientStats => {
  let s = stats.get(name);
  if (!s) stats.set(name, (s = { connections: 0, lines: 0, lastSeq: 0, dupes: 0, gaps: 0, resets: 0, closes: 0, lastAt: 0, peers: [] }));
  return s;
};

tcp((sock) => {
  let name: string | null = null;
  let buf = '';
  const peer = `${sock.remoteAddress}:${sock.remotePort}`;
  sock.setNoDelay(true);
  sock.on('data', (d) => {
    buf += d.toString('utf8');
    let i;
    while ((i = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, i);
      buf = buf.slice(i + 1);
      const [n, seqS] = line.split(' ');
      if (!n || !seqS) continue;
      const seq = Number(seqS);
      if (name === null) {
        name = n;
        const s = get(n);
        s.connections++;
        s.peers.push(peer);
      }
      const s = get(name);
      s.lines++;
      s.lastAt = Date.now();
      if (seq <= s.lastSeq) s.dupes++;
      else if (seq > s.lastSeq + 1) s.gaps++;
      if (seq > s.lastSeq) s.lastSeq = seq;
      sock.write(`ack ${seq}\n`);
    }
  });
  sock.on('error', (e: NodeJS.ErrnoException) => {
    if (name && e.code === 'ECONNRESET') get(name).resets++;
  });
  sock.on('close', () => {
    if (name) get(name).closes++;
  });
}).listen(PORT, BIND);

if (HTTP_PORT > 0) {
  http((req, res) => {
    res.setHeader('content-type', 'application/json');
    if (req.url === '/stats') res.end(JSON.stringify(Object.fromEntries(stats)));
    else res.end('{}');
  }).listen(HTTP_PORT, BIND, () => console.log(JSON.stringify({ event: 'remote.listening', tcp: PORT, http: HTTP_PORT })));
}
