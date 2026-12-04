// The full fault matrix (scripts/e2e.sh) on a real Hetzner Cloud KVM VM with Ubuntu 24.04's own
// kernel, instead of Docker Desktop's LinuxKit kernel.
//
//   HCLOUD_TOKEN=... RUNS=2 node bench/hetzner/e2e.ts      (about 45 minutes per run, under 1 EUR)
//
// TYPE=ccx23 (4 dedicated vCPU, 16 GB) by default; LOCS=nbg1,fsn1,hel1 are tried in order. The
// repository (without node_modules) is copied to the VM, every run's log lands in OUT (default
// ./out-e2e), and the VM and SSH key are deleted at the end, also on failure or Ctrl-C.
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const TOKEN = process.env.HCLOUD_TOKEN;
if (!TOKEN) throw new Error('set HCLOUD_TOKEN');
const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, '..', '..');
const OUT = process.env.OUT ?? join(HERE, 'out-e2e');
const TYPE = process.env.TYPE ?? 'ccx23';
const LOCS = (process.env.LOCS ?? 'nbg1,fsn1,hel1').split(',');
const RUNS = Number(process.env.RUNS ?? 2);
const FILES = process.env.NGD_E2E_FILES ?? 'packages/linux/e2e/connections.e2e.ts';
mkdirSync(OUT, { recursive: true });
const T = mkdtempSync(join(tmpdir(), 'ngd-e2e-'));
const API = 'https://api.hetzner.cloud/v1';
let serverId: number | undefined;
let keyId: number | undefined;
const log = (s: string) => { console.log(s); writeFileSync(join(OUT, 'e2e.log'), s + '\n', { flag: 'a' }); };

async function api(method: string, path: string, body?: unknown) {
  const r = await fetch(API + path, { method, headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  if (!r.ok && method !== 'DELETE') throw new Error(`${method} ${path}: ${r.status} ${await r.text()}`);
  return r.status === 204 ? {} : r.json();
}
async function cleanup() {
  if (serverId) await api('DELETE', `/servers/${serverId}`).catch(() => {});
  if (keyId) await api('DELETE', `/ssh_keys/${keyId}`).catch(() => {});
  rmSync(T, { recursive: true, force: true });
  serverId = keyId = undefined;
}
// The run loop is mostly synchronous (ssh), so a signal handler only runs between steps:
// it stops the loop and the `finally` below deletes the VM and key.
let stopping = false;
for (const sig of ['SIGINT', 'SIGTERM'] as const) process.on(sig, () => { stopping = true; });

const SSH = ['-i', join(T, 'id'), '-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR', '-o', 'ConnectTimeout=10', '-o', 'ServerAliveInterval=15'];
let ip = '';
const on = (cmd: string, input?: Buffer) => execFileSync('ssh', [...SSH, `root@${ip}`, cmd], { encoding: 'utf8', maxBuffer: 256 << 20, input }).trim();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const CLOUD_INIT = `#cloud-config
package_update: true
runcmd:
  - DEBIAN_FRONTEND=noninteractive apt-get install -y docker.io docker-compose-v2 curl xz-utils
  - curl -fsSL https://deb.nodesource.com/setup_24.x | bash -
  - DEBIAN_FRONTEND=noninteractive apt-get install -y nodejs
  - touch /root/ready
`;

try {
  execFileSync('ssh-keygen', ['-q', '-t', 'ed25519', '-N', '', '-f', join(T, 'id'), '-C', 'ngd-e2e']);
  keyId = ((await api('POST', '/ssh_keys', { name: `ngd-e2e-${process.pid}`, public_key: readFileSync(join(T, 'id.pub'), 'utf8').trim() })) as any).ssh_key.id;
  const types = ((await api('GET', '/server_types?per_page=50')) as any).server_types as any[];
  const loc = LOCS.find((l) => types.find((t) => t.name === TYPE)?.locations?.some((x: any) => x.name === l && x.available));
  if (!loc) throw new Error(`${TYPE} is not orderable in ${LOCS.join(',')}`);
  const s = ((await api('POST', '/servers', { name: 'ngd-e2e', server_type: TYPE, location: loc, image: 'ubuntu-24.04', ssh_keys: [keyId], user_data: CLOUD_INIT, public_net: { enable_ipv4: true, enable_ipv6: false } })) as any).server;
  serverId = s.id;
  ip = s.public_net.ipv4.ip;
  log(`VM ${TYPE}@${loc} ${ip}`);
  for (let i = 0; ; i++) {
    try { on('test -f /root/ready'); break; } catch { if (i > 90 || stopping) throw new Error(stopping ? 'interrupted' : 'VM not ready'); await sleep(10_000); }
  }
  // Copy the working tree (no node_modules, results or raw data).
  const tar = spawnSync('tar', ['--no-xattrs', '--exclude=node_modules', '--exclude=test-results', '--exclude=docs/data', '--exclude=bench/hetzner/out-*', '-czf', '-', '.'], { cwd: ROOT, maxBuffer: 512 << 20 });
  if (tar.status !== 0) throw new Error(`tar: ${tar.stderr}`);
  on('mkdir -p /root/ngd && tar xzf - -C /root/ngd 2>/dev/null', tar.stdout);
  log(`HOST ${on("uname -r; docker --version; node --version; nproc; free -g | awk '/Mem/{print $2\"G\"}'").split('\n').join(' | ')}`);
  on('cd /root/ngd && npm ci --no-audit --no-fund >/dev/null 2>&1');
  for (let run = 1; run <= RUNS; run++) {
    await sleep(0);
    if (stopping) { log('interrupted'); break; }
    const t0 = Date.now();
    // Async so a signal can stop the run (and the finally block delete the VM) without waiting ~45 min.
    const child = spawn('ssh', [...SSH, `root@${ip}`, `cd /root/ngd && NGD_E2E_FILES=${FILES} ${process.env.NGD_E2E_ONLY ? `NGD_E2E_ONLY=${process.env.NGD_E2E_ONLY}` : ''} scripts/e2e.sh 2>&1; echo "e2e exit $?"`]);
    let out = '';
    child.stdout.on('data', (d) => (out += d));
    child.stderr.on('data', (d) => (out += d));
    const poll = setInterval(() => { if (stopping) child.kill(); }, 500);
    await new Promise((r) => child.on('close', r));
    clearInterval(poll);
    if (stopping) { writeFileSync(join(OUT, `run-${run}.log`), out); log('interrupted'); break; }
    writeFileSync(join(OUT, `run-${run}.log`), out);
    on(`cd /root/ngd && for s in control node-1 node-2 node-3; do docker compose -f docker-compose.cluster.yml logs --no-color $s 2>&1 | gzip > /root/$s-run${run}.log.gz; done`);
    for (const n of ['control', 'node-1', 'node-2', 'node-3']) execFileSync('scp', ['-q', ...SSH, `root@${ip}:/root/${n}-run${run}.log.gz`, join(OUT, `${n}-run${run}.log.gz`)]);
    const lines = out.split('\n').filter((l) => /^(✔|✖) |^ℹ (pass|fail) |^e2e exit|^lane-exit /.test(l));
    log(`RUN ${run} (${Math.round((Date.now() - t0) / 60000)} min)\n${[...new Set(lines)].join('\n')}`);
  }
} finally {
  await cleanup();
  log('server and key deleted');
  if (stopping) process.exit(130);
}
