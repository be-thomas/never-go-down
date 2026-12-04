// Mixed-CPU pool proof on Hetzner Cloud KVM VMs (docs/CPU-POOL.md).
//
//   HCLOUD_TOKEN=... node bench/hetzner/pool.ts          (about 30 minutes, a few cents)
//
// Creates VMs of different CPU generations (Intel cx23, AMD cpx22 / ccx13 / cpx11; whichever are
// orderable, NODES=label:type:location,... to choose), computes the
// pool baseline and each node's masks with ngd's own code (packages/shared/src/platform.ts), then
// carries live processes around all three CPUs with CRIU, with and without the masks. Raw output
// goes to ./out-pool; the VMs and the SSH key are deleted at the end, also on failure or Ctrl-C.
// The token is read from the environment only.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { cpuMaskEnv, describePlatform, detectPlatform, missingFeatures, poolBaseline } from '../../packages/shared/src/platform.ts';

const TOKEN = process.env.HCLOUD_TOKEN;
if (!TOKEN) throw new Error('set HCLOUD_TOKEN');
const HERE = dirname(fileURLToPath(import.meta.url));
const OUT = process.env.OUT ?? join(HERE, 'out-pool');
// label:type:location; types that are not orderable at the time are skipped (cloud stock varies).
const WANT = (process.env.NODES ?? 'intel:cx23:nbg1,amd-shared:cpx22:nbg1,amd-dedicated:ccx13:nbg1,amd-older:cpx11:ash')
  .split(',').map((x) => { const [label, type, loc] = x.split(':'); return { label, type, loc }; });
let NODES = WANT;
mkdirSync(OUT, { recursive: true });
const T = mkdtempSync(join(tmpdir(), 'ngd-pool-'));
const API = 'https://api.hetzner.cloud/v1';
const created: number[] = [];
let keyId: number | undefined;
const log = (s: string) => { console.log(s); writeFileSync(join(OUT, 'pool.log'), s + '\n', { flag: 'a' }); };

async function api(method: string, path: string, body?: unknown) {
  const r = await fetch(API + path, { method, headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  if (!r.ok && method !== 'DELETE') throw new Error(`${method} ${path}: ${r.status} ${await r.text()}`);
  return r.status === 204 ? {} : r.json();
}
async function cleanup() {
  for (const id of created) await api('DELETE', `/servers/${id}`).catch(() => {});
  if (keyId) await api('DELETE', `/ssh_keys/${keyId}`).catch(() => {});
  rmSync(T, { recursive: true, force: true });
  created.length = 0; keyId = undefined;
}
process.on('SIGINT', () => void cleanup().then(() => process.exit(130)));

const SSH = ['-i', join(T, 'id'), '-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR', '-o', 'ConnectTimeout=10'];
const ip: Record<string, string> = {};
// Cloud VM networking drops the odd connection: retry, sleeping (blocking) between attempts.
function retry<T>(what: string, f: () => T): T {
  for (let i = 1; ; i++) {
    try { return f(); } catch (e) {
      const msg = String((e as { stderr?: unknown }).stderr ?? (e as Error).message);
      if (i >= 6 || !/connect to host|Connection reset|Broken pipe|Connection closed|timed out|lost connection/i.test(msg)) throw e;
      console.error(`retry ${i} ${what}: ${msg.trim().split('\n')[0]}`);
      execFileSync('sleep', [String(5 * i)]);
    }
  }
}
const on = (h: string, cmd: string) => retry(`${h} ${cmd.slice(0, 40)}`, () => execFileSync('ssh', [...SSH, '-o', 'ServerAliveInterval=5', `root@${ip[h]}`, cmd], { encoding: 'utf8', maxBuffer: 64 << 20 }).trim());
const scp = (from: string, to: string) => retry(`scp ${to}`, () => execFileSync('scp', ['-q', ...SSH, from, to]));
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Expected hash prefixes, to prove a moved process computes exactly what it would have at home.
const chain = { python: ['seed'], node: ['seed'] } as Record<string, string[]>;
function expected(kind: string, n: number): string {
  const c = chain[kind];
  let h: Buffer | string = kind === 'python' ? Buffer.from(c.length === 1 ? 'seed' : c[c.length - 1], c.length === 1 ? 'utf8' : 'hex') : c[c.length - 1];
  while (c.length <= n) {
    for (let i = 0; i < 2000; i++) h = kind === 'python' ? createHash('sha256').update(h as Buffer).digest() : createHash('sha256').update(h as string).digest('hex');
    c.push(kind === 'python' ? (h as Buffer).toString('hex') : (h as string));
  }
  return c[n].slice(0, 12);
}
function verify(kind: string, line: string): string {
  const m = /cnt=(\d+):([0-9a-f]+)/.exec(line);
  if (!m) return '';
  return expected(kind, Number(m[1])) === m[2] ? ' hash=OK' : ` hash=MISMATCH(expected ${expected(kind, Number(m[1]))})`;
}

try {
  execFileSync('ssh-keygen', ['-q', '-t', 'ed25519', '-N', '', '-f', join(T, 'id'), '-C', 'ngd-pool']);
  keyId = ((await api('POST', '/ssh_keys', { name: `ngd-pool-${process.pid}`, public_key: readFileSync(join(T, 'id.pub'), 'utf8').trim() })) as any).ssh_key.id;
  const types = ((await api('GET', '/server_types?per_page=50')) as any).server_types as any[];
  NODES = WANT.filter((n) => types.find((t) => t.name === n.type)?.locations?.some((l: any) => l.name === n.loc && l.available));
  log(`ORDERABLE ${NODES.map((n) => `${n.label}=${n.type}@${n.loc}`).join(' ')} (skipped: ${WANT.filter((n) => !NODES.includes(n)).map((n) => `${n.type}@${n.loc}`).join(' ') || 'none'})`);
  if (NODES.length < 2) throw new Error('fewer than two orderable server types');
  const userData = readFileSync(join(HERE, 'cloud-init.yml'), 'utf8').replace('criu python3 curl', 'criu python3 python3-numpy curl');
  for (const n of NODES) {
    const s = ((await api('POST', '/servers', { name: `ngd-pool-${n.label}`, server_type: n.type, location: n.loc, image: 'ubuntu-24.04', ssh_keys: [keyId], user_data: userData, public_net: { enable_ipv4: true, enable_ipv6: false } })) as any).server;
    created.push(s.id);
    ip[n.label] = s.public_net.ipv4.ip;
  }
  for (const n of NODES) {
    for (let i = 0; ; i++) {
      try { on(n.label, 'test -f /root/ready'); break; } catch { if (i > 90) throw new Error(`${n.label} not ready`); await sleep(10_000); }
    }
    // cloud-init can lose a package install to a transient mirror/apt-lock error: verify, retry.
    const tools = "criu --version >/dev/null && node --version >/dev/null && python3 -c 'import numpy'";
    for (let i = 0; ; i++) {
      try { on(n.label, tools); break; } catch {
        if (i >= 3) throw new Error(`${n.label}: criu/node/numpy missing after retries`);
        on(n.label, 'DEBIAN_FRONTEND=noninteractive apt-get install -y -q criu python3-numpy nodejs >/dev/null 2>&1 || (sleep 15; apt-get update -q >/dev/null; true)');
      }
    }
    scp(join(HERE, 'pool-vm.sh'), `root@${ip[n.label]}:/root/pool-vm.sh`);
    on(n.label, 'chmod +x /root/pool-vm.sh; sysctl -qw kernel.io_uring_disabled=2');
  }

  // 1. What each node is, the pool baseline, and the masks each node gets.
  const plat: Record<string, string> = {};
  for (const n of NODES) {
    const info = on(n.label, '/root/pool-vm.sh info');
    writeFileSync(join(OUT, `cpuinfo-${n.label}.txt`), info + '\n');
    plat[n.label] = detectPlatform('x64', info);
    log(`NODE ${n.label} ${n.type} ${info.split('\n')[0].split(':')[1].trim()} ${describePlatform(plat[n.label])} criu=${on(n.label, 'criu --version | head -1')} numpy=${on(n.label, "python3 -c 'import numpy; print(numpy.__version__)'")} node=${on(n.label, 'node --version')}`);
  }
  const base = poolBaseline(Object.values(plat), 'x64')!;
  log(`BASELINE ${describePlatform(base)}: ${base.split('|')[1]}`);
  for (const n of NODES) {
    const m = cpuMaskEnv(plat[n.label], base);
    log(`MASK ${n.label} hidden=[${m?.hidden.join(',') ?? ''}] unmasked=[${m?.unmasked.join(',') ?? ''}]`);
    for (const [k, v] of Object.entries(m?.env ?? {})) log(`  ${k}=${v}`);
    writeFileSync(join(T, 'env'), Object.entries(m?.env ?? {}).map(([k, v]) => `${k}=${v}`).join('\n') + '\n');
    scp(join(T, 'env'), `root@${ip[n.label]}:/root/pool.env`);
    on(n.label, ': > /root/native.env');
    for (const o of NODES) if (o !== n) log(`  native ${n.label} -> ${o.label}: lacking [${missingFeatures(plat[o.label], plat[n.label]).join(',')}]`);
  }

  // 2. Carry each process around the pool: start -> next -> next -> start, checkpoint at every hop.
  for (const rep of Array.from({ length: Number(process.env.REPS ?? 2) }, (_, i) => i + 1)) for (const kind of ['python', 'node']) for (const mode of ['pool', 'native']) for (let s = 0; s < NODES.length; s++) {
    const tour = [...NODES.keys(), NODES.length].map((i) => NODES[(s + i) % NODES.length].label);
    try {
    let at = tour[0];
    const started = on(at, `/root/pool-vm.sh start ${kind} /root/${mode}.env`);
    let row = `ROW rep=${rep} ${kind} ${mode} start=${at} [${started.split(':')[0]}]`;
    for (const to of tour.slice(1)) {
      const d = on(at, `/root/pool-vm.sh dump ${kind} || true`);
      if (!d.startsWith('dumped')) { row += ` | ${at} ${d.split('\n')[0]}`; break; }
      scp(`root@${ip[at]}:/root/x/${kind}.tgz`, join(T, 'x.tgz'));
      scp(join(T, 'x.tgz'), `root@${ip[to]}:/root/x/${kind}.tgz`);
      const r = on(to, `/root/pool-vm.sh restore ${kind}`);
      row += ` | ${at}->${to} (${d.replace(/^dumped /, '')}) ${r.startsWith('RUNNING') ? r.split('\n')[0] : r.split('\n').join(' // ')}${verify(kind, r)}`;
      at = to;
      if (!r.startsWith('RUNNING')) break;
    }
    on(at, "pkill -9 -f 'ap[p]\\.(js|py)' || true");
    log(row);
    } catch (e) {
      log(`ROW rep=${rep} ${kind} ${mode} start=${tour[0]} ERROR ${String((e as Error).message).split('\n')[0].slice(0, 200)}`);
    }
  }

  // 3. What the masks cost on each CPU.
  for (const n of NODES) for (const mode of ['native', 'pool']) log(`SPEED ${n.label} ${mode} ${on(n.label, `/root/pool-vm.sh speed /root/${mode}.env`)}`);
  // 4. RTT between the VMs (checkpoint transfer time scales with it).
  for (const n of NODES) for (const o of NODES) if (n !== o) log(`RTT ${n.label}->${o.label} ${on(n.label, `ping -c 5 -q ${ip[o.label]} | tail -1`)}`);
} finally {
  await cleanup();
  log('servers and key deleted');
}
