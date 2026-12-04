// scripts/install.sh end to end on two fresh Hetzner Cloud VMs (Ubuntu 24.04), exactly as the
// README documents it: vm1 `--role all` (router + node-1), vm2 `--role node` (node-2).
//
//   HCLOUD_TOKEN=... node bench/hetzner/install-check.ts     (about 15 minutes, a few cents)
//
// Checks: both installs succeed (CRIU rebuilt with the soccr fix), both systemd units run, both
// nodes register and report a healthy checkpoint driver, a redundancy-2 workload deploys with a
// standby, a live `move` keeps its in-memory state, and a hard power-off of the VM running it
// (Hetzner `poweroff`, no shutdown) fails it over with its state. The workload is a shell loop
// whose counter lives only in memory and is appended to a file in its cwd: a cold start would
// restart it at 1, a lost checkpoint would go backwards.
//
// TYPE=ccx13 by default; LOCS=nbg1,fsn1,hel1 tried in order. Both VMs and the SSH key are
// deleted at the end, also on failure, SIGINT or SIGTERM.
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const TOKEN = process.env.HCLOUD_TOKEN;
if (!TOKEN) throw new Error('set HCLOUD_TOKEN');
const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..', '..');
const TYPE = process.env.TYPE ?? 'ccx13';
const LOCS = (process.env.LOCS ?? 'nbg1,fsn1,hel1').split(',');
const T = mkdtempSync(join(tmpdir(), 'ngd-inst-'));
const API = 'https://api.hetzner.cloud/v1';
const servers: number[] = [];
let keyId: number | undefined;
let stopping = false;
const ips: string[] = [];
for (const sig of ['SIGINT', 'SIGTERM'] as const) process.on(sig, () => { stopping = true; });

const log = (s: string) => console.log(`[${new Date().toISOString().slice(11, 19)}] ${s}`);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function api(method: string, path: string, body?: unknown) {
  const r = await fetch(API + path, { method, headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  if (!r.ok && method !== 'DELETE') throw new Error(`${method} ${path}: ${r.status} ${await r.text()}`);
  return r.status === 204 ? {} : r.json();
}
const SSH = ['-i', join(T, 'id'), '-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR', '-o', 'ConnectTimeout=10', '-o', 'ServerAliveInterval=15'];
const on = (ip: string, cmd: string, input?: Buffer) => execFileSync('ssh', [...SSH, `root@${ip}`, cmd], { encoding: 'utf8', maxBuffer: 256 << 20, input }).trim();
const check = (ok: unknown, what: string) => { if (!ok) throw new Error(`FAIL: ${what}`); log(`ok   ${what}`); };
async function until<X>(what: string, fn: () => X | false | Promise<X | false>, ms = 120_000): Promise<X> {
  const end = Date.now() + ms;
  let last: unknown;
  for (;;) {
    if (stopping) throw new Error('interrupted');
    try { const v = await fn(); if (v) return v; } catch (e) { last = e; }
    if (Date.now() > end) throw new Error(`timeout: ${what}${last ? ` (${(last as Error).message})` : ''}`);
    await sleep(2000);
  }
}

const CLOUD_INIT = `#cloud-config
runcmd:
  - touch /root/ready
`;
const WID = 'counter';
const CLUSTER_TOKEN = randomBytes(32).toString('hex');

try {
  execFileSync('ssh-keygen', ['-q', '-t', 'ed25519', '-N', '', '-f', join(T, 'id'), '-C', 'ngd-install-check']);
  keyId = ((await api('POST', '/ssh_keys', { name: `ngd-inst-${process.pid}`, public_key: readFileSync(join(T, 'id.pub'), 'utf8').trim() })) as any).ssh_key.id;
  const types = ((await api('GET', '/server_types?per_page=50')) as any).server_types as any[];
  const loc = LOCS.find((l) => types.find((t) => t.name === TYPE)?.locations?.some((x: any) => x.name === l && x.available));
  if (!loc) throw new Error(`${TYPE} is not orderable in ${LOCS.join(',')}`);
  const vms: { id: number; ip: string }[] = [];
  for (const name of ['ngd-inst-1', 'ngd-inst-2']) {
    const s = ((await api('POST', '/servers', { name, server_type: TYPE, location: loc, image: 'ubuntu-24.04', ssh_keys: [keyId], user_data: CLOUD_INIT, public_net: { enable_ipv4: true, enable_ipv6: false } })) as any).server;
    servers.push(s.id);
    vms.push({ id: s.id, ip: s.public_net.ipv4.ip });
    ips.push(s.public_net.ipv4.ip);
  }
  const [a, b] = vms as [{ id: number; ip: string }, { id: number; ip: string }];
  log(`VMs ${TYPE}@${loc}: vm1 ${a.ip}, vm2 ${b.ip}`);
  for (const v of vms) await until(`ssh ${v.ip}`, () => (on(v.ip, 'test -f /root/ready && echo y') === 'y'), 600_000);

  // Same tarball for both; the installer is run from it with the README's flags.
  const tar = spawnSync('tar', ['--no-xattrs', '--exclude=node_modules', '--exclude=test-results', '--exclude=docs/data', '--exclude=bench/hetzner/out-*', '-czf', '-', '.'], { cwd: ROOT, maxBuffer: 512 << 20 });
  if (tar.status !== 0) throw new Error(`tar: ${tar.stderr}`);
  for (const v of vms) on(v.ip, 'mkdir -p /root/ngd-src && tar xzf - -C /root/ngd-src 2>/dev/null', tar.stdout);
  const gateways = `node-1=http://${a.ip}:7400,node-2=http://${b.ip}:7400`;
  const t0 = Date.now();
  const inst = [
    { v: a, args: `--role all --node-id node-1 --index 1 --addr ${a.ip} --peers node-2=2@${b.ip} --router http://${a.ip}:7300 --gateways ${gateways} --cluster-token ${CLUSTER_TOKEN}` },
    { v: b, args: `--role node --node-id node-2 --index 2 --addr ${b.ip} --peers node-1=1@${a.ip} --router http://${a.ip}:7300 --cluster-token ${CLUSTER_TOKEN}` },
  ];
  const results = await Promise.all(inst.map(({ v, args }) => new Promise<{ ip: string; code: number | null; out: string }>((res) => {
    const c = spawn('ssh', [...SSH, `root@${v.ip}`, `bash -o pipefail -c 'sh /root/ngd-src/scripts/install.sh --source /root/ngd-src ${args} 2>&1 | tail -40'`]);
    let out = '';
    c.stdout.on('data', (d) => (out += d));
    c.stderr.on('data', (d) => (out += d));
    c.on('close', (code) => res({ ip: v.ip, code, out }));
  })));
  for (const r of results) log(`install on ${r.ip} (exit ${r.code}):\n${r.out.split('\n').map((l) => '    ' + l).join('\n')}`);
  for (const r of results) check(r.code === 0, `install.sh exit 0 on ${r.ip}`);
  log(`installs took ${Math.round((Date.now() - t0) / 1000)} s`);
  for (const v of vms) {
    check(on(v.ip, 'systemctl is-active ngd-node') === 'active', `ngd-node active on ${v.ip}`);
    check(on(v.ip, `grep -c 'acknowledged bytes at its head' "$(command -v criu)" || true`) !== '0', `CRIU on ${v.ip} carries the soccr fix`);
  }
  check(on(a.ip, 'systemctl is-active ngd-router') === 'active', 'ngd-router active on vm1');
  const router = (path: string, method = 'GET', body?: unknown) => {
    const out = on(a.ip, `curl -sS -m 120 -X ${method} -H 'authorization: Bearer ${CLUSTER_TOKEN}' -H 'content-type: application/json' ${body ? `--data '${JSON.stringify(body)}'` : ''} http://127.0.0.1:7300${path}`);
    return out ? JSON.parse(out) : undefined;
  };
  await until('router ready', () => router('/healthz')?.ready === true);
  const nodes = await until('both nodes registered', () => { const n = router('/nodes') as any[]; return n?.length === 2 && n.every((x) => x.state !== 'DEAD') && n; });
  log(`nodes: ${JSON.stringify(nodes.map((n: any) => ({ id: n.id, state: n.state })))}`);
  for (const v of vms) {
    const caps = on(v.ip, `journalctl -u ngd-node -o cat | grep '"agent.capabilities"' | tail -1`);
    check(/"checkpoint":\{"ok":true/.test(caps) && /"soccrFix":true/.test(caps), `checkpoint driver healthy with soccrFix on ${v.ip}`);
  }

  router('/workloads', 'POST', { id: WID, name: WID, command: ['/bin/sh', '-c', 'i=0; while :; do i=$((i+1)); echo $i >> count.log; sleep 0.2; done'], redundancy: 2 });
  const wl = () => router(`/workloads/${WID}`) as any;
  const activeOn = (w: any) => w?.replicas?.find?.((r: any) => r.state === 'ACTIVE')?.nodeId as string | undefined;
  const standbyOn = (w: any) => w?.replicas?.find?.((r: any) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null)?.nodeId as string | undefined;
  let w = await until('workload ACTIVE with a standby', () => { const x = wl(); return activeOn(x) && standbyOn(x) && x; });
  log(`workload: ACTIVE on ${activeOn(w)}, standby on ${standbyOn(w)}`);
  const ipOf = (n: string) => (n === 'node-1' ? a.ip : b.ip);
  const counter = (n: string) => Number(on(ipOf(n), `f=$(find /var/lib/ngd -path '*${WID}/cwd/count.log' | head -1); tail -1 "$f"`));
  await sleep(5000);
  const c0 = counter(activeOn(w)!);
  check(c0 > 5, `counter running on ${activeOn(w)} (${c0})`);

  // Live move to the other node.
  const from = activeOn(w)!;
  const to = from === 'node-1' ? 'node-2' : 'node-1';
  router(`/workloads/${WID}/move`, 'POST', { to });
  w = await until(`ACTIVE on ${to}`, () => { const x = wl(); return activeOn(x) === to && x; });
  await sleep(3000);
  const c1 = counter(to);
  check(c1 > c0, `after move to ${to}: counter continued ${c0} -> ${c1} (no restart)`);

  // Hard power-off of node-2's VM (the router lives on vm1). Make sure the workload is there.
  if (activeOn(w) !== 'node-2') {
    router(`/workloads/${WID}/move`, 'POST', { to: 'node-2' });
    w = await until('ACTIVE on node-2', () => { const x = wl(); return activeOn(x) === 'node-2' && x; });
  }
  await until('standby on node-1', () => standbyOn(wl()) === 'node-1');
  await sleep(3000);
  const c2 = counter('node-2');
  const tKill = Date.now();
  await api('POST', `/servers/${b.id}/actions/poweroff`);
  log('vm2 powered off (no shutdown)');
  w = await until('failover to node-1', () => { const x = wl(); return activeOn(x) === 'node-1' && x; }, 120_000);
  const failoverMs = Date.now() - tKill;
  await sleep(3000);
  const c3 = counter('node-1');
  check(c3 > 0 && c3 + 50 >= c2, `after power loss: failed over in ${failoverMs} ms, counter ${c2} at power-off -> ${c3} (state kept)`);
  await sleep(3000);
  check(counter('node-1') > c3, 'workload keeps running on node-1');
  log('INSTALL CHECK PASSED');
} catch (e) {
  log(String((e as Error).stack ?? e));
  process.exitCode = 1;
  // Diagnostics before the VMs go away.
  for (const ip of ips) {
    try { log(`--- ${ip} nodes/journal:\n${on(ip, `curl -s -m 5 -H "authorization: Bearer ${CLUSTER_TOKEN}" 127.0.0.1:7300/nodes; echo; for u in ngd-router ngd-node; do echo \"== $u\"; journalctl -u $u -o cat --no-pager | tail -25 | cut -c1-300; done`)}`); } catch (d) { log(`(no diagnostics from ${ip}: ${(d as Error).message.split('\n')[0]})`); }
  }
} finally {
  for (const id of servers) await api('DELETE', `/servers/${id}`).catch(() => {});
  if (keyId) await api('DELETE', `/ssh_keys/${keyId}`).catch(() => {});
  rmSync(T, { recursive: true, force: true });
  log('VMs and key deleted');
  if (stopping) process.exit(130);
}
