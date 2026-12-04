// scripts/install.sh end to end on three fresh Hetzner Cloud VMs (Ubuntu 24.04), exactly as the
// README documents it: every VM `--role all` (router-N + node-N), the three routers in one HA group.
//
//   HCLOUD_TOKEN=... node bench/hetzner/install-check.ts     (about 15 minutes, a few cents)
//
// Checks: all installs succeed (CRIU rebuilt with the soccr fix), all systemd units run, the
// routers elect one leader, all nodes register with a healthy checkpoint driver, a redundancy-2
// workload deploys through a follower router with a standby, a live `move` keeps its in-memory
// state, and a hard power-off (Hetzner `poweroff`, no shutdown) of the VM running both the leader
// router and the ACTIVE workload elects a new router leader, which fails the workload over with
// its state. The workload is a shell loop
// whose counter lives only in memory and is appended to a file in its cwd: a cold start would
// restart it at 1, a lost checkpoint would go backwards.
//
// TYPE=ccx13 by default; LOCS=nbg1,fsn1,hel1 tried in order. All VMs and the SSH key are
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
  const vms: { id: number; ip: string; n: number }[] = [];
  for (let n = 1; n <= 3; n++) {
    const s = ((await api('POST', '/servers', { name: `ngd-inst-${n}`, server_type: TYPE, location: loc, image: 'ubuntu-24.04', ssh_keys: [keyId], user_data: CLOUD_INIT, public_net: { enable_ipv4: true, enable_ipv6: false } })) as any).server;
    servers.push(s.id);
    vms.push({ id: s.id, ip: s.public_net.ipv4.ip, n });
    ips.push(s.public_net.ipv4.ip);
  }
  log(`VMs ${TYPE}@${loc}: ${vms.map((v) => `vm${v.n} ${v.ip}`).join(', ')}`);
  for (const v of vms) await until(`ssh ${v.ip}`, () => (on(v.ip, 'test -f /root/ready && echo y') === 'y'), 600_000);

  // Same tarball for all; the installer is run from it with the README's flags.
  const tar = spawnSync('tar', ['--no-xattrs', '--exclude=node_modules', '--exclude=test-results', '--exclude=docs/data', '--exclude=bench/hetzner/out-*', '-czf', '-', '.'], { cwd: ROOT, maxBuffer: 512 << 20 });
  if (tar.status !== 0) throw new Error(`tar: ${tar.stderr}`);
  for (const v of vms) on(v.ip, 'mkdir -p /root/ngd-src && tar xzf - -C /root/ngd-src 2>/dev/null', tar.stdout);
  const gateways = vms.map((v) => `node-${v.n}=http://${v.ip}:7400`).join(',');
  const routers = vms.map((v) => `router-${v.n}=http://${v.ip}:7300`).join(',');
  const routerUrls = vms.map((v) => `http://${v.ip}:7300`).join(',');
  const t0 = Date.now();
  const results = await Promise.all(vms.map((v) => new Promise<{ ip: string; code: number | null; out: string }>((res) => {
    const peers = vms.filter((o) => o !== v).map((o) => `node-${o.n}=${o.n}@${o.ip}`).join(',');
    const args = `--role all --node-id node-${v.n} --index ${v.n} --addr ${v.ip} --peers ${peers} --router ${routerUrls} --router-id router-${v.n} --routers ${routers} --gateways ${gateways} --cluster-token ${CLUSTER_TOKEN}`;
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
    check(on(v.ip, 'systemctl is-active ngd-router') === 'active', `ngd-router active on ${v.ip}`);
    check(on(v.ip, `grep -c 'acknowledged bytes at its head' "$(command -v criu)" || true`) !== '0', `CRIU on ${v.ip} carries the soccr fix`);
  }
  const down = new Set<string>();
  const live = () => vms.filter((v) => !down.has(v.ip));
  const routerOn = (ip: string, path: string, method = 'GET', body?: unknown) => {
    const out = on(ip, `curl -sS -m 120 -X ${method} -H 'authorization: Bearer ${CLUSTER_TOKEN}' -H 'content-type: application/json' ${body ? `--data '${JSON.stringify(body)}'` : ''} http://127.0.0.1:7300${path}`);
    return out ? JSON.parse(out) : undefined;
  };
  // Ask any live router; followers forward to the leader.
  const router = (path: string, method = 'GET', body?: unknown) => {
    let last: unknown;
    for (const v of live()) {
      try {
        const r = routerOn(v.ip, path, method, body);
        if (r && (r.error === 'NO_LEADER' || r.error === 'UNREACHABLE')) { last = new Error(r.message); continue; }
        return r;
      } catch (e) { last = e; }
    }
    throw last ?? new Error('no router answered');
  };
  // The one router that serves (exactly one, or none while an election runs).
  const leaderId = () => {
    const st = live().map((v) => { try { return routerOn(v.ip, '/raft/status'); } catch { return undefined; } }).filter(Boolean) as any[];
    const serving = st.filter((s) => s.serving);
    return serving.length === 1 ? (serving[0].id as string) : undefined;
  };
  const lid0 = await until('one router leads', leaderId);
  log(`router leader: ${lid0}`);
  const nodes = await until('three nodes registered', () => { const n = router('/nodes') as any[]; return n?.length === 3 && n.every((x) => x.status === 'ALIVE') && n; });
  log(`nodes: ${JSON.stringify(nodes.map((n: any) => ({ id: n.id, status: n.status })))}`);
  for (const v of vms) {
    const caps = on(v.ip, `journalctl -u ngd-node -o cat | grep '"agent.capabilities"' | tail -1`);
    check(/"checkpoint":\{"ok":true/.test(caps) && /"soccrFix":true/.test(caps), `checkpoint driver healthy with soccrFix on ${v.ip}`);
  }

  // Deploy through a follower router: it forwards to the leader.
  const follower = vms.find((v) => `router-${v.n}` !== lid0)!;
  routerOn(follower.ip, '/workloads', 'POST', { id: WID, name: WID, command: ['/bin/sh', '-c', 'i=0; while :; do i=$((i+1)); echo $i >> count.log; sleep 0.2; done'], redundancy: 2 });
  const wl = () => router(`/workloads/${WID}`) as any;
  const activeOn = (w: any) => w?.replicas?.find?.((r: any) => r.state === 'ACTIVE')?.nodeId as string | undefined;
  const standbyOn = (w: any) => w?.replicas?.find?.((r: any) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null)?.nodeId as string | undefined;
  let w = await until('workload ACTIVE with a standby', () => { const x = wl(); return activeOn(x) && standbyOn(x) && x; });
  log(`workload: ACTIVE on ${activeOn(w)}, standby on ${standbyOn(w)}`);
  const vmOf = (node: string) => vms.find((v) => `node-${v.n}` === node)!;
  const counter = (n: string) => Number(on(vmOf(n).ip, `f=$(find /var/lib/ngd -path '*${WID}/cwd/count.log' | head -1); tail -1 "$f"`));
  await sleep(5000);
  const c0 = counter(activeOn(w)!);
  check(c0 > 5, `counter running on ${activeOn(w)} (${c0})`);

  // Live move to the standby's node.
  const to = standbyOn(w)!;
  router(`/workloads/${WID}/move`, 'POST', { to });
  w = await until(`ACTIVE on ${to}`, () => { const x = wl(); return activeOn(x) === to && x; });
  await sleep(3000);
  const c1 = counter(to);
  check(c1 > c0, `after move to ${to}: counter continued ${c0} -> ${c1} (no restart)`);

  // Worst case: power off the VM that runs both the leader router and the ACTIVE workload.
  const lid = await until('router leader', leaderId);
  const victim = vms.find((v) => `router-${v.n}` === lid)!;
  const victimNode = `node-${victim.n}`;
  if (activeOn(w) !== victimNode) {
    router(`/workloads/${WID}/move`, 'POST', { to: victimNode });
    w = await until(`ACTIVE on ${victimNode}`, () => { const x = wl(); return activeOn(x) === victimNode && x; });
  }
  await until('standby in sync on another node', () => { const s = standbyOn(wl()); return !!s && s !== victimNode; });
  check(leaderId() === lid, `${lid} leads and ${victimNode} runs the workload, both on vm${victim.n} (${victim.ip})`);
  await sleep(3000);
  const c2 = counter(victimNode);
  const tKill = Date.now();
  await api('POST', `/servers/${victim.id}/actions/poweroff`);
  down.add(victim.ip);
  log(`vm${victim.n} powered off (no shutdown): leader router ${lid} and ACTIVE ${victimNode} gone at once`);
  const lid2 = await until('a new router leader', () => { const l = leaderId(); return l && l !== lid && l; }, 60_000);
  const electMs = Date.now() - tKill;
  w = await until('failover to a surviving node', () => { const x = wl(); const a = activeOn(x); return a && a !== victimNode && x; }, 120_000);
  const failoverMs = Date.now() - tKill;
  const now = activeOn(w)!;
  await sleep(3000);
  const c3 = counter(now);
  check(c3 > 0 && c3 + 50 >= c2, `new leader ${lid2} after ${electMs} ms; workload on ${now} after ${failoverMs} ms, counter ${c2} at power-off -> ${c3} (state kept)`);
  await sleep(3000);
  check(counter(now) > c3, `workload keeps running on ${now}`);
  check((router('/nodes') as any[]).find((n) => n.id === victimNode)?.status === 'DEAD', `${victimNode} marked DEAD by the new leader`);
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
