// Unprivileged unit tests for the Phase 3/4 pieces: image page-deltas, the checkpointability
// preflight, NAT/fabric renderers, provider floating-IP drivers, stale-netns recovery and the
// Firecracker driver (against a fake API — no /dev/kvm needed).
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { HetznerFloatingIpDriver } from '@ngd/router';
import {
  applyDelta,
  BaseMismatchError,
  bootArgs,
  ImageCorruptError,
  verifyImage,
  changedPages,
  encodeDelta,
  CriuCheckpointDriver,
  defaultGateway,
  ensureGatewayNs,
  FirecrackerCheckpointDriver,
  NftFirewallDriver,
  pidExited,
  renderFenceTable,
  renderHoldTable,
  guestMac,
  imageSeq,
  markImage,
  PAGE,
  parseEgress,
  peekDelta,
  preflight,
  RecordingExec,
  renderFabricTable,
  renderFloatingNat,
  type FirecrackerApi,
  type ProcReader,
} from '@ngd/linux';

const tmp = () => mkdtempSync(join(tmpdir(), 'ngd-p34-'));
const pages = (n: number, fill: (i: number) => number) => Buffer.concat(Array.from({ length: n }, (_, i) => Buffer.alloc(PAGE, fill(i))));

test('image delta: only changed pages travel; the standby converges byte-for-byte', async () => {
  const a = tmp();
  const b = tmp();
  const sb = tmp();
  try {
    writeFileSync(join(a, 'pages-1.img'), pages(64, (i) => i));
    writeFileSync(join(a, 'core-1.img'), 'core v1');
    markImage(a, 1);
    const full = await encodeDelta({ dir: a, seq: 1 });
    assert.equal(full.full, true);
    await applyDelta(sb, full.data);
    assert.equal(imageSeq(sb), 1);

    const p2 = pages(65, (i) => i); // grew by a page
    p2.fill(0xee, 10 * PAGE, 11 * PAGE);
    p2[40 * PAGE + 7] = 0x01;
    writeFileSync(join(b, 'pages-1.img'), p2);
    writeFileSync(join(b, 'core-1.img'), 'core v2');
    const d = await encodeDelta({ dir: b, seq: 2, prevDir: a, base: 1 });
    assert.equal(d.full, false);
    assert.equal(d.changedPages, 3, 'pages 10, 40 and the new page 64');
    assert.ok(d.bytes < full.bytes);
    assert.deepEqual(await peekDelta(d.data), { seq: 2, base: 1 });
    await applyDelta(sb, d.data);
    assert.equal(imageSeq(sb), 2);
    assert.deepEqual(readFileSync(join(sb, 'pages-1.img')), p2);
    assert.equal(readFileSync(join(sb, 'core-1.img'), 'utf8'), 'core v2');

    // A standby that does not hold the base refuses (the sender then re-sends a full delta).
    const other = tmp();
    await assert.rejects(applyDelta(other, d.data), /base mismatch/);
    rmSync(other, { recursive: true, force: true });
  } finally {
    for (const d of [a, b, sb]) rmSync(d, { recursive: true, force: true });
  }
});

test('image integrity: a standby whose base silently differs never acks a wrong image; corruption at rest is caught before restore', async () => {
  const a = tmp();
  const b = tmp();
  const sb = tmp();
  try {
    writeFileSync(join(a, 'pages-1.img'), pages(16, (i) => i));
    writeFileSync(join(a, 'core-1.img'), 'core v1');
    await applyDelta(sb, (await encodeDelta({ dir: a, seq: 1 })).data);
    verifyImage(sb);

    // Bit rot in the standby's base (RAM, a bad earlier apply): same seq, different bytes.
    const rotted = readFileSync(join(sb, 'pages-1.img'));
    rotted[3 * PAGE + 5] ^= 0xff;
    writeFileSync(join(sb, 'pages-1.img'), rotted);
    assert.throws(() => verifyImage(sb), ImageCorruptError, 'caught at rest (checked before every restore)');

    // The next page diff does not touch page 3, so applying it alone would "succeed".
    const p2 = pages(16, (i) => i);
    p2.fill(0xaa, 9 * PAGE, 10 * PAGE);
    writeFileSync(join(b, 'pages-1.img'), p2);
    writeFileSync(join(b, 'core-1.img'), 'core v2');
    const d = await encodeDelta({ dir: b, seq: 2, prevDir: a, base: 1 });
    assert.equal(d.full, false);
    await assert.rejects(applyDelta(sb, d.data), BaseMismatchError, 'refused as a base mismatch: the sender resends the full image');
    assert.equal(imageSeq(sb), null, 'and the half-applied image is never restorable');

    const full = await encodeDelta({ dir: b, seq: 2 });
    await applyDelta(sb, full.data);
    assert.equal(imageSeq(sb), 2);
    assert.deepEqual(readFileSync(join(sb, 'pages-1.img')), p2);
    verifyImage(sb);

  } finally {
    for (const d of [a, b, sb]) rmSync(d, { recursive: true, force: true });
  }
});

test('image delta: microVM memory (vm.mem) is page-diffed too', async () => {
  assert.deepEqual(changedPages(pages(4, () => 0), pages(4, (i) => (i === 2 ? 1 : 0))), [2]);
  const a = tmp();
  const b = tmp();
  try {
    writeFileSync(join(a, 'vm.mem'), pages(32, () => 0));
    writeFileSync(join(a, 'vm.state'), 'state');
    const m = pages(32, () => 0);
    m[5 * PAGE] = 9;
    writeFileSync(join(b, 'vm.mem'), m);
    writeFileSync(join(b, 'vm.state'), 'state2');
    const d = await encodeDelta({ dir: b, seq: 2, prevDir: a, base: 1 });
    assert.equal(d.changedPages, 1);
    assert.equal(d.totalPages, 32);
  } finally {
    rmSync(a, { recursive: true, force: true });
    rmSync(b, { recursive: true, force: true });
  }
});

test('preflight: walks the whole process tree and rejects io_uring / GPU / KVM fds', () => {
  const fds: Record<number, string[]> = {
    1: ['/dev/null', 'socket:[123]', 'pipe:[9]'],
    7: ['anon_inode:[io_uring]'],
    9: ['/dev/nvidia0', '/dev/kvm'],
  };
  const kids: Record<number, number[]> = { 1: [7], 7: [9] };
  const proc: ProcReader = { fds: (p) => fds[p] ?? [], children: (p) => kids[p] ?? [] };
  const v = preflight(1, proc);
  assert.deepEqual(
    v.map((x) => [x.pid, x.fd]),
    [
      [7, 'anon_inode:[io_uring]'],
      [9, '/dev/nvidia0'],
      [9, '/dev/kvm'],
    ],
  );
  assert.deepEqual(preflight(1, { fds: () => ['socket:[1]'], children: () => [] }), []);
});

test('floating-IP NAT: VIP <-> public IP maps, never NAT on the mesh', () => {
  const t = renderFloatingNat([{ vip: '10.99.0.2', publicIp: '203.0.113.10' }]);
  assert.match(t, /10\.99\.0\.2 : 203\.0\.113\.10/);
  assert.match(t, /203\.0\.113\.10 : 10\.99\.0\.2/);
  assert.match(t, /oifname != "wg0"/);
  assert.deepEqual(parseEgress('floating:10.99.0.2=203.0.113.10'), { floating: [{ vip: '10.99.0.2', publicIp: '203.0.113.10' }] });
  assert.equal(parseEgress(undefined), 'masquerade');
  assert.equal(parseEgress('routed'), 'routed');
  assert.throws(() => parseEgress('floating:10.99.0.2'), /bad floating/);
  assert.throws(() => parseEgress('bgp'), /unknown/);
});

test('dev fabric: anti-spoofing keyed on (VIP, owner MAC)', () => {
  const t = renderFabricTable();
  assert.match(t, /set owners/);
  assert.match(t, /ipv4_addr \. ether_addr/);
  assert.match(t, /drop/);
});

test('Hetzner floating IP: assign, poll the action, fail on unmapped ids or API errors', async () => {
  const calls: string[] = [];
  let polls = 0;
  const fake = async (url: string | URL | Request, init?: RequestInit) => {
    const u = String(url);
    calls.push(`${init?.method} ${u.replace('https://api.hetzner.cloud/v1', '')} ${init?.body ?? ''}`);
    assert.equal((init?.headers as Record<string, string>).authorization, 'Bearer tok');
    if (u.endsWith('/floating_ips/42/actions/assign')) return Response.json({ action: { id: 77, status: 'running' } }, { status: 201 });
    if (u.endsWith('/actions/77')) return Response.json({ action: { id: 77, status: ++polls < 2 ? 'running' : 'success' } });
    return Response.json({ error: { code: 'not_found', message: 'x' } }, { status: 404 });
  };
  const d = new HetznerFloatingIpDriver({ token: 'tok', floatingIps: { '10.99.0.2': 42 }, servers: { 'node-1': 1001 }, fetch: fake as typeof fetch, pollMs: 1 });
  await d.assign({ workloadId: 'w', vip: '10.99.0.2', nodeId: 'node-1' });
  assert.deepEqual(calls, ['POST /floating_ips/42/actions/assign {"server":1001}', 'GET /actions/77 ', 'GET /actions/77 ']);
  await assert.rejects(d.assign({ workloadId: 'w', vip: '10.99.0.9', nodeId: 'node-1' }), /no Hetzner floating IP mapped/);
  await assert.rejects(d.assign({ workloadId: 'w', vip: '10.99.0.2', nodeId: 'node-9' }), /no Hetzner server mapped/);
  const broken = new HetznerFloatingIpDriver({ token: 'tok', floatingIps: { '10.99.0.2': 5 }, servers: { 'node-1': 1 }, fetch: fake as typeof fetch });
  await assert.rejects(broken.assign({ workloadId: 'w', vip: '10.99.0.2', nodeId: 'node-1' }), /not_found/);
});

test('provisioning after a reboot: stale /run/netns entries are dropped and recreated', async () => {
  const x = new RecordingExec();
  x.responses.push({ match: /^ip netns list$/, out: 'ngd-gw-ns\nngd-wk-old (id: 3)\nother\n' });
  x.failures.push(/^ip -n ngd-gw-ns link show lo$/, /^ip -n ngd-wk-old link show lo$/, /^ip link show ngd-gw0$/);
  await ensureGatewayNs(x, { nodeId: 'node-1', index: 1, egress: 'routed' });
  const l = x.lines();
  assert.ok(l.includes('ip netns del ngd-gw-ns'));
  assert.ok(l.includes('ip netns del ngd-wk-old'));
  assert.ok(!l.includes('ip netns del other'), 'foreign namespaces are never touched');
  assert.ok(l.indexOf('ip netns add ngd-gw-ns') > l.indexOf('ip netns del ngd-gw-ns'));
  assert.ok(l.some((c) => c.startsWith('ip link add ngd-gw0 type veth')));
});

function fakeFirecracker() {
  const calls: string[] = [];
  const state = { paused: false };
  const mem = randomBytes(16 * PAGE); // incompressible guest memory
  const api = (sock: string): FirecrackerApi => ({
    async get() {
      return { state: state.paused ? 'Paused' : 'Running' };
    },
    async put(path, body) {
      calls.push(`PUT ${path} ${JSON.stringify(body)}`);
      const b = body as Record<string, string>;
      if (path === '/snapshot/create') {
        assert.ok(state.paused, 'snapshots are only taken of a paused VM');
        mem[calls.length * 7] = calls.length & 255; // one page changes between snapshots
        writeFileSync(b.mem_file_path!, mem);
        writeFileSync(b.snapshot_path!, `vmstate from ${sock}`);
      }
    },
    async patch(path, body) {
      calls.push(`PATCH ${path} ${JSON.stringify(body)}`);
      state.paused = (body as { state: string }).state === 'Paused';
    },
  });
  return { calls, api, state };
}

test('firecracker driver: capability probe without /dev/kvm reports the fallback', async () => {
  const x = new RecordingExec();
  x.responses.push({ match: /--version/, out: 'Firecracker v1.10.1\n' });
  const d = new FirecrackerCheckpointDriver({ exec: x, kernel: '/k', rootfs: '/r', exists: (p) => p !== '/dev/kvm' });
  const r = await d.check();
  assert.equal(r.ok, false);
  assert.match(String(r.details.kvm), /use the criu driver/);
  const ok = await new FirecrackerCheckpointDriver({ exec: x, kernel: '/k', rootfs: '/r', exists: () => true }).check();
  assert.equal(ok.ok, true);
  assert.equal(ok.details.firecracker, 'Firecracker v1.10.1');
});

test('firecracker driver: boot → checkpoint (barrier while paused) → standby restore', async () => {
  const root = tmp();
  const x = new RecordingExec();
  x.responses.push({ match: /addr show dev eth0/, out: '2: eth0    inet 10.99.0.7/32 scope global eth0\n' });
  const fc = fakeFirecracker();
  const spawned: string[][] = [];
  const killed: number[] = [];
  let pid = 100;
  const mk = (sub: string) =>
    new FirecrackerCheckpointDriver({
      exec: x,
      kernel: '/vmlinux',
      rootfs: '/rootfs.ext4',
      imageRoot: join(root, sub, 'img'),
      runRoot: join(root, sub, 'run'),
      api: fc.api,
      spawn: (c, a) => (spawned.push([c, ...a]), { pid: ++pid }),
      killPid: (p) => void killed.push(p),
    });
  try {
    const primary = mk('a');
    const standby = mk('b');
    const spec = { id: 'w1', name: 'w1', command: ['node', 'app.js', "it's"], redundancy: 2 } as never;
    await primary.prepareStandby(spec);
    await standby.prepareStandby(spec);
    await primary.coldStart(spec);
    assert.deepEqual(spawned[0]!.slice(0, 2), ['nsenter', '--net=/run/netns/ngd-wk-w1']);
    const boot = fc.calls.find((c) => c.startsWith('PUT /boot-source'))!;
    assert.match(boot, /ip=10\.99\.0\.7::169\.254\.99\.1:255\.255\.255\.255::eth0:off/);
    assert.ok(fc.calls.some((c) => c.includes('"is_read_only":true')), 'rootfs is shared and immutable');
    assert.ok(x.lines().includes('[ngd-wk-w1] ip link set tap0 master br0'));
    assert.ok(x.lines().includes('[ngd-wk-w1] ip addr flush dev eth0'), 'the VIP moves into the guest');

    let pausedAtBarrier: boolean | null = null;
    const d1 = await primary.preDump('w1', { onFrozen: () => (pausedAtBarrier = fc.state.paused) });
    assert.equal(pausedAtBarrier, true, 'egress barrier is taken while the vCPUs are stopped');
    assert.equal(fc.state.paused, false, 'pre-dump resumes the guest');
    const d2 = await primary.preDump('w1');
    assert.ok(d2.bytes < d1.bytes, 'second checkpoint ships only changed guest pages');
    await standby.applyDelta(d1);
    await standby.applyDelta(d2);
    assert.equal(standby.hasImage('w1'), true);

    const fin = await primary.finalDump('w1');
    assert.ok(killed.includes(101), 'final dump stops the VMM');
    await standby.applyDelta(fin);
    const r = await standby.restore('w1');
    assert.equal(r.resumedFromSeq, 3);
    const load = fc.calls.filter((c) => c.startsWith('PUT /snapshot/load')).at(-1)!;
    assert.match(load, /"backend_type":"File"/);
    assert.match(load, /"resume_vm":true/);
    assert.match(load, /img-3\/vm\.state/, 'restores from a private copy, never the delta target');
    assert.ok(x.lines().some((l) => /^cp -a --reflink=auto .*standby .*img-3$/.test(l)));
    await standby.kill('w1');
    assert.equal(existsSync(join(root, 'b', 'img', 'w1')), false);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('firecracker helpers: shell-safe boot command line, stable locally administered MAC', () => {
  const args = bootArgs('10.99.0.2', ['sh', '-c', "echo 'hi' && sleep 1"]);
  const cmd = Buffer.from(/ngd\.cmd=(\S+)/.exec(args)![1]!, 'base64').toString();
  assert.equal(cmd, `sh -c 'echo '\\''hi'\\'' && sleep 1'`);
  assert.equal(guestMac('w1'), guestMac('w1'));
  assert.notEqual(guestMac('w1'), guestMac('w2'));
  assert.match(guestMac('w1'), /^06:00(:[0-9a-f]{2}){4}$/);
});

// ── internal connections (workload <-> workload) and app crashes ──

test('fence + hold rules judge only the local side, so replies from a VIP ACTIVE elsewhere pass; uplink hairpins are dropped', () => {
  const f = renderFenceTable('node-1', [
    { workloadId: 'srv', vip: '10.99.0.3', epoch: 4, activeNodeId: 'node-2' }, // ACTIVE elsewhere
    { workloadId: 'cli', vip: '10.99.0.2', epoch: 2, activeNodeId: 'node-1' },
  ]);
  assert.match(f, /iifname "ngd-up" oifname "ngd-up" counter drop comment "ngd:hairpin"/);
  assert.match(f, /iifname != "ngd-up" ip saddr 10\.99\.0\.0\/16 jump egress/);
  assert.match(f, /oifname != "ngd-up" ip daddr 10\.99\.0\.0\/16 jump ingress/);
  // The hairpin drop comes before any accept path.
  assert.ok(f.indexOf('ngd:hairpin') < f.indexOf('jump egress'));
  const h = renderHoldTable([{ workloadId: 'cli', vip: '10.99.0.2', veth: 'nkaaaa', queue: 1001, locked: false, epoch: 2 }]);
  assert.match(h, /iifname != "ngd-up" ip saddr 10\.99\.0\.0\/16 counter drop comment "ngd:unknown"/);
});

test('gateway withdraws the VIP route when another node is admitted (keeps it for its own fence and for pause locks)', async () => {
  const x = new RecordingExec();
  const fw = new NftFirewallDriver('node-1', x);
  await fw.applyFence({ workloadId: 'srv', vip: '10.99.0.3', epoch: 1, activeNodeId: 'node-1' , revokedNodeIds: [] });
  await fw.applyFence({ workloadId: 'srv', vip: '10.99.0.3', epoch: 2, activeNodeId: null , revokedNodeIds: [] });
  assert.ok(!x.lines().some((l) => l.includes('route del')), 'own fence or network-lock: the VIP stays terminated here');
  await fw.applyFence({ workloadId: 'srv', vip: '10.99.0.3', epoch: 3, activeNodeId: 'node-2' , revokedNodeIds: [] });
  assert.equal(x.lines().at(-1), '[ngd-gw-ns] ip route del 10.99.0.3/32');
  // A failed nft transaction must not touch routes.
  x.failures.push(/nft/);
  const before = x.calls.length;
  await assert.rejects(fw.applyFence({ workloadId: 'srv', vip: '10.99.0.3', epoch: 4, activeNodeId: 'node-3' , revokedNodeIds: [] }));
  assert.ok(!x.lines().slice(before).some((l) => l.includes('route')));
});

test('routed egress: VIP traffic leaving ngd-gw-ns is policy-routed to the provider, never back in', async () => {
  const x = new RecordingExec();
  x.responses.push({ match: /^ip -4 route show default/, out: 'default via 172.31.0.1 dev eth0\n' });
  await ensureGatewayNs(x, { nodeId: 'node-1', index: 1, egress: 'routed' });
  let l = x.lines();
  assert.ok(l.includes('ip route replace default via 172.31.0.1 table 199'), 'defaults to the host gateway');
  assert.ok(l.includes('ip rule add pref 199 iif ngd-gw0 to 10.99.0.0/16 lookup 199'));
  assert.ok(l.indexOf('ip rule del pref 199') < l.indexOf('ip rule add pref 199 iif ngd-gw0 to 10.99.0.0/16 lookup 199'), 'idempotent re-run');

  const y = new RecordingExec();
  await ensureGatewayNs(y, { nodeId: 'node-1', index: 1, egress: 'routed', vipNexthop: '172.31.0.100' });
  assert.ok(y.lines().includes('ip route replace default via 172.31.0.100 table 199'));
  await assert.rejects(ensureGatewayNs(new RecordingExec(), { nodeId: 'n', index: 1, egress: 'routed', vipNexthop: '172.31.0' }), /IPv4/);

  const z = new RecordingExec();
  await ensureGatewayNs(z, { nodeId: 'node-1', index: 1, egress: { floating: [{ vip: '10.99.0.2', publicIp: '203.0.113.10' }] } });
  l = z.lines();
  assert.ok(!l.some((c) => c.startsWith('ip rule add')), 'floating IPs: workloads dial each other by public IP through the provider');
  assert.equal(defaultGateway('default via 10.0.0.1 dev ens3 proto dhcp'), '10.0.0.1');
  assert.equal(defaultGateway(''), undefined);
});

test('floating-IP DNAT only applies to traffic from the provider (a local workload dialing a public IP leaves the node)', () => {
  const t = renderFloatingNat([{ vip: '10.99.0.2', publicIp: '203.0.113.10' }]);
  assert.match(t, /iifname != "ngd-gw0" dnat to ip daddr map/);
});

test('process-exit detection: gone or zombie = exited; running/stopped/frozen = alive', () => {
  const stat = (state: string) => () => `42 (node (worker) x) ${state} 1 42 42 0 -1`;
  assert.equal(pidExited(42, stat('R')), false);
  assert.equal(pidExited(42, stat('S')), false);
  assert.equal(pidExited(42, stat('T')), false, 'frozen for a dump is not an exit');
  assert.equal(pidExited(42, stat('Z')), true);
  assert.equal(pidExited(42, () => { throw new Error('ENOENT'); }), true);
  const d = new CriuCheckpointDriver({ exec: new RecordingExec(), pidExited: () => true });
  assert.equal(d.exited('nothing-here'), false, 'not running here is not an exit');
});

test('CRIU disk state: the working directory is captured while frozen, shipped with the checkpoint, and unpacked before restore', async () => {
  const root = mkdtempSync(join(tmpdir(), 'ngd-fs-'));
  const imageRoot = join(root, 'img');
  const workRoot = join(root, 'wk');
  class FakeCriu extends RecordingExec {
    override async run(cmd: string, args: string[], opts?: { netns?: string; input?: string; allowFail?: boolean }) {
      const out = await super.run(cmd, args, opts);
      if (cmd === 'nsenter' && args.includes('restore')) writeFileSync(args[args.indexOf('--pidfile') + 1]!, '4242');
      if (cmd === 'nsenter' && args.includes('dump')) {
        const dir = args[args.indexOf('-D') + 1]!;
        writeFileSync(join(dir, 'pages-1.img'), Buffer.alloc(8192, 1));
        writeFileSync(join(dir, 'fs-cwd.tar'), 'TAR'.repeat(5000)); // what the post-dump hook writes
      }
      return out;
    }
  }
  const exec = new FakeCriu();
  const d = new CriuCheckpointDriver({ exec, imageRoot, workRoot, proc: { fds: () => [], children: () => [] }, pidExited: () => false });
  try {
    await d.prepareStandby({ id: 'w1', name: 'w1', command: ['x'], redundancy: 2, maxDelayMs: 1000 });
    const sb = join(imageRoot, 'w1', 'standby');
    mkdirSync(sb, { recursive: true });
    writeFileSync(join(sb, 'fs-cwd.tar'), 'x');
    markImage(sb, 3);
    writeFileSync(join(workRoot, 'w1', 'cwd', 'stale.db'), 'written after checkpoint 3 by a since-fenced ACTIVE');

    assert.equal((await d.restore('w1')).resumedFromSeq, 3);
    assert.equal(existsSync(join(workRoot, 'w1', 'cwd', 'stale.db')), false, 'disk state newer than the checkpoint is discarded');
    let lines = exec.lines();
    const untar = lines.findIndex((l) => /^tar --numeric-owner -xpf \S+\/standby\/fs-cwd\.tar -C \S+\/wk\/w1\/cwd$/.test(l));
    const restore = lines.findIndex((l) => / criu restore /.test(l));
    assert.ok(untar >= 0 && untar < restore, `directory unpacked before criu restore:\n${lines.join('\n')}`);

    await d.preDump('w1');
    lines = exec.lines();
    const dump = lines.find((l) => / criu dump /.test(l))!;
    const m = / --action-script (\S+\/wk\/w1\/ngd-fs-hook\.sh) /.exec(dump);
    assert.ok(m, dump);
    const hook = readFileSync(m[1]!, 'utf8');
    assert.match(hook, /\[ "\$CRTOOLS_SCRIPT_ACTION" = post-dump \] \|\| exit 0/, 'runs only at post-dump (tree still frozen)');
    assert.match(hook, /exec tar --sort=name --numeric-owner -C '\S+\/wk\/w1\/cwd' -cf '\S+\/img-4\/fs-cwd\.tar' \./);

    const full = await d.fullDelta('w1');
    const other = join(root, 'peer');
    await applyDelta(other, full.data);
    assert.equal(readFileSync(join(other, 'fs-cwd.tar'), 'utf8'), 'TAR'.repeat(5000), 'standbys receive the directory with the memory image');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('capability check: a CRIU build without the soccr fix is refused unless explicitly allowed', async () => {
  const stock = new RecordingExec();
  stock.failures = [/acknowledged bytes at its head/];
  const r = await new CriuCheckpointDriver({ exec: stock }).check();
  assert.equal(r.ok, false);
  assert.equal(r.details.soccrFix, false);
  assert.match(String(r.details.soccrFixHint), /build-criu\.sh/);
  const allowed = await new CriuCheckpointDriver({ exec: stock, allowStockCriu: true }).check();
  assert.equal(allowed.details.soccrFix, false);
  assert.equal(allowed.ok, true, 'NGD_ALLOW_STOCK_CRIU=1 accepts it (no-TCP workloads)');
  const fixed = await new CriuCheckpointDriver({ exec: new RecordingExec() }).check();
  assert.equal(fixed.details.soccrFix, true);
  assert.equal(fixed.ok, true);
});

test('CRIU kill: also sweeps every process left in the workload netns (a copy whose PID tracking was lost cannot survive)', async () => {
  const alive = new Set([4242, 4243]);
  const killed: number[] = [];
  class NsExec extends RecordingExec {
    override async run(cmd: string, args: string[], opts: { netns?: string; input?: string; allowFail?: boolean } = {}) {
      await super.run(cmd, args, opts);
      return cmd === 'ip' && args[0] === 'netns' && args[1] === 'pids' ? [...alive].join('\n') + '\n' : '';
    }
  }
  const warnings: string[] = [];
  const log = { debug() {}, info() {}, warn: (e: string) => void warnings.push(e), error: (e: string) => void warnings.push(e) } as never;
  const d = new CriuCheckpointDriver({
    exec: new NsExec(),
    imageRoot: mkdtempSync(join(tmpdir(), 'ngd-kill-')),
    log,
    pidExited: (p) => !alive.has(p),
    killPid: (p) => {
      killed.push(p);
      alive.delete(p);
    },
  });
  await d.kill('w1'); // nothing tracked (e.g. the entry was lost): the netns sweep still finds both
  assert.deepEqual(killed.sort(), [4242, 4243]);
  assert.deepEqual(warnings, ['criu.kill_untracked', 'criu.kill_untracked']);
  killed.length = 0;
  await d.kill('w1'); // idempotent: nothing left
  assert.deepEqual(killed, []);
});
