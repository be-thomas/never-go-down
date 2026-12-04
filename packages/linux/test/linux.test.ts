// Unprivileged unit tests (run on macOS): renderers, the NFQUEUE holder protocol and the
// drivers' command sequences, with a fake helper process and a recording exec.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { PassThrough } from 'node:stream';
import { test } from 'node:test';
import type { ChildProcess } from 'node:child_process';
import {
  atomicReplace,
  conntrackdPort,
  LinuxNetworkDriver,
  NfqueueHolder,
  NftFirewallDriver,
  parseCounters,
  RealExec,
  RecordingExec,
  renderConntrackdConf,
  renderFenceTable,
  renderHoldTable,
  renderWireguardConf,
  wkVeth,
  type SpawnFn,
} from '@ngd/linux';

/** In-memory stand-in for native/ngd-nfq (same line protocol). */
class FakeNfq extends EventEmitter {
  stdin = new PassThrough();
  stdout = new PassThrough();
  received: string[] = [];
  args: string[];
  private nextId = 1;
  exited = false;
  constructor(args: string[]) {
    super();
    this.args = args;
    this.stdin.setEncoding('utf8');
    this.stdin.on('data', (d: string) => {
      for (const l of d.split('\n').filter(Boolean)) this.received.push(l);
    });
    this.stdin.on('end', () => this.exit(0));
    setImmediate(() => this.stdout.write(`R ${args.at(-1)}\n`));
  }
  packet(n = 1, mark = 0, len = 100, flags = 0x18) {
    for (let i = 0; i < n; i++) this.stdout.write(`P ${this.nextId++} ${mark} ${len} ${flags}\n`);
  }
  exit(code: number) {
    if (this.exited) return;
    this.exited = true;
    this.emit('exit', code);
  }
  kill() {
    this.exit(137);
    return true;
  }
}

function fakeSpawner() {
  const procs: FakeNfq[] = [];
  const spawn: SpawnFn = (cmd, args) => {
    const p = new FakeNfq([cmd, ...args]);
    procs.push(p);
    return p as unknown as ChildProcess;
  };
  return { spawn, procs };
}

const tick = () => new Promise((r) => setTimeout(r, 5));

test('fence table: admit only (self, epoch mark), stale/locked/fenced/unfenced are counter drop', () => {
  const t = renderFenceTable('node-1', [
    { workloadId: 'b', vip: '10.99.0.3', epoch: 4, activeNodeId: null },
    { workloadId: 'a', vip: '10.99.0.2', epoch: 7, activeNodeId: 'node-1' },
    { workloadId: 'c', vip: '10.99.0.4', epoch: 2, activeNodeId: 'node-2' },
  ]);
  assert.match(t, /^table inet ngd_fence\ndelete table inet ngd_fence\ntable inet ngd_fence \{/);
  assert.match(t, /type filter hook forward priority 10;/);
  assert.match(t, /ip saddr 10\.99\.0\.2 meta mark 7 counter return comment "ngd:a:admit:e7"\n\s+ip saddr 10\.99\.0\.2 counter drop comment "ngd:a:stale"/);
  assert.match(t, /ip saddr 10\.99\.0\.3 counter drop comment "ngd:b:locked"/);
  assert.match(t, /ip daddr 10\.99\.0\.3 counter drop comment "ngd:b:locked-in"/);
  assert.match(t, /ip saddr 10\.99\.0\.4 counter drop comment "ngd:c:fenced"/);
  assert.match(t, /counter drop comment "ngd:unfenced"\n  \}/);
  assert.ok(t.indexOf('ngd:a:') < t.indexOf('ngd:b:'), 'deterministic order');
  // Fail closed with no fences at all.
  assert.match(renderFenceTable('node-1', []), /chain egress \{\n    counter drop comment "ngd:unfenced"/);
});

test('renderers reject injection and out-of-range values', () => {
  assert.throws(() => renderFenceTable('n', [{ workloadId: 'a"; flush ruleset', vip: '10.99.0.2', epoch: 1, activeNodeId: 'n' }]), /unsafe/);
  assert.throws(() => renderFenceTable('n', [{ workloadId: 'a', vip: '10.99.0.256', epoch: 1, activeNodeId: 'n' }]), /IPv4/);
  assert.throws(() => renderFenceTable('n', [{ workloadId: 'a', vip: '10.99.0.2', epoch: 2 ** 32, activeNodeId: 'n' }]), /32-bit/);
  assert.throws(() => renderHoldTable([{ workloadId: 'a', vip: '10.99.0.2', veth: 'x', queue: 70000, locked: false, epoch: 1 }]), /queue/);
});

test('hold table: unlocked = epoch mark + NFQUEUE without bypass; locked = drop both directions', () => {
  const t = renderHoldTable([
    { workloadId: 'a', vip: '10.99.0.2', veth: 'nkaaaa', queue: 1234, locked: false, epoch: 9 },
    { workloadId: 'b', vip: '10.99.0.3', veth: 'nkbbbb', queue: 1235, locked: true, epoch: 0 },
  ]);
  assert.match(t, /type filter hook prerouting priority -150;[^}]*iifname "nkaaaa" ip saddr 10\.99\.0\.2 meta mark set 9/);
  assert.match(t, /type filter hook forward priority 0;/);
  assert.match(t, /iifname "nkaaaa" ip saddr 10\.99\.0\.2 counter queue num 1234 comment "ngd:a:hold"/);
  assert.doesNotMatch(t, /bypass|fanout/);
  assert.match(t, /iifname "nkaaaa" counter drop comment "ngd:a:spoof"/);
  assert.match(t, /iifname "nkbbbb" counter drop comment "ngd:b:lock-out"\n\s+oifname "nkbbbb" counter drop comment "ngd:b:lock-in"/);
  assert.doesNotMatch(t, /nkbbbb" ip saddr .* meta mark set/);
  assert.match(t, /ip saddr 10\.99\.0\.0\/16 counter drop comment "ngd:unknown"/);
  assert.equal(atomicReplace('x', ['  chain c {', '  }']), 'table inet x\ndelete table inet x\ntable inet x {\n  chain c {\n  }\n}\n');
});

test('parseCounters reads nft -j counters by comment', () => {
  const json = JSON.stringify({
    nftables: [
      { metainfo: {} },
      { rule: { family: 'inet', table: 'ngd_fence', chain: 'egress', comment: 'ngd:a:stale', expr: [{ match: {} }, { counter: { packets: 12, bytes: 720 } }, { drop: null }] } },
      { rule: { comment: 'ngd:unfenced', expr: [{ counter: { packets: 0, bytes: 0 } }] } },
      { rule: { expr: [{ counter: { packets: 5, bytes: 1 } }] } },
    ],
  });
  const c = parseCounters(json);
  assert.deepEqual(c.get('ngd:a:stale'), { packets: 12, bytes: 720 });
  assert.equal(c.get('ngd:unfenced')?.packets, 0);
  assert.equal(c.size, 2);
});

test('WireGuard + conntrackd FTFW config generation', () => {
  const wg = renderWireguardConf({
    privateKey: 'cHJpdmF0ZWtleXByaXZhdGVrZXlwcml2YXRla2V5MDA=',
    peers: [{ nodeId: 'node-2', index: 2, publicKey: 'cHVibGlja2V5cHVibGlja2V5cHVibGlja2V5cHViMDA=', endpoint: '172.30.0.12' }],
  });
  assert.match(wg, /\[Peer\]\nPublicKey = cHVi.*\nEndpoint = 172\.30\.0\.12:51820\nAllowedIPs = 10\.98\.0\.2\/32, 10\.97\.2\.0\/24/);
  assert.throws(() => renderWireguardConf({ privateKey: 'x\nPostUp = rm -rf /', peers: [] }), /unsafe/);

  const c = renderConntrackdConf({ selfIndex: 1, peer: { nodeId: 'node-2', index: 2 }, runDir: '/run/ngd' });
  assert.match(c, /Mode FTFW \{/);
  assert.match(c, /IPv4_address 10\.97\.1\.2\n\s+IPv4_Destination_Address 10\.97\.2\.2/);
  assert.match(c, new RegExp(`Port ${conntrackdPort(1, 2)}`));
  assert.match(c, /Address Accept \{\n\s+IPv4_address 10\.99\.0\.0\/16/);
  assert.equal(conntrackdPort(1, 2), conntrackdPort(2, 1), 'both ends of a pair agree');
  assert.notEqual(conntrackdPort(1, 2), conntrackdPort(1, 3));
  assert.ok(conntrackdPort(253, 254) <= 65535);
  const all = new Set<number>();
  for (let a = 1; a <= 254; a++) for (let b = a + 1; b <= 254; b++) all.add(conntrackdPort(a, b));
  assert.equal(all.size, (254 * 253) / 2, 'unique per pair');
});

test('RealExec refuses to run privileged commands off Linux', () => {
  if (process.platform === 'linux') return;
  assert.throws(() => new RealExec(), /Linux-only/);
});

test('NFQUEUE holder: barrier = highest id seen, acceptBatch releases up to it, dropAll discards', async () => {
  const { spawn, procs } = fakeSpawner();
  const seen: number[] = [];
  const h = await NfqueueHolder.open(42, { spawn, netns: 'ngd-gw-ns', binary: '/usr/local/bin/ngd-nfq', onPacket: (id) => seen.push(id) });
  const p = procs[0]!;
  assert.deepEqual(p.args, ['ip', 'netns', 'exec', 'ngd-gw-ns', '/usr/local/bin/ngd-nfq', '42']);
  p.packet(3);
  await tick();
  assert.equal(h.held, 3);
  const b = h.barrier();
  p.packet(2); // emitted after the checkpoint: must stay held
  await tick();
  assert.equal(h.acceptBatch(b), 3);
  assert.equal(h.held, 2);
  assert.equal(h.acceptBatch(b), 0, 'idempotent');
  assert.equal(h.dropAll(), 2);
  assert.equal(h.held, 0);
  await tick();
  assert.deepEqual(p.received, ['A 3', 'D']);
  assert.deepEqual(seen, [1, 2, 3, 4, 5]);
  h.close();
  await tick();
  assert.ok(p.exited);
});

test('NFQUEUE holder: a barrier from before a helper restart never releases newer packets', async () => {
  const { spawn, procs } = fakeSpawner();
  let exited = 0;
  const h1 = await NfqueueHolder.open(7, { spawn, onExit: () => exited++ }, 1);
  procs[0]!.packet(5);
  await tick();
  const stale = h1.barrier();
  procs[0]!.exit(1); // helper crash: kernel drops all held packets
  await tick();
  assert.equal(exited, 1);
  assert.equal(h1.held, 0);
  assert.equal(h1.acceptBatch(stale), 0);
  const h2 = await NfqueueHolder.open(7, { spawn }, 2);
  procs[1]!.packet(5); // kernel ids restart at 1 for the new queue instance
  await tick();
  assert.equal(h2.acceptBatch(stale), 0, 'generation mismatch');
  assert.deepEqual(procs[1]!.received, []);
  assert.equal(h2.acceptBatch(h2.barrier()), 5);
  h2.close();
});

test('NFQUEUE holder: helper error before ready rejects open()', async () => {
  const spawn: SpawnFn = (cmd, args) => {
    const p = new FakeNfq([cmd, ...args]);
    p.stdout.write('E nfq_create_queue (queue already bound?): Device or resource busy\n');
    return p as unknown as ChildProcess;
  };
  await assert.rejects(NfqueueHolder.open(9, { spawn }), /already bound/);
});

test('LinuxNetworkDriver: netns + veth + VIP, starts locked, unlock marks epoch, NFQUEUE holds until release', async () => {
  const exec = new RecordingExec();
  const { spawn, procs } = fakeSpawner();
  const d = new LinuxNetworkDriver({ exec, spawn, nfqBinary: '/usr/local/bin/ngd-nfq' });
  await d.createNamespace('alert-engine', '10.99.0.5');
  const veth = wkVeth('alert-engine');
  const lines = exec.lines();
  assert.ok(lines.includes(`ip link add ${veth} netns ngd-gw-ns type veth peer name eth0 netns ngd-wk-alert-engine`));
  assert.ok(lines.includes('ip -n ngd-wk-alert-engine addr add 10.99.0.5/32 dev eth0'));
  assert.ok(lines.includes('ip -n ngd-wk-alert-engine route add default via 169.254.99.1 dev eth0'));
  assert.ok(!lines.some((l) => l.includes('ngd-gw-ns') && l.includes('route') && l.includes('10.99.0.5/32')), 'a not-yet-admitted replica (standby) does not attract VIP traffic');
  const nftCalls = exec.calls.filter((c) => c.cmd === 'nft');
  assert.equal(nftCalls[0]!.netns, 'ngd-gw-ns');
  assert.match(nftCalls[0]!.input!, /lock-out/, 'created LOCKED');

  let wakes = 0;
  d.watchEgress('alert-engine', () => wakes++);
  await d.unlock('alert-engine', 6);
  assert.equal(exec.lines().at(-1), `ip -n ngd-gw-ns route replace 10.99.0.5/32 dev ${veth}`, 'the VIP terminates here only once admitted, after the hold rules');
  assert.match(exec.calls.filter((c) => c.cmd === 'nft').at(-1)!.input!, new RegExp(`iifname "${veth}" ip saddr 10\\.99\\.0\\.5 meta mark set 6`));
  const q = d.queueOf('alert-engine')!;
  assert.match(exec.calls.filter((c) => c.cmd === 'nft').at(-1)!.input!, new RegExp(`queue num ${q} `));

  const nfq = procs[0]!;
  nfq.packet(4);
  await tick();
  assert.equal(wakes, 1, 'activity gate fires once per burst');
  assert.equal(d.held('alert-engine'), 4);
  const b = d.barrier('alert-engine'); // T1 checkpoint taken here (process frozen)
  nfq.packet(1);
  await tick();
  assert.equal(wakes, 2, 'first packet after a barrier wakes the agent again');
  d.release('alert-engine', b); // ackCheckpoint(T1) from every standby
  assert.equal(d.held('alert-engine'), 1);
  await tick();
  assert.deepEqual(nfq.received, ['A 4']);

  // Bare ACKs (len 0, ACK only) are held but do not wake the checkpoint loop; FIN does.
  const b2 = d.barrier('alert-engine');
  nfq.packet(3, 0, 0, 0x10);
  await tick();
  assert.equal(wakes, 2, 'bare ACKs ride along with the next checkpoint');
  assert.equal(d.held('alert-engine'), 4, 'but they are held');
  nfq.packet(1, 0, 0, 0x11);
  await tick();
  assert.equal(wakes, 3, 'FIN wakes the loop');
  d.release('alert-engine', b2);

  await d.lock('alert-engine');
  assert.match(exec.calls.filter((c) => c.cmd === 'nft').at(-1)!.input!, /lock-out/);
  assert.equal(d.held('alert-engine'), 4, 'lock keeps held packets releasable');

  await d.destroy('alert-engine');
  assert.ok(exec.lines().includes('ip netns del ngd-wk-alert-engine'));
  assert.doesNotMatch(exec.calls.filter((c) => c.cmd === 'nft').at(-1)!.input!, /alert-engine/);
  await tick();
  assert.ok(nfq.exited, 'holder closed -> kernel drops what was held');
});

test('LinuxNetworkDriver: queue numbers never collide locally; unlock restarts a dead holder with a new generation', async () => {
  const exec = new RecordingExec();
  const { spawn, procs } = fakeSpawner();
  const d = new LinuxNetworkDriver({ exec, spawn });
  await d.createNamespace('a', '10.99.0.2');
  await d.createNamespace('b', '10.99.0.3');
  assert.notEqual(d.queueOf('a'), d.queueOf('b'));
  await d.unlock('a', 1);
  procs[0]!.packet(3);
  await tick();
  const stale = d.barrier('a');
  procs[0]!.exit(1);
  await tick();
  assert.equal(d.held('a'), 0);
  await d.unlock('a', 2);
  assert.equal(procs.length, 3, 'holder restarted');
  procs[2]!.packet(3);
  await tick();
  d.release('a', stale);
  assert.equal(d.held('a'), 3, 'stale barrier ignored');
  await d.destroy('a');
  await d.destroy('b');
});

test('LinuxNetworkDriver: rejects unsafe ids before touching the system', async () => {
  const exec = new RecordingExec();
  const d = new LinuxNetworkDriver({ exec, spawn: fakeSpawner().spawn });
  await assert.rejects(d.createNamespace('../etc', '10.99.0.2'), /unsafe/);
  await assert.rejects(d.createNamespace('ok', '10.99.0'), /IPv4/);
  assert.equal(exec.calls.length, 0);
});

test('NftFirewallDriver: SET_EPOCH is one atomic transaction; a failed transaction leaves state unchanged', async () => {
  const exec = new RecordingExec();
  const fw = new NftFirewallDriver('node-1', exec);
  await fw.init();
  assert.match(exec.calls[0]!.input!, /ngd:unfenced/);
  await fw.applyFence({ workloadId: 'w', vip: '10.99.0.2', epoch: 3, activeNodeId: 'node-1', revokedNodeIds: [] });
  assert.match(exec.calls.at(-1)!.input!, /meta mark 3 counter return comment "ngd:w:admit:e3"/);
  const failing = new (class extends RecordingExec {
    override async run(cmd: string, args: string[], opts?: { netns?: string; input?: string }) {
      if (opts?.input?.includes('ngd:w:fenced')) throw new Error('nft: Could not process rule');
      return super.run(cmd, args, opts);
    }
  })();
  const fw2 = new NftFirewallDriver('node-1', failing);
  await fw2.applyFence({ workloadId: 'w', vip: '10.99.0.2', epoch: 3, activeNodeId: 'node-1', revokedNodeIds: [] });
  await assert.rejects(fw2.applyFence({ workloadId: 'w', vip: '10.99.0.2', epoch: 4, activeNodeId: 'node-2', revokedNodeIds: ['node-1'] }));
  assert.deepEqual(fw2.current(), [{ workloadId: 'w', vip: '10.99.0.2', epoch: 3, activeNodeId: 'node-1' }]);
  await fw2.applyFence({ workloadId: 'w', vip: '10.99.0.2', epoch: 5, activeNodeId: null, revokedNodeIds: ['node-1'] });
  assert.match(failing.calls.at(-1)!.input!, /ngd:w:locked/);
});
