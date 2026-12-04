// Phase 2 exit criteria — privileged; runs ONLY inside the ngd dev containers (scripts/linux-itest.sh):
//   1. a long-lived TCP client inside ngd-wk-<id> (VIP 10.99.x.y) keeps ONE connection through ngd-gw-ns
//   2. its packets stall in NFQUEUE until ackCheckpoint(T1), then flow on the same socket
//   3. packets carrying a stale epoch (or from a non-admitted node, or a locked VIP) are dropped by nftables
// plus: WireGuard mesh up, conntrackd FTFW replicates the workload flow to the peer node.
import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { after, before, test } from 'node:test';
import { realClock, EventLog } from '@ngd/shared';
import { Gateway } from '@ngd/gateway';
import { GW_NS, LinuxNetworkDriver, NftFirewallDriver, nodeAddrs, RealExec, wkNs } from '@ngd/linux';

const SELF = process.env.NGD_NODE ?? 'node-1';
const PEER_INDEX = Number(process.env.NGD_PEER_INDEX ?? '2');
const REMOTE = '172.30.0.100';
const WID = 'itest-phase2';
/** Unique per run: the remote keeps per-client stats across runs. */
const CLIENT = `${WID}-${Date.now().toString(36)}`;
const VIP = '10.99.200.2';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const events = new EventLog(realClock);
const jsonLog = (e: object) => process.env.NGD_TEST_LOG && console.log(JSON.stringify(e));
events.subscribe(jsonLog);

let exec: RealExec;
let fw: NftFirewallDriver;
let gw: Gateway;
let net: LinuxNetworkDriver;
let client: ChildProcess | null = null;
let clientExit: number | null = null;

// --- minimal stand-in for the agent's strict output-commit loop (real agent + CRIU: Step 3) ---
let autoAck = true;
let pendingBarrier: number | null = null;
let coalesce: NodeJS.Timeout | null = null;
const commitLatency: number[] = [];
function onEgress() {
  if (coalesce) return;
  const t0 = performance.now();
  coalesce = setTimeout(() => {
    coalesce = null;
    const b = net.barrier(WID); // checkpoint T1 (process would be frozen here)
    if (!autoAck) {
      pendingBarrier = b;
      return;
    }
    setTimeout(() => {
      net.release(WID, b); // every standby acked T1
      commitLatency.push(performance.now() - t0);
    }, 2); // simulated standby round trip
  }, 5);
}
function ackCheckpoint() {
  if (pendingBarrier === null) return;
  net.release(WID, pendingBarrier);
  pendingBarrier = null;
}

async function remoteStats(): Promise<{ connections: number; lines: number; lastSeq: number; dupes: number; gaps: number; resets: number; closes: number }> {
  const r = await fetch(`http://${REMOTE}:7001/stats`);
  const all = (await r.json()) as Record<string, never>;
  return all[CLIENT] ?? { connections: 0, lines: 0, lastSeq: 0, dupes: 0, gaps: 0, resets: 0, closes: 0 };
}
async function waitFor<T>(what: string, fn: () => Promise<T | false>, timeoutMs = 15_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v !== false) return v;
    if (Date.now() > deadline) throw new Error(`timeout waiting for ${what}`);
    await sleep(100);
  }
}
async function counter(name: string): Promise<number> {
  return (await fw.counters()).get(`ngd:${WID}:${name}`)?.packets ?? 0;
}
async function setEpoch(epoch: number, activeNodeId: string | null) {
  await gw.fence({ workloadId: WID, vip: VIP, epoch, activeNodeId, reason: 'itest' });
}

before(async () => {
  assert.equal(process.platform, 'linux', 'privileged itests run only inside the dev containers');
  assert.ok(existsSync('/run/ngd/ready.json'), 'node not provisioned (provision-bin.ts)');
  exec = new RealExec();
  fw = new NftFirewallDriver(SELF, exec);
  await fw.init();
  gw = new Gateway(realClock, events, fw);
  net = new LinuxNetworkDriver({ exec, nfqBinary: '/usr/local/bin/ngd-nfq', log: events.scope('network') });
  await net.destroy(WID).catch(() => {});
});

after(async () => {
  if (process.env.NGD_ITEST_KEEP) return; // leave the workload running for inspection
  client?.kill('SIGKILL');
  await net?.destroy(WID).catch(() => {});
});

test('capability probe', async () => {
  const r = await net.check();
  assert.ok(r.ok, JSON.stringify(r.details));
});

test('exit 1: long-lived TCP client in 10.99.x.y holds ONE connection through ngd-gw-ns (strict holding on)', async () => {
  await setEpoch(1, SELF);
  await net.createNamespace(WID, VIP);
  net.watchEgress(WID, onEgress);
  await net.unlock(WID, 1);

  client = spawn('ip', ['netns', 'exec', wkNs(WID), 'node', '/ngd/packages/linux/itest/tcp-client.ts', '--name', CLIENT, '--remote', `${REMOTE}:7000`, '--interval', '50'], {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: { ...process.env, UV_USE_IO_URING: '0' },
  });
  client.stdout!.on('data', (d) => jsonLog({ client: d.toString().trim() }));
  client.on('exit', (c) => (clientExit = c));

  const s = await waitFor('40 lines through the gateway', async () => {
    const st = await remoteStats();
    return st.lines >= 40 ? st : false;
  });
  assert.equal(s.connections, 1);
  assert.equal(s.dupes, 0);
  assert.equal(s.gaps, 0);
  assert.equal(clientExit, null);
  assert.ok((await counter('admit:e1')) >= 40, 'egress admitted by the epoch-1 fence');
  const sorted = [...commitLatency].sort((a, b) => a - b);
  console.log(JSON.stringify({ event: 'itest.output_commit_latency_ms', p50: sorted[Math.floor(sorted.length / 2)]?.toFixed(2), p99: sorted[Math.floor(sorted.length * 0.99)]?.toFixed(2), n: sorted.length }));
});

test('exit 2: packets stall in NFQUEUE until ackCheckpoint(T1), then continue on the same socket', async () => {
  autoAck = false;
  await sleep(300); // let in-flight releases drain
  const before = await remoteStats();
  await sleep(1500);
  const during = await remoteStats();
  assert.equal(during.lines, before.lines, 'nothing leaves while the checkpoint is unacknowledged');
  assert.ok(net.held(WID) > 0, 'packets are held in NFQUEUE');
  console.log(JSON.stringify({ event: 'itest.stalled', held: net.held(WID), ms: 1500 }));

  autoAck = true;
  ackCheckpoint(); // all standbys acked T1
  const s = await waitFor('flow resumes after ack', async () => {
    const st = await remoteStats();
    return st.lines > during.lines + 20 ? st : false;
  });
  assert.equal(s.connections, 1, 'same TCP connection, no reconnect');
  assert.equal(s.resets, 0);
  assert.equal(s.dupes, 0);
  assert.equal(s.gaps, 0);
  assert.equal(clientExit, null);
});

test('exit 3: stale epoch / non-admitted node / locked VIP are dropped by nftables; re-admitted flow survives', async () => {
  // A newer fence for this node while the local replica still stamps epoch 1 = a zombie.
  const stale0 = await counter('stale');
  await setEpoch(2, SELF);
  await sleep(300);
  const a = await remoteStats();
  await sleep(1000);
  assert.equal((await remoteStats()).lines, a.lines, 'stale-epoch packets never reach the peer');
  assert.ok((await counter('stale')) > stale0, 'ngd:<wid>:stale counter increments');

  // Another node is ACTIVE now.
  // (TCP is in exponential retransmit backoff by now, so wait for the next retransmission.)
  await setEpoch(3, 'node-2');
  await waitFor('non-admitted node dropped', async () => (await counter('fenced')) > 0);

  // Network-lock (pause): nobody admitted, both directions dropped, no RST anywhere.
  await setEpoch(4, null);
  await waitFor('locked VIP dropped', async () => (await counter('locked')) > 0);
  assert.equal((await remoteStats()).lines, a.lines, 'nothing escaped while fenced or locked');

  // Stale fences are refused (monotonic).
  await assert.rejects(setEpoch(3, SELF), /stale fence/);

  // Re-admit this node at a new epoch and re-key the replica: TCP retransmits, same socket.
  await setEpoch(5, SELF);
  await net.unlock(WID, 5);
  const s = await waitFor(
    'flow recovers on the same socket',
    async () => {
      const st = await remoteStats();
      return st.lines > a.lines + 20 ? st : false;
    },
    30_000,
  );
  assert.equal(s.connections, 1, 'no reconnect');
  assert.equal(s.resets, 0, 'no RST');
  assert.equal(s.dupes, 0);
  assert.equal(s.gaps, 0);
  assert.equal(clientExit, null);
  assert.ok((await counter('admit:e5')) > 0);
});

test('agent network-lock drops both directions in ngd_hold without breaking the socket', async () => {
  await net.lock(WID);
  await sleep(300);
  const a = await remoteStats();
  await sleep(1000);
  assert.equal((await remoteStats()).lines, a.lines);
  await net.unlock(WID, 5);
  const s = await waitFor('recovers after unlock', async () => {
    const st = await remoteStats();
    return st.lines > a.lines + 10 ? st : false;
  }, 30_000);
  assert.equal(s.connections, 1);
  assert.equal(s.resets, 0);
  assert.equal(clientExit, null);
});

test('WireGuard mesh + conntrackd FTFW: the peer node learns the workload flow', async () => {
  const peer = nodeAddrs(PEER_INDEX);
  const wg = (await (await fetch(`http://${peer.wg}:7070/wg`)).json()) as { out: string };
  assert.match(wg.out, /\t[1-9]\d*/, 'peer has a WireGuard handshake');
  const kernel = await exec.run('conntrack', ['-L', '-s', VIP], { netns: GW_NS, allowFail: true });
  assert.match(kernel, new RegExp(`src=${VIP.replace(/\./g, '\\.')}.*dport=7000`), 'flow tracked in ngd-gw-ns');
  const ext = await waitFor('peer external cache has the flow', async () => {
    const r = (await (await fetch(`http://${peer.wg}:7070/conntrack/external`)).json()) as Record<string, string>;
    const all = Object.values(r).join('\n');
    return all.includes(VIP) ? all : false;
  });
  assert.match(ext, /dport=7000/);
  const ready = JSON.parse(readFileSync('/run/ngd/ready.json', 'utf8')) as { provisionedMs: number };
  console.log(JSON.stringify({ event: 'itest.mesh_ok', provisionedMs: ready.provisionedMs }));
});
