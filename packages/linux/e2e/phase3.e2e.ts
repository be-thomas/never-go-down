// Phase 3 (+ Phase 4 zombie) exit criteria against the full privileged cluster
// (docker-compose.cluster.yml). Runs on the developer machine but only drives `docker` and the
// router's HTTP API — every privileged action happens inside the containers.
//
//   1. An unmodified Node.js script doing Postgres INSERTs survives a SIGKILL of its primary
//      host: zero dropped connections (one Postgres backend for the whole run) and zero
//      duplicate (or missing) rows.
//   2. pause for 60s, then `resume --on <another node>`: same Postgres socket, no RST.
//   3. A frozen primary (docker pause) is failed over; when it thaws, the zombie writes nothing.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { before, test } from 'node:test';
import { powerOff } from './harness.ts';

const ROUTER = process.env.NGD_E2E_ROUTER ?? 'http://127.0.0.1:17300';
const PROJECT = 'ngd-cluster';
const WID = `pgw-${Date.now().toString(36)}`;
const PAUSE_MS = Number(process.env.NGD_E2E_PAUSE_MS ?? 60_000);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (event: string, fields: Record<string, unknown> = {}) => console.log(JSON.stringify({ event, ...fields }));

const docker = (...args: string[]) => execFileSync('docker', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
const container = (svc: string) => `${PROJECT}-${svc}-1`;
const psql = (sql: string) => docker('exec', container('postgres'), 'psql', '-U', 'ngd', '-At', '-F', '|', '-c', sql);

async function api<T>(method: string, path: string, body?: unknown): Promise<T> {
  const res = await fetch(ROUTER + path, { method, headers: { authorization: `Bearer ${process.env.NGD_E2E_TOKEN ?? 'ngd-dev-cluster-token-not-a-secret'}`, ...(body ? { 'content-type': 'application/json' } : {}) }, body: body ? JSON.stringify(body) : undefined, signal: AbortSignal.timeout(60_000) });
  const text = await res.text();
  if (!res.ok) throw new Error(`${method} ${path}: ${res.status} ${text}`);
  return (text ? JSON.parse(text) : undefined) as T;
}

interface WView {
  epoch: number;
  activeNodeId: string | null;
  phase: string;
  vip: string;
  replicas: Array<{ nodeId: string; state: string; syncSeq: number | null; epoch: number }>;
}
async function workload(): Promise<WView> {
  const c = await api<{ workloads: Array<WView & { spec: { id: string } }> }>('GET', '/cluster');
  const w = c.workloads.find((x) => x.spec.id === WID);
  if (!w) throw new Error(`${WID} not found`);
  return w;
}
async function waitFor<T>(what: string, fn: () => Promise<T | false> | T | false, timeoutMs = 60_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown;
  for (;;) {
    try {
      const v = await fn();
      if (v !== false) return v;
    } catch (err) {
      last = err;
    }
    if (Date.now() > deadline) throw new Error(`timeout waiting for ${what}${last ? `: ${(last as Error).message}` : ''}`);
    await sleep(250);
  }
}

interface Rows {
  rows: number;
  backends: number;
  maxSeq: number;
  distinctSeq: number;
}
function rows(): Rows {
  const out = psql(`SELECT count(*), count(DISTINCT backend), coalesce(max(seq),0), count(DISTINCT seq) FROM events WHERE writer='${WID}'`);
  const [r, b, m, d] = out.split('|').map(Number) as [number, number, number, number];
  return { rows: r, backends: b, maxSeq: m, distinctSeq: d };
}
/** Exactly-once: one backend (= one TCP connection), no duplicate seq, no missing seq. */
function assertExactlyOnce(label: string) {
  const r = rows();
  log('e2e.rows', { label, ...r });
  assert.equal(r.backends, 1, `${label}: every row came through ONE Postgres connection`);
  assert.equal(r.rows, r.distinctSeq, `${label}: zero duplicate rows`);
  assert.equal(r.maxSeq, r.rows, `${label}: zero missing rows`);
  return r;
}
function backendAlive(): { pid: number; addr: string; state: string } | null {
  const out = psql(`SELECT pid, client_addr, state FROM pg_stat_activity WHERE pid = (SELECT min(backend) FROM events WHERE writer='${WID}')`);
  if (!out) return null;
  const [pid, addr, state] = out.split('|');
  return { pid: Number(pid), addr: addr!, state: state! };
}
/** Longest gap between consecutive INSERTs (the user-visible pause). */
function longestGapMs(sinceSeq = 0): number {
  return Number(psql(`SELECT coalesce(max(extract(epoch FROM at - prev) * 1000), 0)::int FROM (SELECT at, lag(at) OVER (ORDER BY seq) prev FROM events WHERE writer='${WID}' AND seq > ${sinceSeq}) t`));
}
function postgresResets(): number {
  const logs = execFileSync('docker', ['logs', container('postgres')], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
  const all = logs + execFileSync('docker', ['logs', container('postgres')], { encoding: 'utf8', stdio: ['ignore', 'ignore', 'pipe'] });
  return (all.match(/Connection reset by peer|could not receive data from client|unexpected EOF on client connection/g) ?? []).length;
}
async function growsBy(n: number, timeoutMs = 60_000) {
  const start = rows().rows;
  return waitFor(`${n} more rows`, () => (rows().rows >= start + n ? rows() : false), timeoutMs);
}

before(async () => {
  await waitFor('3 live nodes', async () => {
    const c = await api<{ nodes: Array<{ status: string }> }>('GET', '/cluster');
    return c.nodes.filter((n) => n.status === 'ALIVE').length >= 3;
  });
  await api('POST', '/workloads', { id: WID, name: WID, command: ['node', '/ngd/packages/linux/itest/pg-writer.mjs', '--name', WID], redundancy: 2 });
  await waitFor('writer running with an in-sync standby', async () => {
    const w = await workload();
    const sb = w.replicas.find((r) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null);
    return w.activeNodeId && sb && rows().rows > 30 ? w : false;
  }, 120_000);
});

test('exit 1: SIGKILL of the primary host — zero dropped connections, zero duplicate rows', async () => {
  const before = await workload();
  const victim = before.activeNodeId!;
  const resets0 = postgresResets();
  const r0 = assertExactlyOnce('before kill');
  const t0 = Date.now();
  powerOff(victim); // power loss: agent, gateway, conntrackd and the workload, all at once
  log('e2e.killed', { node: victim, epoch: before.epoch, rowsAtKill: r0.rows });

  const after = await waitFor('failover to another node', async () => {
    const w = await workload();
    return w.activeNodeId && w.activeNodeId !== victim && w.replicas.some((r) => r.nodeId === w.activeNodeId && r.state === 'ACTIVE') ? w : false;
  }, 90_000);
  await growsBy(40);
  const failoverMs = Date.now() - t0;
  const r1 = assertExactlyOnce('after SIGKILL failover');
  assert.ok(r1.rows > r0.rows);
  const b = backendAlive();
  assert.ok(b, 'the original Postgres backend is still connected');
  assert.equal(b!.addr, before.vip, 'from the workload VIP');
  assert.equal(postgresResets(), resets0, 'Postgres saw no reset / EOF');
  log('e2e.failover', { from: victim, to: after.activeNodeId, epoch: after.epoch, observedMs: failoverMs, longestInsertGapMs: longestGapMs(r0.maxSeq - 5), backend: b });

  docker('start', container(victim));
  await waitFor('cluster heals back to N=2', async () => {
    const w = await workload();
    return w.replicas.some((r) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null) ? w : false;
  }, 120_000);
});

test(`exit 2: pause ${PAUSE_MS / 1000}s, then resume --on another node keeps the same Postgres socket (no RST)`, async () => {
  const before = await workload();
  const from = before.activeNodeId!;
  const backend = backendAlive();
  const resets0 = postgresResets();
  await api('POST', `/workloads/${WID}/pause`);
  await waitFor('PAUSED', async () => (await workload()).phase === 'PAUSED');
  const frozen = rows();
  await sleep(1500);
  assert.equal(rows().rows, frozen.rows, 'nothing is written while paused');
  // 0 CPU / 0 RAM: no replica process anywhere.
  for (const n of ['node-1', 'node-2', 'node-3']) {
    const ps = docker('exec', container(n), 'sh', '-c', `pgrep -f '[p]g-writer.mjs --name ${WID}' || true`);
    assert.equal(ps, '', `no process of ${WID} on ${n} while paused`);
  }
  log('e2e.paused', { from, rows: frozen.rows, pauseMs: PAUSE_MS });
  await sleep(PAUSE_MS);
  assert.deepEqual(backendAlive()?.pid, backend?.pid, 'Postgres kept the idle connection open during the pause');

  const target = ['node-1', 'node-2', 'node-3'].find((n) => n !== from)!;
  const t0 = Date.now();
  await api('POST', `/workloads/${WID}/resume`, { on: target });
  await growsBy(40);
  const w = await workload();
  assert.equal(w.activeNodeId, target, `resumed on ${target}`);
  assertExactlyOnce('after pause + resume elsewhere');
  assert.equal(backendAlive()?.pid, backend?.pid, 'same Postgres backend (same TCP connection)');
  assert.equal(postgresResets(), resets0, 'no RST reached Postgres');
  log('e2e.resumed', { from, to: target, resumeToRowsMs: Date.now() - t0, epoch: w.epoch });
});

test('phase 4: a frozen primary is failed over; the thawed zombie writes nothing (fenced at its gateway + provider anti-spoofing)', async () => {
  await waitFor('in-sync standby', async () => ((await workload()).replicas.some((r) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null) ? true : false), 120_000);
  const before = await workload();
  const zombie = before.activeNodeId!;
  docker('pause', container(zombie)); // gray failure: the host stops, nothing is killed
  log('e2e.frozen', { node: zombie, epoch: before.epoch });
  const after = await waitFor('failover away from the frozen node', async () => {
    const w = await workload();
    return w.activeNodeId && w.activeNodeId !== zombie && w.epoch > before.epoch && w.replicas.some((r) => r.nodeId === w.activeNodeId && r.state === 'ACTIVE') ? w : false;
  }, 90_000);
  await growsBy(30);
  docker('unpause', container(zombie)); // the zombie wakes up with its process and held packets intact
  await sleep(8000);
  await growsBy(30);
  assertExactlyOnce('after zombie thaw');
  const fabric = JSON.parse(docker('exec', container('edge'), 'node', '-e', 'fetch("http://127.0.0.1:9000/v1/counters").then(r=>r.text()).then(console.log)')) as Record<string, { packets: number }>;
  const z = docker('exec', container(zombie), 'sh', '-c', `pgrep -f '[p]g-writer.mjs --name ${WID}' || true`);
  assert.equal(z, '', 'the zombie self-fenced (its process is gone)');
  log('e2e.zombie', { zombie, newActive: after.activeNodeId, epoch: after.epoch, fabricSpoofDrops: fabric['fabric:spoofed']?.packets ?? 0 });
});
