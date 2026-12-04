// Raft: deterministic simulation (virtual clock, lossy in-memory network, crashes with durable
// storage) checking the safety properties on every step and liveness after every heal.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FakeClock } from '@ngd/shared';
import { MemoryRaftStorage, NotLeaderError, RaftNode, type AppendReq, type RaftEntry, type RaftStateMachine, type RaftTransport, type SnapshotReq, type VoteReq } from '../src/raft.ts';

/** Deterministic PRNG (mulberry32). */
function rng(seed: number) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** A durable list of applied commands (survives crashes, like the router's SQLite tables). */
class ListMachine implements RaftStateMachine {
  applied: Array<{ index: number; data: unknown }> = [];
  idx = 0;
  appliedIndex() {
    return this.idx;
  }
  apply(e: RaftEntry) {
    if (e.index !== this.idx + 1) throw new Error(`apply out of order: ${e.index} after ${this.idx}`);
    this.idx = e.index;
    if (e.data !== null) this.applied.push({ index: e.index, data: e.data });
  }
  snapshot() {
    return { applied: this.applied.map((x) => ({ ...x })), idx: this.idx };
  }
  restore(d: unknown, index: number) {
    const s = d as { applied: Array<{ index: number; data: unknown }>; idx: number };
    assert.equal(s.idx, index);
    this.applied = s.applied.map((x) => ({ ...x }));
    this.idx = index;
  }
}

interface Member { id: string; storage: MemoryRaftStorage; sm: ListMachine; node: RaftNode; up: boolean }

class Sim {
  clock = new FakeClock(0);
  members = new Map<string, Member>();
  /** Undirected links that are cut. */
  cut = new Set<string>();
  dropRate = 0;
  rand: () => number;
  /** term -> leader id, every leader ever observed. */
  leaders = new Map<number, string>();
  acked: Array<{ index: number; data: unknown }> = [];
  ids: string[];
  opts: { compactEvery: number; joining: string[] };

  /** `prepare` runs on each member's durable state before any node is built (seeding, tests). */
  constructor(n: number, seed: number, opts: { compactEvery?: number; joining?: string[]; prepare?: (id: string, storage: MemoryRaftStorage, sm: ListMachine) => void; start?: boolean } = {}) {
    this.rand = rng(seed);
    this.ids = Array.from({ length: n }, (_, i) => `r${i + 1}`);
    this.opts = { compactEvery: opts.compactEvery ?? 4096, joining: opts.joining ?? [] };
    for (const id of this.ids) {
      const storage = new MemoryRaftStorage();
      const sm = new ListMachine();
      opts.prepare?.(id, storage, sm);
      this.members.set(id, { id, storage, sm, node: this.mkNode(id, storage, sm), up: true });
    }
    for (const m of this.members.values()) m.node.start();
  }

  private linkKey(a: string, b: string) {
    return a < b ? `${a}|${b}` : `${b}|${a}`;
  }
  private deliverable(from: string, to: string) {
    const f = this.members.get(from)!, t = this.members.get(to)!;
    return f.up && t.up && !this.cut.has(this.linkKey(from, to)) && this.rand() >= this.dropRate;
  }

  private rpc<Req, Res>(from: string, to: string, req: Req, call: (n: RaftNode, req: Req) => Res): Promise<Res> {
    const copy = JSON.parse(JSON.stringify(req)) as Req;
    return new Promise((resolve, reject) => {
      const d1 = 1 + Math.floor(this.rand() * 15);
      this.clock.setTimeout(() => {
        if (!this.deliverable(from, to)) return this.clock.setTimeout(() => reject(new Error('unreachable')), 50);
        const res = call(this.members.get(to)!.node, copy);
        const d2 = 1 + Math.floor(this.rand() * 15);
        this.clock.setTimeout(() => (this.deliverable(to, from) ? resolve(JSON.parse(JSON.stringify(res)) as Res) : reject(new Error('lost reply'))), d2);
      }, d1);
    });
  }

  private mkNode(id: string, storage: MemoryRaftStorage, sm: ListMachine): RaftNode {
    const transport: RaftTransport = {
      vote: (to, req: VoteReq) => this.rpc(id, to, req, (n, r) => n.handleVote(r)),
      append: (to, req: AppendReq) => this.rpc(id, to, req, (n, r) => n.handleAppend(r)),
      snapshot: (to, req: SnapshotReq) => this.rpc(id, to, req, (n, r) => n.handleSnapshot(r)),
    };
    return new RaftNode({
      id,
      peers: this.ids.filter((x) => x !== id),
      transport,
      storage,
      stateMachine: sm,
      clock: this.clock,
      electionMinMs: 300,
      electionMaxMs: 600,
      heartbeatMs: 50,
      compactEvery: this.opts.compactEvery,
      joining: this.opts.joining.includes(id),
      random: this.rand,
      onChange: (s) => {
        if (s.role !== 'leader') return;
        const prev = this.leaders.get(s.term);
        assert.ok(prev === undefined || prev === id, `two leaders in term ${s.term}: ${prev} and ${id}`);
        this.leaders.set(s.term, id);
      },
    });
  }

  crash(id: string) {
    const m = this.members.get(id)!;
    m.node.stop();
    m.up = false;
  }
  restart(id: string) {
    const m = this.members.get(id)!;
    if (m.up) return;
    m.node = this.mkNode(id, m.storage, m.sm); // only durable state survives
    m.up = true;
    m.node.start();
  }
  partition(id: string) {
    for (const o of this.ids) if (o !== id) this.cut.add(this.linkKey(id, o));
  }
  heal() {
    this.cut.clear();
    this.dropRate = 0;
    for (const id of this.ids) this.restart(id);
  }
  leader(): Member | undefined {
    const ls = [...this.members.values()].filter((m) => m.up && m.node.isLeader() && m.node.ready);
    return ls.sort((a, b) => b.node.term - a.node.term)[0];
  }
  propose(data: unknown) {
    const l = this.leader();
    if (!l) return;
    try {
      const idx = l.node.propose(data);
      l.node.waitApplied(idx).then(
        () => this.acked.push({ index: idx, data }),
        () => {},
      );
    } catch (err) {
      if (!(err instanceof NotLeaderError)) throw err;
    }
  }

  /** State machine safety: no two members applied different commands at the same index. */
  checkSafety() {
    const byIndex = new Map<number, string>();
    for (const m of this.members.values()) {
      for (const a of m.sm.applied) {
        const v = JSON.stringify(a.data);
        const prev = byIndex.get(a.index);
        assert.ok(prev === undefined || prev === v, `index ${a.index} applied as ${prev} and ${v}`);
        byIndex.set(a.index, v);
      }
    }
  }
  /** Every acknowledged command is applied, at its index, on every live member (after convergence). */
  checkConverged() {
    const ms = [...this.members.values()];
    const want = JSON.stringify(ms[0]!.sm.applied);
    for (const m of ms) assert.equal(JSON.stringify(m.sm.applied), want, `${m.id} diverged`);
    const have = new Map(ms[0]!.sm.applied.map((a) => [a.index, JSON.stringify(a.data)]));
    for (const a of this.acked) assert.equal(have.get(a.index), JSON.stringify(a.data), `acknowledged entry ${a.index} lost`);
  }
}

async function until(sim: Sim, what: string, pred: () => boolean, maxMs = 20_000) {
  for (let t = 0; t < maxMs; t += 50) {
    if (pred()) return;
    await sim.clock.advance(50);
  }
  assert.fail(`timed out: ${what}`);
}

test('raft: three routers elect exactly one leader and replicate', async () => {
  const sim = new Sim(3, 1);
  await until(sim, 'leader', () => !!sim.leader());
  for (let i = 0; i < 20; i++) sim.propose(`cmd-${i}`);
  await until(sim, 'all applied', () => [...sim.members.values()].every((m) => m.sm.applied.length === 20));
  sim.checkSafety();
  sim.checkConverged();
  assert.equal(sim.acked.length, 20);
});

test('raft: the leader crashes; a new one is elected and nothing acknowledged is lost', async () => {
  const sim = new Sim(3, 2);
  await until(sim, 'leader', () => !!sim.leader());
  for (let i = 0; i < 10; i++) sim.propose(`a${i}`);
  await until(sim, 'acked', () => sim.acked.length === 10);
  const old = sim.leader()!;
  const t0 = sim.clock.now();
  sim.crash(old.id);
  await until(sim, 'new leader', () => !!sim.leader() && sim.leader()!.id !== old.id);
  assert.ok(sim.clock.now() - t0 < 2_000, `failover took ${sim.clock.now() - t0} ms`);
  for (let i = 0; i < 10; i++) sim.propose(`b${i}`);
  await until(sim, 'acked again', () => sim.acked.length === 20);
  sim.restart(old.id);
  await until(sim, 'old leader caught up', () => old.sm.applied.length === 20);
  sim.checkSafety();
  sim.checkConverged();
});

test('raft: a minority leader cannot commit, loses its lease and steps down', async () => {
  const sim = new Sim(3, 3);
  await until(sim, 'leader', () => !!sim.leader());
  const old = sim.leader()!;
  sim.partition(old.id);
  const idx = old.node.propose('lost-write');
  let resolved = false;
  old.node.waitApplied(idx).then(() => (resolved = true), () => {});
  await sim.clock.advance(250);
  await until(sim, 'lease gone', () => !old.node.hasLeaderLease());
  await until(sim, 'majority elects', () => [...sim.members.values()].some((m) => m.id !== old.id && m.node.isLeader() && m.node.ready));
  await until(sim, 'old one stepped down', () => !old.node.isLeader());
  assert.equal(resolved, false, 'a write on a minority leader must never be acknowledged');
  sim.propose('majority-write');
  await until(sim, 'majority write', () => sim.acked.some((a) => a.data === 'majority-write'));
  sim.heal();
  await until(sim, 'converged', () => [...sim.members.values()].every((m) => m.sm.applied.length === 1));
  sim.checkSafety();
  sim.checkConverged();
  assert.ok(!old.sm.applied.some((a) => a.data === 'lost-write'), 'the unacknowledged minority write is discarded');
});

test('raft: never two leases at once, while leadership moves under partitions', async () => {
  const sim = new Sim(5, 4);
  for (let step = 0; step < 400; step++) {
    if (step % 40 === 0) sim.cut.clear();
    if (step % 40 === 10) sim.partition(sim.ids[Math.floor(sim.rand() * 5)]!);
    if (step % 40 === 20) sim.partition(sim.ids[Math.floor(sim.rand() * 5)]!);
    await sim.clock.advance(25);
    const holders = [...sim.members.values()].filter((m) => m.node.hasLeaderLease());
    assert.ok(holders.length <= 1, `two lease holders at once: ${holders.map((h) => h.id).join(', ')}`);
  }
});

test('raft: a router that restarts does not vote at once, so a lease is never shared', async () => {
  // a leads; c loses its link to a but still reaches b; b restarts and, before a's next heartbeat
  // reaches it, c's election timer fires. Without stickiness across restarts b votes for c at once
  // and c becomes leader while a still holds its lease (b acknowledged a just before restarting).
  const sim = new Sim(3, 11);
  await until(sim, 'leader', () => !!sim.leader());
  const a = sim.leader()!;
  const [b, c] = sim.ids.filter((id) => id !== a.id) as [string, string];
  sim.cut.add([a.id, c].sort().join('|'));
  sim.crash(b);
  await sim.clock.advance(20);
  sim.restart(b);
  sim.members.get(c)!.node.campaign();
  for (let t = 0; t < 1000; t += 5) {
    await sim.clock.advance(5);
    const holders = [...sim.members.values()].filter((m) => m.node.hasLeaderLease());
    assert.ok(holders.length <= 1, `two lease holders at once: ${holders.map((h) => `${h.id}@${h.node.term}`).join(', ')}`);
  }
  sim.checkSafety();
});

test('raft: joining routers with empty logs wait for the router holding the state', async () => {
  // Upgrade from one router: r1 holds pre-Raft state, seeded as the snapshot at (1, term 0); r2 and
  // r3 start empty with `joining`. While r1 is down they must not elect each other (an empty leader
  // would replace r1's state); once r1 is up it leads and catches them up.
  const sim = new Sim(3, 12, {
    joining: ['r2', 'r3'],
    prepare: (id, storage, sm) => {
      if (id !== 'r1') return;
      sm.restore({ applied: [{ index: 1, data: 'pre-ha-state' }], idx: 1 }, 1);
      storage.compact(1, 0);
    },
  });
  sim.crash('r1');
  await sim.clock.advance(5000);
  assert.equal(sim.leader(), undefined, 'empty joining routers elected a leader without the state holder');
  sim.restart('r1');
  await until(sim, 'r1 leads', () => sim.leader()?.id === 'r1');
  sim.propose('after-upgrade');
  await until(sim, 'converged', () => [...sim.members.values()].every((m) => m.sm.applied.length === 2));
  sim.checkSafety();
  sim.checkConverged();
  for (const id of ['r2', 'r3']) assert.equal(sim.members.get(id)!.sm.applied[0]!.data, 'pre-ha-state');
});

test('raft: a lagging router catches up through a snapshot after log compaction', async () => {
  const sim = new Sim(3, 5, { compactEvery: 10 });
  await until(sim, 'leader', () => !!sim.leader());
  const lag = [...sim.members.values()].find((m) => !m.node.isLeader())!;
  sim.crash(lag.id);
  for (let i = 0; i < 60; i++) {
    sim.propose(`s${i}`);
    await sim.clock.advance(5);
  }
  await until(sim, 'acked', () => sim.acked.length === 60);
  sim.restart(lag.id);
  await until(sim, 'caught up', () => lag.sm.applied.length === 60);
  assert.ok(lag.storage.snap.index > 0, 'the lagging router installed a snapshot');
  sim.checkSafety();
  sim.checkConverged();
});

test('raft: a single router is its own majority', async () => {
  const sim = new Sim(1, 6);
  await until(sim, 'leader', () => !!sim.leader());
  sim.propose('solo');
  await until(sim, 'acked', () => sim.acked.length === 1);
  assert.ok(sim.leader()!.node.hasLeaderLease());
});

test('raft: randomized crashes, partitions and message loss never break safety', async () => {
  const seeds = Number(process.env.NGD_RAFT_SEEDS ?? 40);
  for (let seed = 100; seed < 100 + seeds; seed++) {
    const n = seed % 2 ? 3 : 5;
    const sim = new Sim(n, seed, { compactEvery: 25 });
    let proposals = 0;
    for (let step = 0; step < 300; step++) {
      const r = sim.rand();
      if (r < 0.45) {
        sim.propose(`${seed}-${proposals++}`);
      } else if (r < 0.5) {
        const down = [...sim.members.values()].filter((m) => !m.up).length;
        if (down < Math.floor((n - 1) / 2)) sim.crash(sim.ids[Math.floor(sim.rand() * n)]!);
      } else if (r < 0.55) {
        sim.restart(sim.ids[Math.floor(sim.rand() * n)]!);
      } else if (r < 0.6) {
        sim.partition(sim.ids[Math.floor(sim.rand() * n)]!);
      } else if (r < 0.64) {
        sim.cut.clear();
      } else if (r < 0.67) {
        sim.dropRate = sim.rand() * 0.3;
      }
      await sim.clock.advance(Math.floor(sim.rand() * 120));
      sim.checkSafety();
    }
    // Liveness: once everything heals, the cluster elects a leader and converges.
    sim.heal();
    await until(sim, `seed ${seed}: leader after heal`, () => !!sim.leader(), 30_000);
    // An unacknowledged write may be lost when leadership moves (that is allowed): propose again
    // until one copy is acknowledged.
    const finalAcked = () => sim.acked.some((a) => a.data === `${seed}-final`);
    for (let tries = 0; !finalAcked(); tries++) {
      assert.ok(tries < 15, `seed ${seed}: final write never acknowledged`);
      await until(sim, `seed ${seed}: leader for the final write`, () => !!sim.leader(), 30_000);
      sim.propose(`${seed}-final`);
      for (let t = 0; t < 2000 && !finalAcked(); t += 50) await sim.clock.advance(50);
    }
    // Leadership may move right after that write (a lagging router's election): wait for a leader again.
    await until(sim, `seed ${seed}: leader after final write`, () => !!sim.leader(), 30_000);
    const target = sim.leader()!.sm.applied.length;
    await until(sim, `seed ${seed}: converged`, () => [...sim.members.values()].every((m) => m.sm.applied.length === target), 30_000);
    sim.checkSafety();
    sim.checkConverged();
    for (const m of sim.members.values()) m.node.stop();
  }
});

test('raft: Figure 8 — a new leader never commits an older term\'s entry by counting replicas', async () => {
  // Scripted message delivery, manual elections, no timers: the schedule from the Raft paper.
  let now = 0;
  const clock = { now: () => now, setTimeout: () => 0, setInterval: () => 0, clear() {} };
  type Msg = { to: string; kind: string; req: { entries?: unknown[] }; run: () => unknown; resolve: (v: unknown) => void; reject: (e: Error) => void };
  let queue: Msg[] = [];
  const ids = ['s1', 's2', 's3', 's4', 's5'];
  const stores = new Map(ids.map((id) => [id, { storage: new MemoryRaftStorage(), sm: new RecordingMachine() }]));
  const nodes = new Map<string, RaftNode>();
  const up = new Set(ids);
  const send = <R extends object>(kind: string, to: string, req: R, run: (n: RaftNode, r: R) => unknown) =>
    new Promise((resolve, reject) => {
      const m: Msg = { to, kind, req: req as Msg['req'], run: () => run(nodes.get(to)!, m.req as R), resolve, reject };
      queue.push(m);
    });
  const make = (id: string) => {
    const { storage, sm } = stores.get(id)!;
    const n = new RaftNode({
      id, peers: ids.filter((x) => x !== id), storage, stateMachine: sm, clock, maxBatch: 1, electionMinMs: 100, electionMaxMs: 200,
      transport: {
        vote: (to, r) => send('vote', to, { ...r }, (n, q) => n.handleVote(q)) as never,
        append: (to, r) => send('append', to, { ...r }, (n, q) => n.handleAppend(q)) as never,
        snapshot: (to, r) => send('snapshot', to, { ...r }, (n, q) => n.handleSnapshot(q)) as never,
      },
    });
    nodes.set(id, n);
    return n;
  };
  const settle = () => new Promise<void>((r) => setImmediate(r));
  /** Deliver queued messages to `to` (and their replies) until none are left for them. */
  const deliver = async (to: string[], kinds = ['vote', 'append', 'snapshot']) => {
    for (let i = 0; i < 50; i++) {
      await settle();
      const now_ = queue.filter((m) => to.includes(m.to) && up.has(m.to) && kinds.includes(m.kind));
      if (!now_.length) return;
      queue = queue.filter((m) => !now_.includes(m));
      for (const m of now_) m.resolve(m.run());
    }
  };
  const dropAll = async () => {
    await settle();
    for (const m of queue) m.reject(new Error('dropped'));
    queue = [];
    await settle();
  };
  const crash = (id: string) => {
    nodes.get(id)!.stop();
    up.delete(id);
  };
  const restart = (id: string) => {
    up.add(id);
    make(id);
  };
  const tick = () => (now += 1000); // past every stickiness window

  for (const id of ids) make(id);
  // (a) s1 leads term 1, its no-op reaches everyone; then entry "x" (term 1) reaches only s2.
  nodes.get('s1')!.campaign();
  await deliver(['s2', 's3', 's4', 's5']);
  await deliver(['s2', 's3', 's4', 's5']);
  assert.ok(nodes.get('s1')!.isLeader());
  nodes.get('s1')!.propose('x');
  await settle();
  await deliver(['s2']);
  await dropAll();
  // (b) s1 crashes; s5 wins term 2 with s3 and s4, appends its no-op at index 2, and crashes.
  crash('s1');
  tick();
  nodes.get('s5')!.campaign();
  await deliver(['s3', 's4'], ['vote']);
  assert.ok(nodes.get('s5')!.isLeader());
  await dropAll();
  crash('s5');
  // (c) s1 restarts and wins term 3; it copies "x" (term 1) to s3, so "x" is on a majority.
  restart('s1');
  for (let i = 0; i < 3 && !nodes.get('s1')!.isLeader(); i++) {
    tick();
    nodes.get('s1')!.campaign();
    await deliver(['s2', 's3', 's4'], ['vote']);
  }
  assert.ok(nodes.get('s1')!.isLeader(), 's1 wins a later term');
  await settle();
  // s2 already holds "x": it gets an empty heartbeat at index 2 (a legal message), so s1 learns
  // s2 matches index 2 in this term without s2 receiving index 3.
  const hb = queue.find((q) => q.to === 's2' && q.kind === 'append')!;
  queue = queue.filter((q) => q !== hb);
  hb.req.entries = [];
  hb.resolve(hb.run());
  await settle();
  // Deliver only the appends that carry index 2 ("x"), never index 3 (s1's term-3 no-op).
  for (let i = 0; i < 10; i++) {
    await settle();
    const m = queue.find((q) => q.to === 's3');
    if (!m) break;
    queue = queue.filter((q) => q !== m);
    const res = m.run() as { matchIndex: number };
    m.resolve(res);
    if (res.matchIndex >= 2) break;
  }
  await settle();
  const s1Committed = nodes.get('s1')!.commitIndex;
  await dropAll();
  // (d) s1 crashes; s5 (log term 2 at index 2) wins term 4 and overwrites index 2 everywhere.
  crash('s1');
  restart('s5');
  tick();
  nodes.get('s5')!.campaign();
  await deliver(['s2', 's3', 's4']);
  if (!nodes.get('s5')!.isLeader()) {
    tick();
    nodes.get('s5')!.campaign();
    await deliver(['s2', 's3', 's4']);
  }
  assert.ok(nodes.get('s5')!.isLeader(), 's5 wins with the more up-to-date log');
  await deliver(['s2', 's3', 's4']);
  await deliver(['s2', 's3', 's4']);
  assert.ok(s1Committed < 2, `s1 committed index 2 (term 1) in term 3 by counting replicas (commitIndex ${s1Committed})`);
  const s1 = stores.get('s1')!.sm.applied.find((a) => a.index === 2);
  const s5 = stores.get('s5')!.sm.applied.find((a) => a.index === 2);
  assert.ok(!s1 || !s5 || JSON.stringify(s1.data) === JSON.stringify(s5.data), 'index 2 applied differently on s1 and s5');
});

/** Like ListMachine, but also records no-ops, so a no-op vs command conflict is visible. */
class RecordingMachine implements RaftStateMachine {
  applied: Array<{ index: number; data: unknown }> = [];
  idx = 0;
  appliedIndex() { return this.idx; }
  apply(e: RaftEntry) { this.idx = e.index; this.applied.push({ index: e.index, data: e.data }); }
  snapshot() { return { applied: [...this.applied], idx: this.idx }; }
  restore(d: unknown, index: number) { this.applied = [...(d as { applied: never[] }).applied]; this.idx = index; }
}
