import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Ev, NodeStatus } from '@ngd/shared';
import { assertFenceBeforePromote, bootCluster, deploy, eventsNamed, run } from './helpers.ts';

test('deploy N=3: one ACTIVE, standbys spread across providers, dirty pages streaming', async () => {
  const { c, clock, events } = await bootCluster();
  const active = await deploy(c, clock, { name: 'alerts', redundancy: 3 });
  await run(c, clock, 3000);
  const reps = c.router.replicasOf('alerts');
  assert.equal(reps.length, 3);
  const providers = new Set(reps.map((r) => c.router.nodes.get(r.nodeId)!.provider));
  assert.equal(providers.size, 2, 'replicas must span both providers');
  assert.equal(new Set(reps.map((r) => r.nodeId)).size, 3);
  for (const r of reps.filter((r) => r.nodeId !== active)) {
    const img = c.nodes.get(r.nodeId)!.checkpoint.imageOf('alerts');
    assert.ok(img && img.counter > 0, `standby ${r.nodeId} should hold a synced image`);
  }
  const syncs = eventsNamed(events, Ev.SYNC_DELTA);
  assert.ok(syncs.length > 10);
  assert.ok(syncs.every((e) => typeof e.bytes === 'number' && typeof e.durationMs === 'number'), 'sync events carry bytes + ms');
  c.stop();
});

test('hammer smash: fence before promote, restore from synced pages, heal back to N, no duplicate or lost writes', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 3 });
  await run(c, clock, 5000);
  c.hammer(a);
  await run(c, clock, 15_000);
  const [b] = c.activeNodes('alerts');
  assert.ok(b && b !== a);
  assert.equal(c.router.workloads.get('alerts')!.epoch, 2);
  assert.equal(c.router.replicasOf('alerts').length, 3, 'healed back to N=3 on surviving nodes');
  assert.ok(!c.router.replicasOf('alerts').some((r) => r.nodeId === a));
  assertFenceBeforePromote(events);
  const db = c.db.analyze('alerts');
  assert.equal(db.duplicates, 0, 'output commit: no replayed side effects');
  assert.equal(db.gaps, 0, 'no lost side effects');
  assert.ok(db.writers.some((w) => w.nodeId === b && w.epoch === 2 && w.rows > 20));
  const timeout = eventsNamed(events, Ev.HEARTBEAT_TIMEOUT)[0]!;
  assert.equal(timeout.nodeId, a);
  c.stop();
});

test('graceful shutdown (SIGTERM): zero state gap handoff, no timeout wait', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'bot', redundancy: 2 });
  await run(c, clock, 4000);
  const before = c.nodes.get(a)!.checkpoint.counterOf('bot')!;
  const t0 = clock.now();
  await c.graceful(a);
  const [b] = c.activeNodes('bot');
  assert.ok(b && b !== a, 'standby promoted synchronously during shutdown');
  assert.equal(clock.now() - t0, 0, 'no heartbeat-timeout wait');
  assert.equal(c.nodes.get(b)!.checkpoint.counterOf('bot'), before, 'resumed from the exact final state (0ms gap)');
  await run(c, clock, 3000);
  const db = c.db.analyze('bot');
  assert.equal(db.duplicates, 0);
  assert.equal(db.gaps, 0);
  assert.equal(eventsNamed(events, Ev.HANDOFF_DRAINED)[0]?.acked, true);
  assertFenceBeforePromote(events);
  c.stop();
});

test('gray failure: latency breach triggers proactive handoff before the node dies', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'engine', redundancy: 2, maxDelayMs: 500 });
  await run(c, clock, 3000);
  c.throttle(a, 100); // ~800ms execution latency, node still heartbeating
  await run(c, clock, 15_000);
  const spike = eventsNamed(events, Ev.LATENCY_SPIKE)[0];
  assert.ok(spike, 'latency spike detected');
  assert.equal(spike.nodeId, a);
  const [b] = c.activeNodes('engine');
  assert.ok(b && b !== a, 'moved off the degraded node');
  assert.equal(eventsNamed(events, Ev.HEARTBEAT_TIMEOUT).length, 0, 'no crash needed');
  assert.equal(eventsNamed(events, Ev.FENCE_FAILED).length, 0);
  assert.equal(c.router.nodes.get(a)!.status, NodeStatus.DEGRADED);
  assert.ok(!c.router.replicasOf('engine').some((r) => r.nodeId === a), 'degraded node not reused while healthy nodes exist');
  const db = c.db.analyze('engine');
  assert.equal(db.duplicates, 0);
  assert.equal(db.gaps, 0);
  c.stop();
});

test('partition router<->active: zombie keeps running but its egress is fenced; it self-fences on heal', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 3 });
  await run(c, clock, 2000);
  c.partitionFromRouter(a); // A can still reach the gateway and its standbys
  await run(c, clock, 15_000);
  const actives = c.activeNodes('alerts');
  assert.ok(actives.includes(a), 'zombie still believes it is ACTIVE (it cannot hear the router)');
  assert.equal(actives.length, 2);
  assert.deepEqual(c.egressCapable('alerts').length, 1, 'but only one replica can reach the outside world');
  assert.ok(!c.egressCapable('alerts').includes(a));
  assert.ok(eventsNamed(events, Ev.SYNC_REJECTED, (e) => e.from === a).length > 0, 'standbys refuse the zombie\'s stale pages');
  const db = c.db.analyze('alerts');
  assert.equal(db.duplicates, 0);
  assert.equal(db.gaps, 0);
  c.heal(a, 'router');
  await run(c, clock, 5000);
  assert.deepEqual(c.activeNodes('alerts').length, 1, 'zombie self-fenced after hearing the router');
  assert.ok(eventsNamed(events, Ev.REPLICA_SELF_FENCED, (e) => e.nodeId === a).length > 0);
  c.stop();
});

test('router cannot reach gateway: no promotion happens (fail safe), recovers when healed', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 2 });
  await run(c, clock, 2000);
  c.partition('router', 'gateway');
  c.hammer(a);
  await run(c, clock, 20_000);
  assert.equal(c.activeNodes('alerts').length, 0, 'no fence => no promotion');
  assert.ok(eventsNamed(events, Ev.FENCE_FAILED).length > 0);
  c.heal('router', 'gateway');
  await run(c, clock, 3000);
  assert.equal(c.activeNodes('alerts').length, 1);
  assertFenceBeforePromote(events);
  const db = c.db.analyze('alerts');
  assert.equal(db.duplicates, 0);
  c.stop();
});

test('router outage (lease "all", default): output is held after the lease, nothing lost or duplicated, resumes on the same connection', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 3 });
  await run(c, clock, 2000);
  const rowsBefore = c.db.analyze('alerts').rows;
  c.killRouter();
  await run(c, clock, 10_000);
  const rowsAtLease = c.db.analyze('alerts').rows;
  assert.ok(rowsAtLease > rowsBefore, 'kept writing while the lease lasted');
  await run(c, clock, 20_000);
  assert.equal(c.db.analyze('alerts').rows, rowsAtLease, 'held (not dropped) once no node can know it is not being failed over');
  assert.ok(eventsNamed(events, 'output_commit.lease_expired', (e) => e.nodeId === a).length > 0);
  await c.startRouter();
  await run(c, clock, 15_000);
  assert.deepEqual(c.activeNodes('alerts'), [a], 'same ACTIVE after reconcile');
  assert.equal(c.router.workloads.get('alerts')!.epoch, 1, 'no epoch bump');
  const db = c.db.analyze('alerts');
  assert.ok(db.rows > rowsAtLease + 100, 'released and writing again');
  assert.equal(db.duplicates, 0);
  assert.equal(db.gaps, 0);
  assert.equal(db.connections, 1);
  c.stop();
});

test('router restart (lease "unprotected"): data plane keeps running while router is down; reconcile causes no spurious failover', async () => {
  const { c, clock, events } = await bootCluster({ agentConfig: { routerLease: 'unprotected' } });
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 3 });
  await run(c, clock, 2000);
  const rowsBefore = c.db.analyze('alerts').rows;
  c.killRouter();
  await run(c, clock, 30_000);
  assert.ok(c.db.analyze('alerts').rows > rowsBefore + 250, 'workload kept writing with the control plane offline');
  assert.deepEqual(c.activeNodes('alerts'), [a]);
  await c.startRouter();
  await run(c, clock, 15_000);
  assert.deepEqual(c.activeNodes('alerts'), [a], 'same ACTIVE after reconcile');
  assert.equal(c.router.workloads.get('alerts')!.epoch, 1, 'no epoch bump');
  assert.equal(c.router.replicasOf('alerts').length, 3);
  assert.equal(eventsNamed(events, Ev.HEARTBEAT_TIMEOUT).length, 0);
  c.stop();
});

test('router crashes mid-failover (after fence, before PROMOTE): new router converges to exactly one ACTIVE', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 3 });
  await run(c, clock, 2000);
  let crashed = false;
  c.hooks.beforePromote = () => {
    if (crashed) return;
    crashed = true;
    c.killRouter();
    return new Promise<void>(() => {}); // the PROMOTE never arrives
  };
  c.hammer(a);
  await run(c, clock, 13_000);
  assert.ok(crashed, 'router died mid-failover');
  assert.equal(c.gateway.state('alerts')!.epoch, 2, 'gateway already fenced epoch 2');
  assert.equal(c.activeNodes('alerts').length, 0);
  c.hooks.beforePromote = undefined;
  await c.startRouter();
  await run(c, clock, 15_000);
  assert.equal(c.activeNodes('alerts').length, 1);
  assert.ok(c.router.workloads.get('alerts')!.epoch >= 3, 'never reuses a fenced epoch');
  assertFenceBeforePromote(events);
  const db = c.db.analyze('alerts');
  assert.equal(db.duplicates, 0);
  assert.equal(db.gaps, 0);
  c.stop();
});

test('router restart while a stale ACTIVE exists: reconciliation fences it', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 2 });
  await run(c, clock, 2000);
  c.partitionFromRouter(a);
  await run(c, clock, 13_000); // failover to B happens; A is a zombie
  c.killRouter();
  c.heal(a, 'router');
  await c.startRouter();
  await run(c, clock, 1000);
  assert.equal(c.activeNodes('alerts').length, 1);
  assert.ok(!c.activeNodes('alerts').includes(a));
  assert.ok(eventsNamed(events, Ev.RECONCILE_FENCED_STALE, (e) => e.nodeId === a).length > 0);
  c.stop();
});

test('agent rejects stale-epoch PROMOTE and refuses to thaw without a matching gateway fence', async () => {
  const { c, clock } = await bootCluster();
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 2 });
  await run(c, clock, 1000);
  const standby = c.router.replicasOf('alerts').find((r) => r.nodeId !== a)!.nodeId;
  const agent = c.nodes.get(standby)!.agent;
  await assert.rejects(agent.promote({ workloadId: 'alerts', epoch: 5 }), /fence for epoch 5 not confirmed/);
  assert.equal(agent.replicaState('alerts'), 'PASSIVE_STANDBY');
  await agent.fence({ workloadId: 'alerts', epoch: 7 });
  await assert.rejects(agent.promote({ workloadId: 'alerts', epoch: 6 }), /stale promote/);
  await assert.rejects(
    agent.receiveDelta({ workloadId: 'alerts', fromNodeId: a, epoch: 1, delta: { workloadId: 'alerts', seq: 999, bytes: 1, durationMs: 1, final: false, data: '{"counter":1}' } }),
    /stale delta/,
  );
  c.assertInvariants();
  c.stop();
});

test('N=1: hard crash cold-restarts elsewhere and reports state loss', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'solo', redundancy: 1 });
  await run(c, clock, 2000);
  c.hammer(a);
  await run(c, clock, 15_000);
  const [b] = c.activeNodes('solo');
  assert.ok(b && b !== a);
  assert.ok(eventsNamed(events, Ev.WORKLOAD_STATE_LOST).length > 0);
  c.stop();
});

test('invincibility slider: N can be raised and lowered live', async () => {
  const { c, clock } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 1 });
  c.router.update('w', { redundancy: 3 });
  await run(c, clock, 2000);
  assert.equal(c.router.replicasOf('w').length, 3);
  assert.ok(c.nodes.get(a)!.agent.inventory().replicas.length === 1);
  c.router.update('w', { redundancy: 2 });
  await run(c, clock, 4000);
  assert.equal(c.router.replicasOf('w').length, 2);
  const onAgents = [...c.nodes.values()].filter((n) => n.agent.replicaState('w') !== null).length;
  assert.equal(onAgents, 2, 'surplus standby removed from its host');
  assert.deepEqual(c.activeNodes('w'), [a], 'ACTIVE untouched');
  c.stop();
});

test('insufficient nodes: placement degrades gracefully and recovers when a node comes back', async () => {
  const { c, clock, events } = await bootCluster({ topology: [
    { id: 'n1', provider: 'hetzner', region: 'nbg1' },
    { id: 'n2', provider: 'ovh', region: 'gra' },
  ] });
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  c.hammer(a);
  await run(c, clock, 15_000);
  assert.equal(c.activeNodes('w').length, 1);
  assert.ok(eventsNamed(events, Ev.PLACEMENT_INSUFFICIENT).length > 0);
  await c.revive(a);
  await run(c, clock, 5000);
  assert.equal(c.router.replicasOf('w').length, 2);
  c.stop();
});

test('app crash (the workload process exits on its own): standby resumes from the last committed checkpoint, same connection, exactly-once', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'alerts', redundancy: 2 });
  await run(c, clock, 5000);
  assert.equal(c.crashWorkload('alerts'), a);
  await run(c, clock, 15_000);
  const [b] = c.activeNodes('alerts');
  assert.ok(b && b !== a, `promoted a standby (got ${b})`);
  assert.equal(eventsNamed(events, Ev.WORKLOAD_EXITED, (e) => e.nodeId === a).length, 1);
  assert.equal(eventsNamed(events, Ev.WORKLOAD_STATE_LOST).length, 0, 'not a cold start');
  assert.equal(c.processesOf('alerts'), 1, 'the dead process was cleaned up; exactly one runs');
  assert.equal(c.router.replicasOf('alerts').length, 2, 'healed back to N=2');
  const db = c.db.analyze('alerts');
  assert.equal(db.duplicates, 0, 'output since the last checkpoint never left, so nothing is replayed');
  assert.equal(db.gaps, 0);
  assert.equal(db.connections, 1, 'the restored process keeps its TCP connection');
  assertFenceBeforePromote(events);
  c.stop();
});

test('app crash with N=1: cold restart, reported as state loss', async () => {
  const { c, clock, events } = await bootCluster();
  await deploy(c, clock, { name: 'solo', redundancy: 1 });
  await run(c, clock, 3000);
  assert.ok(c.crashWorkload('solo'));
  await run(c, clock, 15_000);
  assert.equal(c.activeNodes('solo').length, 1);
  assert.ok(eventsNamed(events, Ev.WORKLOAD_STATE_LOST, (e) => e.workloadId === 'solo').length >= 1);
  assert.ok(c.db.analyze('solo').connections >= 2, 'a cold start opens a new connection');
  c.stop();
});

test('crash loop: the crash budget quarantines the workload instead of failing over forever; release resumes it', async () => {
  const { c, clock, events } = await bootCluster();
  await deploy(c, clock, { name: 'buggy', redundancy: 3 });
  await run(c, clock, 5000);
  // A deterministic bug: the process dies again right after every restore.
  for (let i = 0; i < 3; i++) {
    assert.ok(c.crashWorkload('buggy'), `crash ${i + 1} hit an ACTIVE`);
    await run(c, clock, 15_000);
  }
  const w = c.router.workloads.get('buggy')!;
  assert.equal(w.phase, 'QUARANTINED');
  assert.equal(eventsNamed(events, Ev.WORKLOAD_QUARANTINED).length, 1);
  assert.equal(eventsNamed(events, Ev.WORKLOAD_EXITED).length, 3);
  assert.equal(c.activeNodes('buggy').length, 0, 'nothing is promoted while quarantined');
  assert.equal(c.processesOf('buggy'), 0, 'nothing runs');
  const quiet = c.db.analyze('buggy').rows;
  await run(c, clock, 30_000);
  assert.equal(c.db.analyze('buggy').rows, quiet, 'no output while quarantined');
  assert.ok(c.router.replicasOf('buggy').some((r) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null), 'a standby keeps the pre-crash checkpoint');
  assert.equal(eventsNamed(events, Ev.WORKLOAD_STATE_LOST).length, 0);

  // The quarantine is durable: a restarted router does not fail it over.
  c.killRouter();
  await run(c, clock, 3000);
  await c.startRouter();
  await run(c, clock, 15_000);
  assert.equal(c.router.workloads.get('buggy')!.phase, 'QUARANTINED');
  assert.equal(c.processesOf('buggy'), 0);

  await c.router.release('buggy');
  await run(c, clock, 10_000);
  assert.equal(c.router.workloads.get('buggy')!.phase, 'RUNNING');
  assert.equal(c.activeNodes('buggy').length, 1, 'released: the freshest standby is promoted');
  const db = c.db.analyze('buggy');
  assert.ok(db.rows > quiet, 'output resumes');
  assert.equal(db.duplicates, 0);
  assert.equal(db.gaps, 0);
  assert.equal(db.connections, 1, 'same connection across three crashes and the quarantine');
  assertFenceBeforePromote(events);
  c.stop();
});

test('crash budget: exits spread beyond the window never quarantine', async () => {
  const { c, clock, events } = await bootCluster({ routerConfig: { crashLoopWindowMs: 20_000 } });
  await deploy(c, clock, { name: 'flaky', redundancy: 2 });
  await run(c, clock, 5000);
  for (let i = 0; i < 4; i++) {
    assert.ok(c.crashWorkload('flaky'));
    await run(c, clock, 25_000);
  }
  assert.equal(c.router.workloads.get('flaky')!.phase, 'RUNNING');
  assert.equal(eventsNamed(events, Ev.WORKLOAD_QUARANTINED).length, 0);
  assert.equal(c.activeNodes('flaky').length, 1);
  c.stop();
});

test('N=1 router-only partition: the cut-off node stops releasing output (router lease) before a second copy is cold-started', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'solo-lease', redundancy: 1 });
  await run(c, clock, 3000);
  const zombie = c.nodes.get(a)!;
  assert.ok(zombie.network.stats.sent > 0, 'emits while leased');
  c.partitionFromRouter(a); // still reaches the gateway, peers and the internet
  // The lease (0.6 × the 10s DEAD timeout) runs out well before the router declares the node dead.
  await run(c, clock, 7000);
  const sentAtExpiry = zombie.network.stats.sent;
  assert.ok(eventsNamed(events, 'output_commit.lease_expired', (e) => e.nodeId === a).length > 0);
  await run(c, clock, 15_000);
  const [b] = c.activeNodes('solo-lease').filter((n) => n !== a);
  assert.ok(b, 'the router cold-started a copy elsewhere');
  assert.ok(c.activeNodes('solo-lease').includes(a), 'the zombie still believes it is ACTIVE');
  assert.equal(zombie.network.stats.sent, sentAtExpiry, 'but released nothing since its lease expired, gateway or not');
  assert.ok(zombie.network.held('solo-lease') > 0, 'its output is held instead');
  c.heal(a, 'router');
  await run(c, clock, 5000);
  assert.deepEqual(c.activeNodes('solo-lease'), [b], 'zombie self-fenced on its first answered heartbeat');
  assert.equal(zombie.network.stats.sent, sentAtExpiry, 'held output was dropped, never released');
  c.stop();
});

test('minority partition (N=2): ACTIVE and its only standby cut off from the router together stop releasing before the router cold-starts a copy', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'pair', redundancy: 2 });
  await run(c, clock, 3000);
  const b = c.router.replicasOf('pair').find((r) => r.nodeId !== a)!.nodeId;
  const old = c.nodes.get(a)!;
  c.partitionFromRouter(a);
  c.partitionFromRouter(b); // a and b still reach each other: b keeps acking a's checkpoints
  await run(c, clock, 7000);
  const sentAtExpiry = old.network.stats.sent;
  await run(c, clock, 20_000);
  const others = c.activeNodes('pair').filter((n) => n !== a);
  assert.equal(others.length, 1, 'the router started a copy on the reachable side');
  assert.ok(eventsNamed(events, Ev.WORKLOAD_STATE_LOST).length > 0, 'cold start, reported');
  assert.equal(old.network.stats.sent, sentAtExpiry, 'the cut-off ACTIVE released nothing after its lease, although its standby acked');
  c.heal(a, 'router');
  c.heal(b, 'router');
  await run(c, clock, 5000);
  assert.deepEqual(c.activeNodes('pair'), others, 'old ACTIVE self-fenced');
  assert.equal(old.network.stats.sent, sentAtExpiry);
  c.stop();
});

test('mixed x64/arm64 cluster: replicas, failover, heal, move and resume stay on the platform the state was taken on', async () => {
  const topology = [
    { id: 'x1', provider: 'hetzner', region: 'nbg1', platform: 'x64' },
    { id: 'x2', provider: 'ovh', region: 'gra', platform: 'x64' },
    { id: 'x3', provider: 'hetzner', region: 'hel1', platform: 'x64' },
    { id: 'a1', provider: 'hetzner', region: 'fsn1', platform: 'arm64' },
    { id: 'a2', provider: 'ovh', region: 'bhs', platform: 'arm64' },
  ];
  const { c, clock } = await bootCluster({ topology });
  const plat = (id: string) => topology.find((t) => t.id === id)!.platform;
  const replicaPlatforms = () => new Set(c.router.replicasOf('mx').filter((r) => r.state !== 'FENCED_DEAD').map((r) => plat(r.nodeId)));
  const a = await deploy(c, clock, { name: 'mx', redundancy: 2 });
  await run(c, clock, 3000);
  const p = plat(a);
  assert.deepEqual([...replicaPlatforms()], [p], 'ACTIVE and standby on one platform');

  c.hammer(a);
  await run(c, clock, 20_000);
  const [b] = c.activeNodes('mx');
  assert.equal(plat(b!), p, 'failover promoted a same-platform standby');
  assert.deepEqual([...replicaPlatforms()], [p], 'heal placed the replacement standby on the same platform');

  const other = topology.find((t) => t.platform !== p)!.id;
  await assert.rejects(c.move('mx', other), /checkpoints do not cross platforms/);
  await c.pause('mx');
  await run(c, clock, 2000);
  await assert.rejects(c.resume('mx', other), /snapshot of .* was taken on/);
  await c.resume('mx');
  await run(c, clock, 3000);
  assert.equal(plat(c.activeNodes('mx')[0]!), p, 'default resume target matches the snapshot');
  c.stop();
});

test("mixed Intel/AMD x86 pool, cpu 'native': state only moves to CPUs with every ISA feature of the CPU the process started on", async () => {
  // Measured on Hetzner (docs/HETZNER-X86.md): a process started on AMD EPYC (SHA-NI, VAES) dies
  // with SIGILL when restored on Intel Skylake; the other direction works.
  const INTEL = 'x64|aes,avx,avx2,avx512bw,avx512f,bmi2,pclmulqdq';
  const AMD = 'x64|aes,avx,avx2,avx512bw,avx512f,bmi2,gfni,pclmulqdq,sha_ni,vaes';
  const amd = [
    { id: 'a1', provider: 'hetzner', region: 'nbg1', platform: AMD },
    { id: 'a2', provider: 'ovh', region: 'gra', platform: AMD },
  ];
  const intel = [
    { id: 'i1', provider: 'hetzner', region: 'fsn1', platform: INTEL },
    { id: 'i2', provider: 'ovh', region: 'bhs', platform: INTEL },
  ];
  const { c, clock } = await bootCluster({ topology: intel });
  const ib = await deploy(c, clock, { name: 'ib', redundancy: 2 });
  await run(c, clock, 3000);
  for (const n of amd) await c.addNode(n);
  await run(c, clock, 3000);
  // The AMD nodes are the least loaded: the new workload starts there.
  const ab = await deploy(c, clock, { name: 'ab', redundancy: 2, cpu: 'native' });
  await run(c, clock, 3000);
  const isAmd = (id: string) => id.startsWith('a');
  const live = (w: string) => c.router.replicasOf(w).filter((r) => r.state !== 'FENCED_DEAD').map((r) => r.nodeId);
  assert.ok(isAmd(ab), `ab started on AMD (got ${ab})`);
  assert.ok(live('ab').every(isAmd), `AMD-started state never placed on Intel: ${live('ab')}`);
  await assert.rejects(c.move('ab', 'i1'), /lacking .*sha_ni/);

  // Intel-started state may run on AMD (a superset) and come back.
  assert.ok(!isAmd(ib));
  const m1 = c.move('ib', 'a1');
  await run(c, clock, 5000);
  await m1;
  assert.deepEqual(c.activeNodes('ib'), ['a1']);
  const m2 = c.move('ib', 'i2');
  await run(c, clock, 5000);
  await m2;
  assert.deepEqual(c.activeNodes('ib'), ['i2'], 'moved back to Intel: bound to the CPU it started on, not the one it ran on');

  // Failover of the AMD-started workload promotes an AMD standby even with Intel nodes idle.
  c.hammer(c.activeNodes('ab')[0]!);
  await run(c, clock, 20_000);
  assert.ok(c.activeNodes('ab').every(isAmd), `failed over to AMD: ${c.activeNodes('ab')}`);
  const p = c.pause('ab');
  await run(c, clock, 2000);
  await p;
  await assert.rejects(c.resume('ab', 'i1'), /snapshot of ab was taken on x64 \(10 ISA features\), lacking/);
  c.stop();
});

test('mixed Intel/AMD x86 pool (default cpu pool): a process started on AMD hides what Intel lacks and moves both ways', async () => {
  const INTEL = 'x64|aes,avx,avx2,avx512bw,avx512f,bmi2,pclmulqdq';
  const AMD = 'x64|aes,avx,avx2,avx512bw,avx512f,bmi2,gfni,pclmulqdq,sha_ni,vaes';
  const topology = [
    { id: 'i1', provider: 'hetzner', region: 'fsn1', platform: INTEL },
    { id: 'a1', provider: 'hetzner', region: 'nbg1', platform: AMD },
    { id: 'a2', provider: 'ovh', region: 'gra', platform: AMD },
  ];
  const { c, clock } = await bootCluster({ topology });
  const first = await deploy(c, clock, { name: 'pb', redundancy: 2, env: { GLIBC_TUNABLES: 'glibc.malloc.arena_max=2' } });
  await run(c, clock, 3000);
  // Wherever it started, it is bound to what all three share, so it moves to every node.
  const env = c.nodes.get(first)!.checkpoint.specs.get('pb')!.env!;
  assert.ok(first.startsWith('a'), `started on an AMD node (got ${first})`);
  assert.equal(env.OPENSSL_ia32cap, '~0x0:~0x30020000000', 'SHA-NI (29), GFNI (40) and VAES (41) hidden from OpenSSL');
  assert.equal(env.GLIBC_TUNABLES, 'glibc.malloc.arena_max=2', 'nothing glibc dispatches on was hidden; own tunables kept');
  for (const to of ['a1', 'i1', 'a2', 'i1']) {
    if (c.activeNodes('pb')[0] === to) continue;
    const m = c.move('pb', to);
    await run(c, clock, 5000);
    await m;
    assert.deepEqual(c.activeNodes('pb'), [to]);
  }
  c.stop();
});

test('router-only partition while the standby is writing a checkpoint: the promotion waits for the write (no torn restore)', async () => {
  // Found by the real-kernel matrix (partition-router): the cut-off ACTIVE still reached its
  // standby, a push was mid-write when the router promoted it, and CRIU restored a cwd file from a
  // different checkpoint than memory ("journal has bad size"). The agent then stayed PROMOTING.
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'tw', redundancy: 2 });
  await run(c, clock, 3000);
  const s = c.router.replicasOf('tw').find((r) => r.state === 'PASSIVE_STANDBY')!.nodeId;
  const drv = c.nodes.get(s)!.checkpoint;
  let open!: () => void;
  drv.applyGate = new Promise<void>((r) => (open = r));
  await run(c, clock, 1000); // a push from the ACTIVE is now half-written on the standby
  c.partitionFromRouter(a);
  await run(c, clock, 12_000); // the router declares the ACTIVE dead and promotes the standby
  drv.applyGate = null;
  open();
  await run(c, clock, 8000);
  // (The cut-off old ACTIVE still believes it is ACTIVE: a fenced zombie, as in the N=1 lease test.)
  assert.equal(c.router.replicasOf('tw').find((r) => r.state === 'ACTIVE')?.nodeId, s);
  assert.ok(c.activeNodes('tw').includes(s));
  const torn = eventsNamed(events, Ev.PROMOTE_FAILED, (e) => /torn|bad size/.test(String(e.error)));
  assert.equal(torn.length, 0, `restored a half-written image: ${JSON.stringify(torn[0])}`);
  assert.equal(eventsNamed(events, Ev.WORKLOAD_STATE_LOST, (e) => e.workloadId === 'tw').length, 0);
  c.stop();
});

test('a standby holding the checkpoint fails to restore (transient): retried, never replaced by a cold start on an empty standby', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'rt', redundancy: 2 });
  await run(c, clock, 3000);
  const s = c.router.replicasOf('rt').find((r) => r.state === 'PASSIVE_STANDBY')!.nodeId;
  c.nodes.get(s)!.checkpoint.failRestores = 2;
  c.hammer(a);
  await run(c, clock, 30_000);
  assert.deepEqual(c.activeNodes('rt'), [s], 'the checkpoint holder took over once its restore worked');
  assert.equal(eventsNamed(events, Ev.WORKLOAD_STATE_LOST, (e) => e.workloadId === 'rt').length, 0, 'no cold start while a checkpoint existed');
  assert.ok(eventsNamed(events, Ev.PROMOTE_FAILED, (e) => e.workloadId === 'rt').length >= 2, 'the injected failures happened');
  c.stop();
});

test('a node that dies silently (RPCs hang, no reset) is failed away from within the heartbeat timeout, even while new replicas are being placed', async () => {
  const { c, clock, events } = await bootCluster({ routerConfig: { heartbeatTimeoutMs: 4000 } });
  const victim = await deploy(c, clock, { name: 'victim', redundancy: 3 });
  await run(c, clock, 3000);
  // Power loss, but the address keeps black-holing: every RPC to it waits a full RPC timeout (5s)
  // before failing, as against a real dead host (no RST, no ICMP).
  const t0 = clock.now();
  c.net.blackhole(victim, 5_000, (ms) => new Promise((r) => clock.setTimeout(r, ms)));
  c.hammer(victim);
  // Workloads that need every node (N=5 on 5 nodes) arrive right then: placing them has to try the
  // dying node, which must not hold up failover of the workload that was ACTIVE on it.
  await clock.advance(500);
  for (let i = 0; i < 4; i++) c.router.deploy({ name: `wide${i}`, redundancy: 5 });
  let promotedAt: number | null = null;
  for (let t = 0; t < 60_000 && promotedAt === null; t += 250) {
    await clock.advance(250);
    const [a] = c.activeNodes('victim');
    if (a && a !== victim) promotedAt = clock.now();
  }
  assert.ok(promotedAt !== null, 'victim failed over');
  const ms = promotedAt! - t0;
  // heartbeatTimeoutMs (4s) + at most one RPC timeout already in flight, not one per workload.
  assert.ok(ms <= 4_000 + 5_000 + 1_000, `failover took ${ms}ms`);
  assertFenceBeforePromote(events);
  c.stop();
});

test('a heartbeat built mid-promotion (still PROMOTING at the new epoch) does not fail over the fresh ACTIVE', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'mover', redundancy: 2 });
  await run(c, clock, 3000);
  const to = c.router.replicasOf('mover').find((r) => r.nodeId !== a)!.nodeId;
  await c.router.move('mover', { to });
  await run(c, clock, 500);
  assert.deepEqual(c.activeNodes('mover'), [to]);
  const epoch = c.router.workloads.get('mover')!.epoch;
  // The heartbeat the target sent while it was still finishing the promotion, arriving late.
  const n = c.nodes.get(to)!;
  const reports = (n.agent as unknown as { reports(): Array<{ workloadId: string; state: string; epoch: number }> }).reports();
  for (const r of reports) if (r.workloadId === 'mover') Object.assign(r, { state: 'PROMOTING', epoch });
  const spec = n.spec;
  c.router.heartbeat({ nodeId: to, provider: spec.provider, region: spec.region, platform: spec.platform, address: `sim://${to}`, sentAt: clock.now() - 200, nodeLatencyMs: null, replicas: reports } as never);
  await run(c, clock, 5000);
  assert.deepEqual(c.activeNodes('mover'), [to], 'still ACTIVE where it was moved');
  assert.equal(c.router.workloads.get('mover')!.epoch, epoch, 'no failover');
  assert.equal(eventsNamed(events, 'replica.active_missing').length, 0);
  c.stop();
});

test('a heartbeat built before the promotion (standby at the old epoch) that arrives late does not fail over the fresh ACTIVE', async () => {
  // With several routers an agent retries the same heartbeat on the next router after a timeout,
  // so a report from before the PROMOTE can land after it.
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'late', redundancy: 2 });
  await run(c, clock, 3000);
  const to = c.router.replicasOf('late').find((r) => r.nodeId !== a)!.nodeId;
  const n = c.nodes.get(to)!;
  const before = (n.agent as unknown as { reports(): Array<{ workloadId: string; state: string; epoch: number }> }).reports().map((r) => ({ ...r }));
  assert.equal(before.find((r) => r.workloadId === 'late')!.state, 'PASSIVE_STANDBY');
  await c.router.move('late', { to });
  await run(c, clock, 500);
  assert.deepEqual(c.activeNodes('late'), [to]);
  const epoch = c.router.workloads.get('late')!.epoch;
  assert.ok(before.find((r) => r.workloadId === 'late')!.epoch < epoch);
  const spec = n.spec;
  c.router.heartbeat({ nodeId: to, provider: spec.provider, region: spec.region, platform: spec.platform, address: `sim://${to}`, sentAt: clock.now() - 1500, nodeLatencyMs: null, replicas: before } as never);
  await run(c, clock, 5000);
  assert.deepEqual(c.activeNodes('late'), [to], 'still ACTIVE where it was promoted');
  assert.equal(c.router.workloads.get('late')!.epoch, epoch, 'no second failover');
  assert.equal(eventsNamed(events, 'replica.active_missing').length, 0);
  c.stop();
});

test('self-fence: concurrent fences run once, and a failing network lock still kills the process (never orphaned)', async () => {
  const { c, clock, events } = await bootCluster();
  const active = await deploy(c, clock, { name: 'sf', command: ['app'], redundancy: 2 });
  const node = c.nodes.get(active)!;
  let kills = 0;
  const kill = node.checkpoint.kill.bind(node.checkpoint);
  node.checkpoint.kill = async (wid: string) => {
    kills++;
    return kill(wid);
  };
  node.network.lock = async () => {
    throw new Error('nft: Device or resource busy');
  };
  const epoch = node.agent.replicaEpoch('sf')!;
  // Several queued fence/assign calls answered at once (after a partition or a freeze).
  await Promise.all([1, 2, 3].map(() => node.agent.fence({ workloadId: 'sf', epoch: epoch + 1 } as never)));
  assert.equal(kills, 1, 'one fence, one kill');
  assert.equal(node.checkpoint.counterOf('sf'), null, 'the process is gone despite the lock failure');
  assert.equal(node.agent.replicaState('sf'), null);
  assert.ok(events.recent().some((e) => e.event === 'replica.self_fence_step_failed' && e.step === 'lock'));
  assert.equal(events.recent().filter((e) => e.event === Ev.REPLICA_SELF_FENCED && e.nodeId === active).length, 1);
});

test('a slow self-fence of an old copy never destroys the namespace of a newer copy of the same workload on that node', async () => {
  const { c, clock } = await bootCluster();
  const active = await deploy(c, clock, { name: 'nx', command: ['app'], redundancy: 2 });
  const node = c.nodes.get(active)!;
  const spec = (node.agent as unknown as { replicas: Map<string, { spec: unknown; vip: string }> }).replicas.get('nx')!;
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  const kill = node.checkpoint.kill.bind(node.checkpoint);
  node.checkpoint.kill = async (wid: string) => {
    await gate; // a kill that takes a while (process exit, netns sweep on a loaded host)
    return kill(wid);
  };
  const epoch = node.agent.replicaEpoch('nx')!;
  const fenced = node.agent.fence({ workloadId: 'nx', epoch: epoch + 1 } as never);
  // The router places a fresh standby of the same workload on this node meanwhile.
  const provisioned = node.agent.provision({ spec: spec.spec, vip: spec.vip, epoch: epoch + 1, activeNodeId: 'elsewhere' } as never);
  await Promise.resolve();
  release();
  await Promise.all([fenced, provisioned]);
  assert.equal(node.agent.replicaState('nx'), 'PASSIVE_STANDBY');
  assert.ok((node.network as unknown as { ns: Map<string, unknown> }).ns.has('nx'), 'the new standby keeps its namespace');
});
