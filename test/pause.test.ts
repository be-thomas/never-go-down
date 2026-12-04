import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Ev, FakeClock, ReplicaState, WorkloadPhase } from '@ngd/shared';
import type { SimCluster } from 'nevergodown';
import { assertFenceBeforePromote, bootCluster, deploy, eventsNamed, run } from './helpers.ts';

/** Await a router operation that itself waits on the (fake) clock, while time advances. */
async function during<T>(c: SimCluster, clock: FakeClock, p: Promise<T>, ms = 3000): Promise<T> {
  let done = false;
  const out = p.finally(() => (done = true));
  for (let t = 0; t < ms && !done; t += 50) {
    await clock.advance(50);
    c.assertInvariants();
  }
  return out;
}

function noReplayNoLoss(c: SimCluster, wid: string) {
  const db = c.db.analyze(wid);
  assert.equal(db.duplicates, 0, `${wid}: no replayed side effects`);
  assert.equal(db.gaps, 0, `${wid}: no lost side effects`);
  assert.equal(db.epochRegressions + db.multiWriterEpochs, 0, `${wid}: no split brain`);
  return db;
}

// ───────────────────────────── strict T0 -> T1 output holding ─────────────────────────────

test('strict holding: packets leave only after every standby acked the checkpoint that produced them', async () => {
  const { c, clock } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 3 });
  await run(c, clock, 2000);
  const standbys = c.router.replicasOf('w').filter((r) => r.nodeId !== a).map((r) => r.nodeId);
  // One standby stops acknowledging: output must stall (not leak) until the router evicts it.
  c.partition(a, standbys[0]!);
  const rows0 = c.db.analyze('w').rows;
  await run(c, clock, 1000);
  assert.ok(c.nodes.get(a)!.network.held('w') > 0, 'output is being held');
  assert.equal(c.db.analyze('w').rows, rows0, 'nothing released while a standby lags');
  await run(c, clock, 3000);
  assert.ok(!c.router.replicasOf('w').some((r) => r.nodeId === standbys[0]), 'lagging standby evicted via the router (and not re-placed there)');
  assert.equal(c.router.replicasOf('w').length, 3, 'replaced on another node');
  assert.ok(c.db.analyze('w').rows > rows0 + 10, 'output flows again without it');
  noReplayNoLoss(c, 'w');
  c.stop();
});

test('a slow LAST standby is kept (not evicted): output resumes the moment it catches up, not when a whole node returns', async () => {
  // Two nodes only: evicting the standby would leave nothing to place a replacement on.
  const { c, clock } = await bootCluster({ topology: [
    { id: 'n1', provider: 'p', region: 'r1' },
    { id: 'n2', provider: 'p', region: 'r2' },
  ] });
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 2000);
  const sb = c.router.replicasOf('w').find((r) => r.nodeId !== a)!.nodeId;
  c.partition(a, sb); // checkpoint pushes fail, the standby still heartbeats the router
  const rows0 = c.db.analyze('w').rows;
  await run(c, clock, 6000); // well past standbyEvictMs (2s)
  assert.equal(c.db.analyze('w').rows, rows0, 'held while the only standby lags (strict)');
  assert.ok(c.router.replicasOf('w').some((r) => r.nodeId === sb), 'the last standby is not evicted for being slow');
  c.heal(a, sb);
  await run(c, clock, 1500);
  assert.ok(c.db.analyze('w').rows > rows0 + 5, 'output flows again as soon as it acknowledges');
  noReplayNoLoss(c, 'w');
  c.stop();
});

test('a LAST standby silent for lastStandbyEvictMs is still replaced', async () => {
  const { c, clock } = await bootCluster({ agentConfig: { lastStandbyEvictMs: 5000 } });
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 2000);
  const sb = c.router.replicasOf('w').find((r) => r.nodeId !== a)!.nodeId;
  c.partition(a, sb);
  await run(c, clock, 3000);
  assert.ok(c.router.replicasOf('w').some((r) => r.nodeId === sb), 'kept while within lastStandbyEvictMs');
  await run(c, clock, 4000);
  assert.ok(!c.router.replicasOf('w').some((r) => r.nodeId === sb), 'evicted after lastStandbyEvictMs');
  assert.equal(c.router.replicasOf('w').length, 2, 'replaced on another node');
  noReplayNoLoss(c, 'w');
  c.stop();
});

test('activity-gated checkpoints: egress triggers a coalesced dump, an idle workload skips dumps entirely', async () => {
  const { c, clock } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 2000);
  const agent = c.nodes.get(a)!.agent;
  const busy = agent.syncStats('w')!;
  assert.ok(busy.egressTriggered > 10, 'writes drive checkpoints');
  // Release latency: each write is committed within the 5ms coalescing window (+ instant sim RPCs).
  const db = c.db.rows.get('w')!;
  const last = db.at(-1)!;
  assert.ok(clock.now() - last.at < 200, 'writes are not held for a fixed sync interval');

  c.nodes.get(a)!.checkpoint.setIdle('w', true); // read-only phase: no writes, no dirty pages
  await run(c, clock, 1000);
  const s1 = agent.syncStats('w')!;
  await run(c, clock, 5000);
  const s2 = agent.syncStats('w')!;
  assert.equal(s2.dumps, s1.dumps, 'no pre-dumps while idle');
  assert.ok(s2.idleSkips >= 5, 'idle loop ran and skipped (zero dirty pages)');
  c.nodes.get(a)!.checkpoint.setIdle('w', false);
  await run(c, clock, 1000);
  assert.ok(agent.syncStats('w')!.dumps > s2.dumps, 'checkpoints resume with egress');
  noReplayNoLoss(c, 'w');
  c.stop();
});

// ───────────────────────────── pause / resume ─────────────────────────────

test('pause: network-lock, durable snapshot, 0 processes anywhere; resume on a different host keeps the TCP connection', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'bot', redundancy: 3 });
  await run(c, clock, 3000);
  const conn = c.nodes.get(a)!.checkpoint.connOf('bot');
  const epoch0 = c.router.workloads.get('bot')!.epoch;

  const w = await c.pause('bot');
  assert.equal(w.phase, WorkloadPhase.PAUSED);
  assert.equal(w.epoch, epoch0 + 1, 'pause bumps the epoch');
  assert.equal(c.gateway.state('bot')!.activeNodeId, null, 'gateway network-locked');
  assert.equal(c.processesOf('bot'), 0, '0 CPU / 0 RAM: no process anywhere');
  assert.equal(c.router.replicasOf('bot').length, 0, 'standbys released too');
  for (const n of c.nodes.values()) assert.equal(n.agent.replicaState('bot'), null);
  const snap = w.snapshot!;
  assert.ok(c.objects.blobs.has(snap.key) && snap.bytes > 0 && snap.sha256.length === 64);
  assert.ok(eventsNamed(events, Ev.WORKLOAD_PAUSED).length === 1);

  const rowsPaused = c.db.analyze('bot').rows;
  await run(c, clock, 20_000);
  assert.equal(c.db.analyze('bot').rows, rowsPaused, 'nothing runs while paused');
  assert.equal(c.processesOf('bot'), 0, 'converge does not resurrect a paused workload');
  assert.equal(c.router.replicasOf('bot').length, 0);

  const target = [...c.nodes.keys()].find((id) => id !== a)!;
  const r = await c.resume('bot', target);
  assert.equal(r.phase, WorkloadPhase.RUNNING);
  assert.equal(r.activeNodeId, target);
  assert.equal(r.epoch, epoch0 + 2, 'resume bumps the epoch again');
  assert.equal(r.snapshot, null, 'snapshot consumed');
  assert.ok(!c.objects.blobs.has(snap.key), 'consumed snapshot deleted');
  assert.deepEqual(c.activeNodes('bot'), [target]);
  assert.equal(c.nodes.get(target)!.checkpoint.connOf('bot'), conn, 'TCP_REPAIR: the same connection continues');
  await run(c, clock, 5000);
  assert.equal(c.router.replicasOf('bot').length, 3, 'standbys re-provisioned after resume');
  const db = noReplayNoLoss(c, 'bot');
  assert.equal(db.connections, 1, 'the database never saw a reconnect');
  assert.ok(db.rows > rowsPaused + 20, 'resumed workload writes again');
  assertFenceBeforePromote(events);
  c.stop();
});

test('pause + resume N=1 on the same host (default target is the original node)', async () => {
  const { c, clock } = await bootCluster();
  const a = await deploy(c, clock, { name: 'solo', redundancy: 1 });
  await run(c, clock, 2000);
  await c.pause('solo');
  await run(c, clock, 3000);
  const r = await c.resume('solo');
  assert.equal(r.activeNodeId, a);
  await run(c, clock, 2000);
  const db = noReplayNoLoss(c, 'solo');
  assert.equal(db.connections, 1);
  c.stop();
});

test('pause is idempotent, resume of a running workload is a no-op, and pause/resume can repeat', async () => {
  const { c, clock } = await bootCluster();
  await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 1000);
  for (let i = 0; i < 3; i++) {
    await c.pause('w');
    const again = await c.pause('w');
    assert.equal(again.phase, WorkloadPhase.PAUSED);
    await run(c, clock, 1000);
    await c.resume('w');
    const noop = await c.resume('w');
    assert.equal(noop.phase, WorkloadPhase.RUNNING);
    await run(c, clock, 2000);
  }
  const db = noReplayNoLoss(c, 'w');
  assert.equal(db.connections, 1);
  c.stop();
});

test('pause upload fails: rolled back, the frozen ACTIVE is resumed in place under a new epoch, no replay', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 2000);
  c.objects.failNextPut = 1;
  await assert.rejects(c.pause('w'), /PAUSE_FAILED|rolled back/);
  const w = c.router.workloads.get('w')!;
  assert.equal(w.phase, WorkloadPhase.RUNNING);
  assert.deepEqual(c.activeNodes('w'), [a], 'same host keeps running');
  assert.deepEqual(c.egressCapable('w'), [a], 'and can egress again under the new epoch');
  assert.equal(c.gateway.state('w')!.activeNodeId, a);
  await run(c, clock, 3000);
  const db = noReplayNoLoss(c, 'w');
  assert.equal(db.connections, 1);
  assert.ok(eventsNamed(events, Ev.PAUSE_FAILED).length > 0);
  c.stop();
});

test('pause dump fails (CRIU TCP repair): rolled back, the live process is re-keyed in place, still protected, no replay', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 2000);
  c.nodes.get(a)!.checkpoint.failFinalDumps = 3; // every retry fails
  const p = c.pause('w');
  p.catch(() => {});
  await run(c, clock, 1000); // the agent's retry back-off runs on the simulated clock
  await assert.rejects(p, /PAUSE_FAILED|rolled back/);
  const w = c.router.workloads.get('w')!;
  assert.equal(w.phase, WorkloadPhase.RUNNING);
  assert.deepEqual(c.activeNodes('w'), [a], 'same process keeps running on the same host (no failover)');
  assert.deepEqual(c.egressCapable('w'), [a]);
  assert.equal(c.gateway.state('w')!.activeNodeId, a);
  await run(c, clock, 3000);
  assert.ok(c.router.replicasOf('w').some((r) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null), 'protected by an in-sync standby again');
  const db = noReplayNoLoss(c, 'w');
  assert.equal(db.connections, 1, 'the same connection: nothing restarted');
  assert.ok(eventsNamed(events, Ev.PAUSE_FAILED).length > 0);
  // and a later pause succeeds
  await c.pause('w');
  assert.equal(c.router.workloads.get('w')!.phase, WorkloadPhase.PAUSED);
  await c.resume('w');
  await run(c, clock, 2000);
  assert.equal(noReplayNoLoss(c, 'w').connections, 1);
  c.stop();
});

test('corrupt snapshot: resume is rejected (SHA-256), the workload stays PAUSED, a later resume succeeds', async () => {
  const { c, clock, events } = await bootCluster();
  await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 2000);
  await c.pause('w');
  c.objects.corruptNext = 1;
  await assert.rejects(c.resume('w'), /SNAPSHOT_CORRUPT|sha256/);
  assert.equal(c.router.workloads.get('w')!.phase, WorkloadPhase.PAUSED);
  assert.equal(c.processesOf('w'), 0);
  assert.equal(c.gateway.state('w')!.activeNodeId, null, 'network-lock re-installed');
  assert.ok(eventsNamed(events, Ev.SNAPSHOT_CORRUPT).length === 1);
  await c.resume('w');
  await run(c, clock, 2000);
  const db = noReplayNoLoss(c, 'w');
  assert.equal(db.connections, 1);
  c.stop();
});

test('pause rejected while there is no healthy ACTIVE; resume refuses a dead host', async () => {
  const { c, clock } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 1000);
  c.hammer(a);
  await run(c, clock, 12_000); // declared dead → failover
  await c.pause('w');
  await assert.rejects(c.resume('w', a), /DEAD/);
  await c.resume('w');
  await run(c, clock, 2000);
  assert.equal(c.activeNodes('w').length, 1);
  c.stop();
});

// ───────────────────────────── move ─────────────────────────────

test('move: live migration to a chosen host with a 0 state gap and the same TCP connection', async () => {
  const { c, clock, events } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 2000);
  const conn = c.nodes.get(a)!.checkpoint.connOf('w');
  const dest = [...c.nodes.keys()].find((id) => id !== a && !c.router.replicasOf('w').some((r) => r.nodeId === id))!;
  const w = await during(c, clock, c.move('w', dest));
  assert.equal(w.activeNodeId, dest);
  assert.deepEqual(c.activeNodes('w'), [dest]);
  assert.equal(c.nodes.get(dest)!.checkpoint.connOf('w'), conn);
  assert.equal(eventsNamed(events, Ev.HANDOFF_DRAINED).at(-1)!.acked, true, 'final state shipped');
  await run(c, clock, 3000);
  assert.equal(c.router.replicasOf('w').length, 2, 'back to N');
  const db = noReplayNoLoss(c, 'w');
  assert.equal(db.connections, 1);
  assertFenceBeforePromote(events);
  c.stop();
});

test('move of a PAUSED workload resumes it on the destination', async () => {
  const { c, clock } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 1000);
  await c.pause('w');
  const dest = [...c.nodes.keys()].find((id) => id !== a)!;
  const w = await c.move('w', dest);
  assert.equal(w.activeNodeId, dest);
  assert.equal(w.phase, WorkloadPhase.RUNNING);
  c.stop();
});

// ───────────────────────────── crashes in the middle ─────────────────────────────

test('router crashes after the network-lock but before the agent dumps: new router rolls back to RUNNING safely', async () => {
  const { c, clock, events } = await bootCluster();
  await deploy(c, clock, { name: 'w', redundancy: 3 });
  await run(c, clock, 2000);
  c.hooks.beforePause = () => {
    c.killRouter();
    return new Promise<void>(() => {});
  };
  void c.pause('w').catch(() => {});
  await run(c, clock, 1000);
  assert.equal(c.gateway.state('w')!.activeNodeId, null, 'gateway locked');
  c.hooks.beforePause = undefined;
  await c.startRouter();
  await run(c, clock, 15_000);
  assert.equal(c.router.workloads.get('w')!.phase, WorkloadPhase.RUNNING);
  assert.equal(c.activeNodes('w').length, 1);
  assert.equal(c.egressCapable('w').length, 1);
  noReplayNoLoss(c, 'w');
  assertFenceBeforePromote(events);
  c.stop();
});

test('router crashes after the agent uploaded the snapshot: new router finds it and completes the pause', async () => {
  const { c, clock } = await bootCluster();
  const a = await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 2000);
  c.hooks.beforePause = async (nodeId, req) => {
    // Let the agent finish, then lose the router before it records the result.
    await c.nodes.get(nodeId)!.agent.pause(req);
    c.killRouter();
    return new Promise<void>(() => {});
  };
  void c.pause('w').catch(() => {});
  await run(c, clock, 500);
  c.hooks.beforePause = undefined;
  assert.equal(c.processesOf('w'), 0);
  await c.startRouter();
  await run(c, clock, 3000);
  const w = c.router.workloads.get('w')!;
  assert.equal(w.phase, WorkloadPhase.PAUSED);
  assert.ok(w.snapshot);
  assert.equal(c.processesOf('w'), 0, 'standbys fenced during reconcile');
  await c.resume('w', a);
  await run(c, clock, 2000);
  const db = noReplayNoLoss(c, 'w');
  assert.equal(db.connections, 1);
  c.stop();
});

test('router crashes after the gateway admitted the resume target but before the agent call: snapshot consumed, cold start reported', async () => {
  const { c, clock, events } = await bootCluster();
  await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 1000);
  await c.pause('w');
  c.hooks.beforeResume = () => {
    c.killRouter();
    return new Promise<void>(() => {});
  };
  void c.resume('w').catch(() => {});
  await run(c, clock, 500);
  c.hooks.beforeResume = undefined;
  await c.startRouter();
  await run(c, clock, 15_000);
  // The gateway admitted the target, so the snapshot counts as consumed: the router never
  // replays it. That is conservative (here the target never received it), and reported.
  const w = c.router.workloads.get('w')!;
  assert.equal(w.phase, WorkloadPhase.RUNNING);
  assert.equal(w.snapshot, null);
  assert.equal(c.activeNodes('w').length, 1);
  assert.ok(eventsNamed(events, Ev.WORKLOAD_STATE_LOST).length > 0, 'cold start is reported as state loss');
  const db = c.db.analyze('w');
  assert.equal(db.epochRegressions + db.multiWriterEpochs, 0);
  assert.equal(db.connections, 2, 'a cold start opens a new connection');
  c.stop();
});

test('router crashes before the resume fence: the gateway is still locked, so the workload stays PAUSED', async () => {
  const { c, clock } = await bootCluster();
  await deploy(c, clock, { name: 'w', redundancy: 2 });
  await run(c, clock, 1000);
  await c.pause('w');
  const realGateway = c.gateway.fence.bind(c.gateway);
  c.gateway.fence = async (req) => {
    if (req.reason === 'resume') {
      c.killRouter();
      return new Promise(() => {});
    }
    return realGateway(req);
  };
  void c.resume('w').catch(() => {});
  await run(c, clock, 500);
  c.gateway.fence = realGateway;
  await c.startRouter();
  await run(c, clock, 3000);
  const w = c.router.workloads.get('w')!;
  assert.equal(w.phase, WorkloadPhase.PAUSED);
  assert.ok(w.snapshot && c.objects.blobs.has(w.snapshot.key));
  await c.resume('w');
  await run(c, clock, 2000);
  assert.equal(noReplayNoLoss(c, 'w').connections, 1);
  c.stop();
});

test('target dies right after resume: fails over (cold, reported) instead of replaying the snapshot', async () => {
  const { c, clock, events } = await bootCluster();
  await deploy(c, clock, { name: 'w', redundancy: 1 });
  await run(c, clock, 1000);
  await c.pause('w');
  const r = await c.resume('w');
  await run(c, clock, 1000);
  c.hammer(r.activeNodeId!);
  await run(c, clock, 15_000);
  assert.equal(c.activeNodes('w').length, 1);
  assert.ok(eventsNamed(events, Ev.WORKLOAD_STATE_LOST).length > 0);
  const db = c.db.analyze('w');
  assert.equal(db.epochRegressions + db.multiWriterEpochs, 0, 'no split brain');
  assert.equal(c.objects.blobs.size, 0, 'the consumed snapshot is gone, so it can never be replayed');
  c.stop();
});

test('router restart while PAUSED: stays paused with no replicas, then resumes', async () => {
  const { c, clock } = await bootCluster();
  await deploy(c, clock, { name: 'w', redundancy: 3 });
  await run(c, clock, 1000);
  await c.pause('w');
  c.killRouter();
  await run(c, clock, 2000);
  await c.startRouter();
  await run(c, clock, 15_000);
  assert.equal(c.router.workloads.get('w')!.phase, WorkloadPhase.PAUSED);
  assert.equal(c.processesOf('w'), 0);
  await c.resume('w');
  await run(c, clock, 3000);
  assert.equal(c.router.replicasOf('w').filter((r) => r.state === ReplicaState.PASSIVE_STANDBY).length, 2);
  const db = noReplayNoLoss(c, 'w');
  assert.equal(db.connections, 1);
  c.stop();
});
