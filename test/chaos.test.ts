import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Ev, WorkloadPhase } from '@ngd/shared';
import { assertFenceBeforePromote, bootCluster, eventsNamed, run } from './helpers.ts';

function mulberry32(seed: number) {
  return () => {
    seed |= 0;
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const SEEDS = Number(process.env.NGD_CHAOS_SEEDS ?? 30);
const STEPS = Number(process.env.NGD_CHAOS_STEPS ?? 60);

/**
 * Randomized fault injection. After every 250ms of simulated time:
 *   - at most one replica per workload may be able to emit traffic, and
 *   - the external DB must never see a stale-epoch write or two writers in one epoch.
 * Operators randomly pause / resume (optionally on another host) / live-move workloads in
 * the middle of all of this, and applications randomly crash on their ACTIVE node. A paused workload must never be able to egress.
 * At the end all faults are healed, paused workloads are resumed, and every workload must
 * converge to exactly one ACTIVE with N replicas. Workloads that never lost state (no cold
 * start) must show zero duplicated and zero lost writes, over a single TCP connection.
 *
 * Node<->gateway partitions are excluded: in the mock, packets dropped in transit are
 * lost, while real TCP (restored by CRIU --tcp-established) would retransmit them.
 */
const ONLY = process.env.NGD_CHAOS_SEED ? Number(process.env.NGD_CHAOS_SEED) : null;

for (let seed = ONLY ?? 1; seed <= (ONLY ?? SEEDS); seed++) {
  test(`chaos seed ${seed}: no split brain, converges after faults heal`, async () => {
    const rnd = mulberry32(seed);
    const pick = <T>(xs: T[]): T => xs[Math.floor(rnd() * xs.length)]!;
    const { c, clock, events } = await bootCluster();
    const workloads = [
      { name: 'alerts', redundancy: 3, maxDelayMs: 600 },
      { name: 'bot', redundancy: 2, maxDelayMs: 600 },
      { name: 'solo', redundancy: 1, maxDelayMs: 600 },
    ];
    for (const w of workloads) c.router.deploy(w);
    await run(c, clock, 2000);

    let routerUp = true;
    const log: string[] = [];
    for (let i = 0; i < STEPS; i++) {
      const up = [...c.nodes.values()].filter((n) => !n.crashed).map((n) => n.spec.id);
      const down = [...c.nodes.values()].filter((n) => n.crashed).map((n) => n.spec.id);
      const r = rnd();
      if (r < 0.12 && up.length > 2) {
        const n = pick(up);
        log.push(`hammer ${n}`);
        c.hammer(n);
      } else if (r < 0.22 && up.length > 2 && routerUp) {
        const n = pick(up);
        log.push(`graceful ${n}`);
        await c.graceful(n);
      } else if (r < 0.32 && down.length) {
        const n = pick(down);
        log.push(`revive ${n}`);
        await c.revive(n);
      } else if (r < 0.42 && up.length) {
        const n = pick(up);
        const f = rnd() < 0.5 ? 150 : 1;
        log.push(`throttle ${n} x${f}`);
        c.throttle(n, f);
      } else if (r < 0.56) {
        const ends = ['router', 'gateway', ...up];
        const a = pick(ends);
        const b = pick(ends.filter((x) => x !== a && !(a === 'gateway' && x !== 'router') && !(x === 'gateway' && a !== 'router')));
        if (b) {
          log.push(`partition ${a}<->${b}`);
          c.partition(a, b);
        }
      } else if (r < 0.66) {
        log.push('heal all');
        c.net.healAll();
      } else if (r < 0.72 && routerUp) {
        log.push('kill router');
        c.killRouter();
        routerUp = false;
      } else if (r < 0.82 && !routerUp) {
        log.push('start router');
        await c.startRouter();
        routerUp = true;
      } else if (r < 0.86 && routerUp) {
        const w = pick(workloads);
        w.redundancy = 1 + Math.floor(rnd() * 3);
        log.push(`slider ${w.name}=${w.redundancy}`);
        c.router.update(w.name, { redundancy: w.redundancy });
      } else if (r < 0.92 && routerUp) {
        // Operator commands race with the faults; failures (e.g. "no healthy ACTIVE") are fine.
        const w = pick(workloads);
        const phase = c.router.workloads.get(w.name)?.phase;
        const host = pick([...c.nodes.keys()]);
        if (phase === WorkloadPhase.PAUSED) {
          const on = rnd() < 0.5 ? host : undefined;
          log.push(`resume ${w.name}${on ? ' on ' + on : ''}`);
          void c.resume(w.name, on).catch(() => {});
        } else if (rnd() < 0.7) {
          log.push(`pause ${w.name}`);
          void c.pause(w.name).catch(() => {});
        } else {
          log.push(`move ${w.name} to ${host}`);
          void c.move(w.name, host).catch(() => {});
        }
      } else if (r < 0.97) {
        // The application itself dies (segfault / OOM / uncaught exception) on its ACTIVE node.
        const w = pick(workloads);
        const on = c.crashWorkload(w.name);
        if (on) log.push(`crash ${w.name}@${on}`);
      }
      try {
        await run(c, clock, 500 + Math.floor(rnd() * 4000));
      } catch (err) {
        throw new Error(`${(err as Error).message}\nseed ${seed} after: ${log.join(' | ')}`);
      }
    }

    // Heal the world and let it converge.
    c.net.healAll();
    for (const n of c.nodes.values()) {
      if (n.crashed) await c.revive(n.spec.id);
      else c.throttle(n.spec.id, 1);
    }
    if (!routerUp) await c.startRouter();
    await run(c, clock, 15_000);
    for (const w of workloads) {
      if (c.router.workloads.get(w.name)?.phase !== WorkloadPhase.PAUSED) continue;
      assert.equal(c.processesOf(w.name), 0, `paused ${w.name} must not run anywhere. seed ${seed}`);
      log.push(`final resume ${w.name}`);
      await c.resume(w.name);
    }
    for (const w of workloads) {
      if (c.router.workloads.get(w.name)?.phase !== WorkloadPhase.QUARANTINED) continue;
      assert.equal(c.processesOf(w.name), 0, `quarantined ${w.name} must not run anywhere. seed ${seed}`);
      log.push(`release ${w.name}`);
      await c.router.release(w.name);
    }
    await run(c, clock, 45_000);

    const ctx = `seed ${seed}: ${log.join(' | ')}`;
    if (process.env.NGD_CHAOS_DEBUG) console.log(JSON.stringify(c.router.snapshot().workloads.map((w) => ({ id: w.spec.id, phase: w.phase, epoch: w.epoch, active: w.activeNodeId, reps: w.replicas.map((r) => `${r.nodeId}:${r.state}@${r.epoch}`) })), null, 1), JSON.stringify(c.router.snapshot().nodes.map((n) => `${n.id}:${n.status}`)));
    for (const w of workloads) {
      assert.equal(c.activeNodes(w.name).length, 1, `${w.name} must have exactly one ACTIVE. ${ctx}`);
      assert.equal(c.egressCapable(w.name).length, 1, `${w.name} must be able to egress. ${ctx}`);
      assert.equal(c.router.replicasOf(w.name).length, w.redundancy, `${w.name} healed to N=${w.redundancy}. ${ctx}`);
      const db = c.db.analyze(w.name);
      assert.equal(db.epochRegressions, 0, ctx);
      assert.equal(db.multiWriterEpochs, 0, ctx);
      const lost = eventsNamed(events, Ev.WORKLOAD_STATE_LOST, (e) => e.workloadId === w.name).length > 0;
      assert.equal(c.router.workloads.get(w.name)!.phase, WorkloadPhase.RUNNING, `${w.name} running at the end. ${ctx}`);
      if (!lost) {
        assert.equal(db.duplicates, 0, `${w.name} duplicated writes without state loss. ${ctx}`);
        assert.equal(db.gaps, 0, `${w.name} lost writes without state loss. ${ctx}`);
        assert.equal(db.connections, 1, `${w.name} reconnected without state loss. ${ctx}`);
      }
    }
    assertFenceBeforePromote(events);
    c.stop();
  });
}
