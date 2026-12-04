import assert from 'node:assert/strict';
import { Ev, EventLog, FakeClock, type NgdEvent } from '@ngd/shared';
import { SimCluster, type SimClusterOptions } from 'nevergodown';

export const TICK = 100;

export async function bootCluster(opts: Partial<SimClusterOptions> = {}) {
  const clock = new FakeClock();
  const events = new EventLog(clock, 50_000);
  if (process.env.NGD_TEST_LOG) events.subscribe((e) => e.level !== 'debug' && console.log(JSON.stringify(e)));
  const c = new SimCluster({ clock, events, ...opts });
  await c.start();
  return { c, clock, events };
}

export async function deploy(c: SimCluster, clock: FakeClock, spec: Record<string, unknown>) {
  c.router.deploy(spec);
  await clock.advance(1000);
  const active = c.activeNodes(spec.name as string);
  assert.equal(active.length, 1, `expected one ACTIVE for ${spec.name}, got ${active}`);
  return active[0]!;
}

/** Advance time in small steps, checking safety invariants after every step. */
export async function run(c: SimCluster, clock: FakeClock, ms: number, step = 250) {
  for (let t = 0; t < ms; t += step) {
    await clock.advance(Math.min(step, ms - t));
    c.assertInvariants();
  }
}

/** Every agent-side promotion must be preceded by a gateway fence for exactly that (node, epoch). */
export function assertFenceBeforePromote(events: EventLog) {
  const fenced = new Set<string>();
  for (const e of events.recent()) {
    if (e.event === Ev.GATEWAY_FENCE_APPLIED) fenced.add(`${e.workloadId}|${e.activeNodeId}|${e.epoch}`);
    if (e.event === Ev.REPLICA_PROMOTED && e.component.startsWith('agent:'))
      assert.ok(fenced.has(`${e.workloadId}|${e.nodeId}|${e.epoch}`), `promotion without prior fence: ${JSON.stringify(e)}`);
  }
}

export const eventsNamed = (events: EventLog, name: string, pred: (e: NgdEvent) => boolean = () => true) =>
  events.recent((e) => e.event === name && pred(e));
