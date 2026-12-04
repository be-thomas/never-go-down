import { test } from 'node:test';
import assert from 'node:assert/strict';
import { assertTransition, canTransition, FakeClock, KeyedMutex, parseWorkloadSpec, ReplicaState as S, vipForIndex } from '@ngd/shared';

test('state machine: allowed and forbidden transitions', () => {
  assert.ok(canTransition(S.PROVISIONING, S.PASSIVE_STANDBY));
  assert.ok(canTransition(S.PASSIVE_STANDBY, S.PROMOTING));
  assert.ok(canTransition(S.PROMOTING, S.ACTIVE));
  assert.ok(canTransition(S.ACTIVE, S.DRAINING));
  assert.ok(canTransition(S.ACTIVE, S.FENCED_DEAD));
  // A standby can never jump straight to ACTIVE (must pass through the fenced PROMOTING step).
  assert.ok(!canTransition(S.PASSIVE_STANDBY, S.ACTIVE));
  assert.ok(!canTransition(S.PROVISIONING, S.ACTIVE));
  // Pause / resume lifecycle.
  assert.ok(canTransition(S.ACTIVE, S.PAUSING));
  assert.ok(canTransition(S.PAUSING, S.PAUSED));
  assert.ok(canTransition(S.PAUSING, S.ACTIVE), 'failed pause resumes in place');
  assert.ok(canTransition(S.RESUMING, S.ACTIVE));
  assert.ok(!canTransition(S.PAUSED, S.ACTIVE), 'a paused replica never thaws directly; resume restores a fresh one');
  assert.ok(!canTransition(S.PASSIVE_STANDBY, S.PAUSING), 'only the ACTIVE can be paused');
  // FENCED_DEAD is terminal.
  for (const s of Object.values(S)) if (s !== S.FENCED_DEAD) assert.ok(!canTransition(S.FENCED_DEAD, s));
  assert.throws(() => assertTransition(S.FENCED_DEAD, S.ACTIVE), /illegal replica transition/);
});

test('workload spec validation', () => {
  const s = parseWorkloadSpec({ name: 'Alert Engine', redundancy: 3 });
  assert.equal(s.id, 'alert-engine');
  assert.ok(!('outputCommit' in s), 'no output-holding toggle: always strict');
  assert.throws(() => parseWorkloadSpec({ name: 'x', outputCommit: false }), /always on/);
  assert.throws(() => parseWorkloadSpec({ name: 'x', redundancy: 0 }), /redundancy/);
  assert.throws(() => parseWorkloadSpec({ name: 'x', redundancy: 1.5 }), /redundancy/);
  assert.throws(() => parseWorkloadSpec({ name: 'x', command: [] }), /command/);
  assert.equal(parseWorkloadSpec({ name: 'x', max_delay_ms: 500 }).maxDelayMs, 500);
});

test('VIP allocation stays inside 10.99.0.0/16 and skips network/gateway octets', () => {
  assert.equal(vipForIndex(0), '10.99.0.2');
  assert.equal(vipForIndex(252), '10.99.0.254');
  assert.equal(vipForIndex(253), '10.99.1.2');
});

test('FakeClock fires timers in order and settles async work', async () => {
  const c = new FakeClock(0);
  const seen: string[] = [];
  c.setTimeout(() => seen.push('b'), 20);
  c.setTimeout(() => seen.push('a'), 10);
  const id = c.setInterval(() => seen.push('i'), 15);
  await c.advance(31);
  c.clear(id);
  assert.deepEqual(seen, ['a', 'i', 'b', 'i']);
  assert.equal(c.now(), 31);
});

test('KeyedMutex serializes per key', async () => {
  const m = new KeyedMutex();
  const order: number[] = [];
  const slow = m.run('w', async () => {
    await new Promise((r) => setTimeout(r, 10));
    order.push(1);
  });
  const fast = m.run('w', async () => order.push(2));
  await Promise.all([slow, fast]);
  assert.deepEqual(order, [1, 2]);
});

test('parseArgs keeps "=" inside values', async () => {
  const { parseArgs } = await import('@ngd/shared');
  assert.deepEqual(parseArgs(['--gateways=n1=http://a:1,n2=http://b:2', '--port', '7', '--flag']), { gateways: 'n1=http://a:1,n2=http://b:2', port: '7', flag: true });
});
