import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventLog, FakeClock } from '@ngd/shared';
import { Gateway, MockFirewallDriver } from '@ngd/gateway';

const mk = () => {
  const clock = new FakeClock();
  const fw = new MockFirewallDriver();
  const out: unknown[] = [];
  const gw = new Gateway(clock, new EventLog(clock), fw, (p) => out.push(p));
  return { gw, fw, out };
};

test('fail-closed: unknown workloads cannot egress', () => {
  const { gw, out } = mk();
  assert.equal(gw.egress({ workloadId: 'w', nodeId: 'a', epoch: 1, payload: 1 }), false);
  assert.equal(out.length, 0);
});

test('fences are monotonic and revoke previous peers', async () => {
  const { gw, fw } = mk();
  await gw.fence({ workloadId: 'w', vip: '10.99.0.1', epoch: 1, activeNodeId: 'a', reason: 't' });
  assert.ok(gw.allows('w', 'a', 1));
  await gw.fence({ workloadId: 'w', vip: '10.99.0.1', epoch: 2, activeNodeId: 'b', reason: 't' });
  assert.ok(!gw.allows('w', 'a', 1), 'old epoch must be dropped');
  assert.ok(!gw.allows('w', 'b', 1), 'new node with old epoch must be dropped');
  assert.ok(gw.allows('w', 'b', 2));
  assert.deepEqual(fw.applied.at(-1)?.revokedNodeIds, ['a']);
  await assert.rejects(gw.fence({ workloadId: 'w', vip: '10.99.0.1', epoch: 1, activeNodeId: 'a', reason: 't' }), /stale fence/);
  await assert.rejects(gw.fence({ workloadId: 'w', vip: '10.99.0.1', epoch: 2, activeNodeId: 'a', reason: 't' }), /stale fence/);
  // idempotent replay of the current fence
  assert.equal((await gw.fence({ workloadId: 'w', vip: '10.99.0.1', epoch: 2, activeNodeId: 'b', reason: 't' })).epoch, 2);
});

test('firewall failure means no fence (nothing changes)', async () => {
  const { gw, fw } = mk();
  await gw.fence({ workloadId: 'w', vip: '10.99.0.1', epoch: 1, activeNodeId: 'a', reason: 't' });
  fw.failNext = 1;
  await assert.rejects(gw.fence({ workloadId: 'w', vip: '10.99.0.1', epoch: 2, activeNodeId: 'b', reason: 't' }));
  assert.ok(gw.allows('w', 'a', 1));
  assert.ok(!gw.allows('w', 'b', 2));
});

test('egress from stale epochs is dropped and counted', async () => {
  const { gw, out } = mk();
  await gw.fence({ workloadId: 'w', vip: '10.99.0.1', epoch: 3, activeNodeId: 'a', reason: 't' });
  assert.ok(gw.egress({ workloadId: 'w', nodeId: 'a', epoch: 3, payload: 1 }));
  assert.ok(!gw.egress({ workloadId: 'w', nodeId: 'z', epoch: 2, payload: 2 }));
  assert.equal(out.length, 1);
  assert.equal(gw.droppedFor('w', 'z'), 1);
});
