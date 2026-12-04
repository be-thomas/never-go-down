import { test } from 'node:test';
import assert from 'node:assert/strict';
import { NodeStatus, ReplicaState, type ClusterNode, type ReplicaRecord } from '@ngd/shared';
import { pickNode } from '@ngd/router';

const node = (id: string, provider: string, region: string, status: NodeStatus = NodeStatus.ALIVE): ClusterNode => ({ id, provider, region, address: '', status, lastHeartbeatAt: 0, latencyMs: null, registeredAt: 0 });
const rep = (nodeId: string): ReplicaRecord => ({ workloadId: 'w', nodeId, state: ReplicaState.ACTIVE, epoch: 1, syncSeq: null, lastSyncAt: null, createdAt: 0, updatedAt: 0 });

test('placement prefers a new provider, then a new region, and skips unhealthy nodes', () => {
  const nodes = [node('h1', 'hetzner', 'nbg1'), node('h2', 'hetzner', 'hel1'), node('o1', 'ovh', 'gra'), node('o2', 'ovh', 'bhs', NodeStatus.DEGRADED)];
  const byId = (id: string) => nodes.find((n) => n.id === id);
  assert.equal(pickNode(nodes, [rep('h1')], byId, () => 0)?.id, 'o1');
  assert.equal(pickNode(nodes, [rep('h1'), rep('o1')], byId, () => 0)?.id, 'h2');
  assert.equal(pickNode(nodes, [rep('h1'), rep('o1'), rep('h2')], byId, () => 0)?.id, 'o2', 'degraded node only as last resort');
  const dead = [...nodes, node('d1', 'scaleway', 'par', NodeStatus.DEAD)];
  assert.equal(pickNode(dead, [rep('h1'), rep('o1'), rep('h2'), rep('o2')], (id) => dead.find((n) => n.id === id), () => 0), null, 'dead nodes never');
});
