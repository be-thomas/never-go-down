import { NodeStatus, type ClusterNode, type ReplicaRecord } from '@ngd/shared';

/**
 * Pick the best node for a new replica: healthy, not already hosting this
 * workload, maximizing provider then region diversity, then least loaded.
 */
export function pickNode(
  nodes: Iterable<ClusterNode>,
  existing: ReplicaRecord[],
  nodeById: (id: string) => ClusterNode | undefined,
  loadOf: (nodeId: string) => number,
): ClusterNode | null {
  const usedNodes = new Set(existing.map((r) => r.nodeId));
  const usedProviders = new Set<string>();
  const usedRegions = new Set<string>();
  for (const r of existing) {
    const n = nodeById(r.nodeId);
    if (n) {
      usedProviders.add(n.provider);
      usedRegions.add(`${n.provider}/${n.region}`);
    }
  }
  let best: ClusterNode | null = null;
  let bestScore = -Infinity;
  for (const n of nodes) {
    if (n.status === NodeStatus.DEAD || usedNodes.has(n.id)) continue;
    // DEGRADED (gray-failure quarantine) nodes are a last resort: a slow standby beats none.
    const score =
      (n.status === NodeStatus.DEGRADED ? -100_000 : 0) +
      (usedProviders.has(n.provider) ? 0 : 1000) +
      (usedRegions.has(`${n.provider}/${n.region}`) ? 0 : 100) -
      loadOf(n.id);
    if (score > bestScore || (score === bestScore && best && n.id < best.id)) {
      best = n;
      bestScore = score;
    }
  }
  return best;
}
