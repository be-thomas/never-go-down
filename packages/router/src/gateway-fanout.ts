import { RpcError, type FenceState, type GatewayClient, type SetEpochRequest } from '@ngd/shared';

/**
 * SET_EPOCH fan-out to the ngd-gateway on every node (each in its own ngd-gw-ns).
 *
 * A fence is confirmed only when
 *  - the gateway of the admitted node accepted it (it must let the new holder out), and
 *  - every gateway on a node the router currently considers alive accepted it.
 * Gateways on dead nodes are skipped: they cannot be reached, and anything such a node still
 * emits is dropped by the provider's anti-spoofing once the floating IP has moved (and by its
 * own gateway as soon as it learns the new epoch). A gateway that already holds a newer fence
 * wins (CONFLICT is propagated), exactly like a single gateway.
 */
export class FanoutGatewayClient implements GatewayClient {
  private gateways: Map<string, GatewayClient>;
  private liveNodes: () => string[];

  constructor(gateways: Map<string, GatewayClient>, liveNodes: () => string[] = () => [...gateways.keys()]) {
    if (!gateways.size) throw new Error('FanoutGatewayClient needs at least one gateway');
    this.gateways = gateways;
    this.liveNodes = liveNodes;
  }

  setLiveness(fn: () => string[]): void {
    this.liveNodes = fn;
  }

  async fence(req: SetEpochRequest): Promise<FenceState> {
    const ids = [...this.gateways.keys()];
    const live = new Set(this.liveNodes());
    const required = new Set(ids.filter((id) => live.has(id)));
    if (req.activeNodeId !== null) {
      if (!this.gateways.has(req.activeNodeId)) throw new RpcError(503, 'NO_GATEWAY', `no gateway configured for ${req.activeNodeId}`);
      required.add(req.activeNodeId);
    }
    // Every gateway is told (best effort), but only the required ones are waited for: a dead
    // node's gateway would otherwise stall the failover by a full connect timeout.
    const results = await settleRequired(ids, (id) => this.gateways.get(id)!.fence(req), required, NON_REQUIRED_GRACE_MS);
    let state: FenceState | null = null;
    const failures: string[] = [];
    for (let i = 0; i < ids.length; i++) {
      const r = results[i]!;
      if (r.status === 'fulfilled') {
        if (r.value && (!state || ids[i] === req.activeNodeId)) state = r.value;
        continue;
      }
      const err = r.reason as Error;
      if (err instanceof RpcError && err.code === 'CONFLICT') throw err; // a newer fence exists somewhere
      if (required.has(ids[i]!)) failures.push(`${ids[i]}: ${err.message}`);
    }
    if (failures.length) throw new RpcError(503, 'FENCE_UNCONFIRMED', `SET_EPOCH not confirmed by ${failures.join('; ')}`);
    if (!state) throw new RpcError(503, 'FENCE_UNCONFIRMED', 'no gateway confirmed the fence');
    return state;
  }

  /** Highest fence any reachable gateway knows. */
  async state(workloadId: string): Promise<FenceState | null> {
    const all = await this.settleLive((g) => g.state(workloadId));
    let best: FenceState | null = null;
    for (const r of all) if (r.status === 'fulfilled' && r.value && (!best || r.value.epoch > best.epoch)) best = r.value;
    if (!best && all.every((r) => r.status === 'rejected')) throw (all[0] as PromiseRejectedResult).reason;
    return best;
  }

  /** Per workload, the highest fence across reachable gateways (startup reconciliation / audit). */
  async list(): Promise<FenceState[]> {
    const all = await this.settleLive((g) => g.list());
    if (all.every((r) => r.status === 'rejected')) throw (all[0] as PromiseRejectedResult).reason;
    const best = new Map<string, FenceState>();
    for (const r of all) {
      if (r.status !== 'fulfilled') continue;
      for (const f of r.value) {
        const cur = best.get(f.workloadId);
        if (!cur || f.epoch > cur.epoch) best.set(f.workloadId, f);
      }
    }
    return [...best.values()];
  }

  /** Query the gateways of live nodes (all of them if none is known to be live). */
  private settleLive<T>(fn: (g: GatewayClient) => Promise<T>): Promise<PromiseSettledResult<T>[]> {
    const live = new Set(this.liveNodes());
    const ids = [...this.gateways.keys()];
    const use = ids.some((id) => live.has(id)) ? ids.filter((id) => live.has(id)) : ids;
    return Promise.allSettled(use.map((id) => fn(this.gateways.get(id)!)));
  }
}

/** How long a fence waits for gateways it does not require (to still notice a CONFLICT) once the required ones answered. */
export const NON_REQUIRED_GRACE_MS = 150;

/**
 * Start `fn` for every id; resolve once every `required` id settled (plus `graceMs` for the
 * rest). Results of ids still pending then are reported as rejected ("no answer").
 */
export async function settleRequired<T>(ids: string[], fn: (id: string) => Promise<T>, required: Set<string>, graceMs: number): Promise<PromiseSettledResult<T>[]> {
  const out: Array<PromiseSettledResult<T> | undefined> = ids.map(() => undefined);
  const all = ids.map((id, i) =>
    fn(id).then(
      (value) => void (out[i] = { status: 'fulfilled', value }),
      (reason: unknown) => void (out[i] = { status: 'rejected', reason }),
    ),
  );
  await Promise.all(all.filter((_, i) => required.has(ids[i]!)));
  if (out.some((r) => r === undefined)) {
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([Promise.all(all), new Promise<void>((r) => (timer = setTimeout(r, graceMs)))]);
    clearTimeout(timer);
  }
  return out.map((r) => r ?? { status: 'rejected', reason: new Error('no answer (node not required)') });
}
