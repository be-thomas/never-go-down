import {
  conflict,
  Ev,
  type Clock,
  type EventLog,
  type FenceState,
  type FenceRule,
  type FirewallDriver,
  type SetEpochRequest,
  type Logger,
} from '@ngd/shared';

export interface EgressPacket {
  workloadId: string;
  nodeId: string;
  epoch: number;
  payload: unknown;
}

export type Upstream = (pkt: EgressPacket) => void;

/**
 * ngd-gateway core: the single authority that decides which (node, epoch) may
 * emit traffic for a workload. Fences are monotonic; fail-closed for unknown
 * workloads. The FirewallDriver mirrors the decision into nftables/WireGuard.
 */
export class Gateway {
  private fences = new Map<string, FenceState>();
  private knownPeers = new Map<string, Set<string>>();
  private dropped = new Map<string, number>();
  private dropLogged = new Set<string>();
  private log: Logger;
  readonly stats = { forwarded: 0, dropped: 0 };

  private clock: Clock;
  private firewall: FirewallDriver;
  private upstream: Upstream;

  constructor(clock: Clock, events: EventLog, firewall: FirewallDriver, upstream: Upstream = () => {}) {
    this.clock = clock;
    this.firewall = firewall;
    this.upstream = upstream;
    this.log = events.scope('gateway');
  }

  /**
   * Install the fence for a workload at `epoch`. `activeNodeId: null` is a network-lock:
   * nobody is admitted, so every gateway silently drops the VIP's traffic (no TCP RSTs reach
   * peers while the process is frozen or absent).
   */
  async fence(req: SetEpochRequest): Promise<FenceState> {
    const cur = this.fences.get(req.workloadId);
    if (cur && (req.epoch < cur.epoch || (req.epoch === cur.epoch && req.activeNodeId !== cur.activeNodeId))) {
      this.log.warn(Ev.GATEWAY_FENCE_REJECTED, { workloadId: req.workloadId, requested: req.epoch, current: cur.epoch, activeNodeId: req.activeNodeId });
      throw conflict(`stale fence: epoch ${req.epoch} <= current ${cur.epoch} (${cur.activeNodeId})`);
    }
    if (cur && cur.epoch === req.epoch) return cur; // idempotent replay

    const peers = this.knownPeers.get(req.workloadId) ?? new Set<string>();
    if (cur?.activeNodeId) peers.add(cur.activeNodeId);
    const revoked = [...peers].filter((p) => p !== req.activeNodeId);
    // Durable firewall state first; only then does the fence exist.
    await this.firewall.applyFence({ workloadId: req.workloadId, vip: req.vip, epoch: req.epoch, activeNodeId: req.activeNodeId, revokedNodeIds: revoked });
    const next: FenceState = { workloadId: req.workloadId, vip: req.vip, epoch: req.epoch, activeNodeId: req.activeNodeId, updatedAt: this.clock.now() };
    // Re-check after the await: a concurrent higher fence wins.
    const now = this.fences.get(req.workloadId);
    if (now && now.epoch >= req.epoch) throw conflict(`fence superseded by epoch ${now.epoch}`);
    this.fences.set(req.workloadId, next);
    if (req.activeNodeId) peers.add(req.activeNodeId);
    this.knownPeers.set(req.workloadId, peers);
    this.log.info(Ev.GATEWAY_FENCE_APPLIED, { workloadId: req.workloadId, vip: req.vip, epoch: req.epoch, activeNodeId: req.activeNodeId, locked: req.activeNodeId === null, revoked, previousEpoch: cur?.epoch ?? null, reason: req.reason });
    return next;
  }

  state(workloadId: string): FenceState | null {
    return this.fences.get(workloadId) ?? null;
  }

  list(): FenceState[] {
    return [...this.fences.values()];
  }

  allows(workloadId: string, nodeId: string, epoch: number): boolean {
    const f = this.fences.get(workloadId);
    return !!f && f.activeNodeId !== null && f.epoch === epoch && f.activeNodeId === nodeId;
  }

  /** Stateful SNAT egress path. Packets from revoked peers / stale epochs are dropped. */
  egress(pkt: EgressPacket): boolean {
    if (this.allows(pkt.workloadId, pkt.nodeId, pkt.epoch)) {
      this.stats.forwarded++;
      this.upstream(pkt);
      return true;
    }
    this.stats.dropped++;
    const k = `${pkt.workloadId}|${pkt.nodeId}|${pkt.epoch}`;
    this.dropped.set(k, (this.dropped.get(k) ?? 0) + 1);
    if (!this.dropLogged.has(k)) {
      this.dropLogged.add(k);
      const f = this.fences.get(pkt.workloadId);
      this.log.warn(Ev.GATEWAY_EGRESS_DROPPED, { workloadId: pkt.workloadId, nodeId: pkt.nodeId, epoch: pkt.epoch, currentEpoch: f?.epoch ?? null, activeNodeId: f?.activeNodeId ?? null });
    }
    return false;
  }

  droppedFor(workloadId: string, nodeId?: string): number {
    let n = 0;
    for (const [k, v] of this.dropped) {
      const [w, node] = k.split('|');
      if (w === workloadId && (!nodeId || node === nodeId)) n += v;
    }
    return n;
  }
}

/** Records the nftables/WireGuard rules that a real driver would install. */
export class MockFirewallDriver implements FirewallDriver {
  readonly name = 'mock-nftables';
  readonly applied: FenceRule[] = [];
  failNext = 0;

  async applyFence(rule: FenceRule): Promise<void> {
    if (this.failNext > 0) {
      this.failNext--;
      throw new Error('nft: transaction failed');
    }
    this.applied.push(rule);
  }

  /** The ruleset a Linux driver would load for the latest fence of a workload. */
  static render(workloadId: string, epoch: number, activeNodeId: string | null, revoked: string[]): string {
    return [
      `table inet ngd_${workloadId.replace(/-/g, '_')} {`,
      `  chain forward { type filter hook forward priority 0; policy drop;`,
      activeNodeId === null
        ? `    # epoch ${epoch}: network-lock (paused) — all traffic for the VIP is dropped, no RSTs`
        : `    meta mark ${epoch} iifname "wg-ngd" ip saddr @peer_${activeNodeId} accept`,
      ...revoked.map((r) => `    iifname "wg-ngd" ip saddr @peer_${r} drop  # revoked`),
      `  }`,
      `}`,
    ].join('\n');
  }
}
