// Every privileged Linux interaction (ip netns, veth, wg, nft, tc, criu) lives
// behind these interfaces. Phase 1 ships mock implementations so the whole
// orchestration + chaos suite runs unprivileged on macOS/CI.

import type { CheckpointDelta, FenceRule, WorkloadSpec } from './types.ts';

export interface CapabilityReport {
  ok: boolean;
  driver: string;
  details: Record<string, unknown>;
}

/** Opaque marker of a point in the held egress stream (Linux: NFQUEUE packet-id boundary in ngd-gw-ns). */
export type EgressBarrier = number;

export interface NetworkDriver {
  readonly name: string;
  check(): Promise<CapabilityReport>;
  /**
   * Create the workload netns + veth pair with its persistent VIP. Egress starts LOCKED, and
   * once unlocked every outbound packet is HELD (strict T0 -> T1 output commit; Linux: NFQUEUE
   * in ngd-gw-ns) until `release` is called for a barrier after it. There is no bypass mode.
   */
  createNamespace(workloadId: string, vip: string): Promise<void>;
  /**
   * Activity gate: `fn` is invoked when a packet is held while nothing else was pending
   * (the first packet of a write burst). The agent coalesces and then checkpoints.
   */
  watchEgress(workloadId: string, fn: () => void): void;
  /** CRIU `network-lock` hook: drop/hold new packets inside the netns (no RSTs). */
  lock(workloadId: string): Promise<void>;
  /** Bind VIP to the WireGuard interface with the peer key for `epoch`, then CRIU `network-unlock`. */
  unlock(workloadId: string, epoch: number): Promise<void>;
  /**
   * Output commit: insert a barrier into the held egress queue. Must be called while the
   * process is frozen for a dump so the barrier exactly matches the checkpoint contents.
   */
  barrier(workloadId: string): EgressBarrier;
  /** Release every held packet emitted before `barrier`. */
  release(workloadId: string, barrier: EgressBarrier): void;
  /** Number of packets currently held by output commit. */
  held(workloadId: string): number;
  /** Tear down netns, veth, WireGuard peer and any held packets. */
  destroy(workloadId: string): Promise<void>;
}

export interface DumpOptions {
  /**
   * Egress barrier hook. Invoked once the process can no longer emit packets that are not
   * reflected in this checkpoint (mock: while frozen; CRIU: right before the dump starts —
   * packets emitted between the barrier and the freeze just wait for the next checkpoint).
   */
  onFrozen?: () => void;
  /** Produce a self-contained delta (pause snapshots), not one relative to the previous checkpoint. */
  full?: boolean;
}

export interface CheckpointDriver {
  readonly name: string;
  /** `criu check` / KVM capability probe. */
  check(): Promise<CapabilityReport>;
  /** Prepare an empty image directory / page-server endpoint for a standby. */
  prepareStandby(spec: WorkloadSpec): Promise<void>;
  /** True if at least one delta has been applied (i.e. restore is possible, not a cold start). */
  hasImage(workloadId: string): boolean;
  /** First-ever start of the user process (no prior state). */
  coldStart(spec: WorkloadSpec): Promise<void>;
  /** `criu pre-dump --track-mem` — process keeps running. */
  preDump(workloadId: string, opts?: DumpOptions): Promise<CheckpointDelta>;
  /** `criu dump --tcp-established --leave-stopped` — process stays frozen. */
  finalDump(workloadId: string, opts?: DumpOptions): Promise<CheckpointDelta>;
  /**
   * Standby side: merge a received delta into the local image. A delta relative to a checkpoint
   * this standby does not hold fails with RpcError 409 `BASE_MISMATCH`; the sender then
   * re-sends `fullDelta`.
   */
  applyDelta(delta: CheckpointDelta): Promise<void>;
  /** Self-contained copy of the newest checkpoint (drivers whose deltas are diffs). */
  fullDelta?(workloadId: string): Promise<CheckpointDelta>;
  /** `criu restore --tcp-established --restore-detached` and resume. */
  restore(workloadId: string): Promise<{ resumedFromSeq: number }>;
  /**
   * True once the running user process (tree) has exited on its own: an application crash or
   * exit, not a kill by ngd. The agent then treats it like a lost host for that workload:
   * self-fence, and the router promotes a standby from the last committed checkpoint.
   */
  exited?(workloadId: string): boolean;
  /** SIGKILL the process (or freeze-and-discard a standby image). */
  kill(workloadId: string): Promise<void>;
  /**
   * Pages dirtied since the last dump (Linux: soft-dirty bits in /proc/<pid>/pagemap).
   * 0 lets an idle workload skip its background pre-dump; null = unknown (always dump).
   */
  dirtyPages(workloadId: string): number | null;
  /** Rolling execution/response latency of the running user process. */
  probeLatency(workloadId: string): number | null;
  /** Node-level probe latency (scheduler lag, I/O stall). */
  nodeLatency(): number;
}

export interface FirewallDriver {
  readonly name: string;
  /**
   * Atomically install the fence for `rule.workloadId` at `rule.epoch`: only `activeNodeId`'s
   * WireGuard peer is admitted; every other peer key for this workload is revoked
   * and its packets dropped. `activeNodeId: null` admits nobody (network-lock).
   * Must be durable before resolving.
   */
  applyFence(rule: FenceRule): Promise<void>;
}

/**
 * Durable object storage for paused workloads (S3/R2/B2 or a replicated standby volume).
 * `put` must be atomic: a key either holds the complete blob or does not exist.
 */
export interface ObjectStore {
  readonly name: string;
  put(key: string, data: string): Promise<{ sha256: string; bytes: number }>;
  /** null if the key does not exist. */
  get(key: string): Promise<string | null>;
  delete(key: string): Promise<void>;
}

/**
 * Moves a workload's public address to the node that holds it (v1.0: provider floating IP —
 * Hetzner/OVH API, or the dev fabric; v1.1: BGP anycast egress). The provider's anti-spoofing
 * also stops a node that lost the address from emitting with it, which covers zombies the
 * router cannot reach.
 */
export interface FloatingIpDriver {
  readonly name: string;
  /** Route `vip`'s public address to `nodeId`. Resolves once the provider has applied it. */
  assign(req: { workloadId: string; vip: string; nodeId: string }): Promise<void>;
}
