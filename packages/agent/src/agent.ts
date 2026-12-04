import {
  cpuMaskEnv,
  definedOnly,
  mergeMaskEnv,
  platformCompatible,
  conflict,
  Ev,
  isHolderState,
  notFound,
  ReplicaState,
  RpcError,
  assertTransition,
  sha256Hex,
  type AgentInventory,
  type Assignment,
  type CheckpointDelta,
  type CheckpointDriver,
  type Clock,
  type DeltaPush,
  type DrainRequest,
  type DrainResult,
  type EgressBarrier,
  type EventLog,
  type FenceRequest,
  type GatewayClient,
  type Logger,
  type NetworkDriver,
  type ObjectStore,
  type PauseRequest,
  type PauseResult,
  type PeerClient,
  type ProcessExitReport,
  type PromoteRequest,
  type PromoteResult,
  type ProvisionRequest,
  type ReplicaReport,
  type ResumeRequest,
  type ResumeResult,
  type RouterClient,
  type SnapshotBlob,
  type TelemetryHeartbeat,
  type TimerId,
  type WorkloadSpec,
} from '@ngd/shared';

const S = ReplicaState;

export interface AgentConfig {
  heartbeatIntervalMs: number;
  /**
   * Background pre-dump cadence while the workload emits nothing (spec: 500–1000ms). Skipped
   * entirely when no page is dirty and every standby already holds the latest checkpoint.
   */
  idleSyncIntervalMs: number;
  /** After the first held packet of a burst, wait this long to batch the rest, then checkpoint T1. */
  egressCoalesceMs: number;
  /** A standby whose checkpoint pushes have failed for this long is evicted via the router. */
  standbyEvictMs: number;
  /** ...unless it is the last standby: then only after this long (a slow standby beats none). */
  lastStandbyEvictMs: number;
  /** Warn (once) when output has been held this long without a commit. */
  outputStallWarnMs: number;
  /** Warn (once per checkpoint) when one checkpoint has been in flight this long. */
  syncStuckWarnMs: number;
  /**
   * Which ACTIVEs need a live router lease to release output.
   *  - 'all' (default): every ACTIVE. A node cannot tell "router down" from "I am partitioned and the
   *    router is failing me over"; standby acks prove nothing when the standby is cut off with it.
   *    Cost: a router outage longer than the lease holds output (not dropped) until it returns.
   *  - 'unprotected': only ACTIVEs with no standby (N=1). Router outages never hold N>=2 output,
   *    but a minority partition (ACTIVE + its standbys cut off together) relies on the provider's
   *    anti-spoofing to drop the old copy's packets.
   */
  routerLease: 'all' | 'unprotected';
}

/** Lease used when the router does not state one (older router). Below the default 10s DEAD timeout. */
const DEFAULT_LEASE_MS = 6_000;

export const DEFAULT_AGENT_CONFIG: AgentConfig = {
  heartbeatIntervalMs: 3_000,
  idleSyncIntervalMs: 750,
  egressCoalesceMs: 5,
  standbyEvictMs: 2_000,
  lastStandbyEvictMs: 30_000,
  syncStuckWarnMs: 10_000,
  outputStallWarnMs: 1_000,
  routerLease: 'all',
};

export interface AgentDeps {
  nodeId: string;
  provider: string;
  /** Checkpoint compatibility class reported to the router (ClusterNode.platform). */
  platform?: string;
  region: string;
  address: string;
  clock: Clock;
  events: EventLog;
  checkpoint: CheckpointDriver;
  network: NetworkDriver;
  router: RouterClient;
  peers: PeerClient;
  gateway: GatewayClient;
  /** Durable storage for paused workloads. */
  objectStore: ObjectStore;
  config?: Partial<AgentConfig>;
}

interface LocalReplica {
  /** In-flight self-fence: concurrent callers (overlapping heartbeat/assign/fence) share it. */
  fencing?: Promise<void>;
  spec: WorkloadSpec;
  vip: string;
  state: ReplicaState;
  /** ACTIVE/PAUSING/RESUMING: epoch it executes (or will execute) at. Standbys: highest epoch observed. */
  epoch: number;
  standbys: string[];
  syncSeq: number | null;
  lastSyncAt: number | null;
  syncing: boolean;
  /** Where the in-flight checkpoint is (for the stuck-checkpoint watchdog) and since when. */
  syncStage: 'dump' | 'push' | null;
  syncStartedAt: number;
  syncStuckLogged: boolean;
  /** Pending coalesced egress-triggered checkpoint. */
  flushTimer: TimerId | undefined;
  /** Packets arrived while a checkpoint was in flight: run another one right after. */
  flushAgain: boolean;
  /** Since when output has been held without a commit (null = nothing held / just released). */
  heldSince: number | null;
  outputStalled: boolean;
  /** Per standby: last checkpoint seq it acknowledged. */
  ackedSeq: Map<string, number>;
  /** Per standby: since when its pushes have been failing (absent = healthy). */
  pendingSince: Map<string, number>;
  evicting: Set<string>;
  lagLogged: Set<string>;
  /** A failed pause kept the frozen image locally so it can be resumed in place. */
  pauseImage: boolean;
  /** A failed pause dump left the process running (behind the network-lock): re-key it in place. */
  pauseAborted?: boolean;
  /**
   * Standby: the checkpoint being written into the local image right now, if any. A promotion
   * waits for it, so it never restores files from two different checkpoints.
   */
  applying?: Promise<unknown>;
  stats: { dumps: number; idleSkips: number; egressTriggered: number };
}

/**
 * ngd-agent: per-host daemon. Owns netns/WireGuard/CRIU via drivers, streams
 * dirty pages from ACTIVE to standbys, holds every outbound packet until the
 * checkpoint that produced it is acknowledged by all standbys (strict T0 -> T1),
 * and obeys fencing. Keeps running its workloads when the router is unreachable.
 */
export class Agent {
  readonly cfg: AgentConfig;
  readonly id: string;
  private replicas = new Map<string, LocalReplica>();
  private hbTimer: TimerId | undefined;
  private syncTimer: TimerId | undefined;
  private routerDown = false;
  /** Unprotected (N=1) output may be released only before this time (router lease, see HeartbeatResponse.leaseMs). */
  private leaseUntil = -Infinity;
  private leaseLogged = false;
  /** Process exits not yet delivered to the router (crash budget input). */
  private pendingExits: ProcessExitReport[] = [];
  /** Agent RPC addresses of peers, learned from assignments (used by HTTP page streaming). */
  readonly peerAddresses = new Map<string, string>();
  private running = false;
  private log: Logger;

  private deps: AgentDeps;

  constructor(deps: AgentDeps) {
    this.deps = deps;
    this.cfg = { ...DEFAULT_AGENT_CONFIG, ...definedOnly(deps.config) };
    this.id = deps.nodeId;
    this.log = deps.events.scope(`agent:${deps.nodeId}`);
  }

  async start(): Promise<void> {
    const [cp, net] = await Promise.all([this.deps.checkpoint.check(), this.deps.network.check()]);
    this.log.info(Ev.AGENT_CAPABILITIES, { nodeId: this.id, checkpoint: cp, network: net, objectStore: this.deps.objectStore.name });
    if (!cp.ok || !net.ok) throw new Error(`host capability check failed: ${JSON.stringify({ cp, net })}`);
    this.running = true;
    this.hbTimer = this.deps.clock.setInterval(() => void this.heartbeat(), this.cfg.heartbeatIntervalMs);
    this.syncTimer = this.deps.clock.setInterval(() => this.idleSyncAll(), this.cfg.idleSyncIntervalMs);
    void this.heartbeat();
  }

  /** Stop timers only (replicas keep their state). */
  stop(): void {
    this.running = false;
    this.deps.clock.clear(this.hbTimer);
    this.deps.clock.clear(this.syncTimer);
    for (const r of this.replicas.values()) this.clearFlush(r);
  }

  get isRunning() {
    return this.running;
  }

  // ───────────────────────────── RPC handlers ─────────────────────────────

  inventory(): AgentInventory {
    return { nodeId: this.id, replicas: this.reports() };
  }

  private newReplica(spec: WorkloadSpec, vip: string, state: ReplicaState, epoch: number): LocalReplica {
    return {
      spec,
      vip,
      state,
      epoch,
      standbys: [],
      syncSeq: null,
      lastSyncAt: null,
      syncing: false,
      syncStage: null,
      syncStartedAt: 0,
      syncStuckLogged: false,
      flushTimer: undefined,
      flushAgain: false,
      heldSince: null,
      outputStalled: false,
      ackedSeq: new Map(),
      pendingSince: new Map(),
      evicting: new Set(),
      lagLogged: new Set(),
      pauseImage: false,
      stats: { dumps: 0, idleSkips: 0, egressTriggered: 0 },
    };
  }

  /** In-flight teardowns (self-fence, wipe) per workload: kill and destroy are keyed by workload id. */
  private teardowns = new Map<string, Set<Promise<void>>>();

  private tearDown(wid: string, f: () => Promise<void>): Promise<void> {
    const p = f();
    let set = this.teardowns.get(wid);
    if (!set) this.teardowns.set(wid, (set = new Set()));
    set.add(p);
    const done = () => {
      set.delete(p);
      if (set.size === 0 && this.teardowns.get(wid) === set) this.teardowns.delete(wid);
    };
    p.then(done, done);
    return p;
  }

  private async createNamespace(r: LocalReplica) {
    // An older copy of this workload may still be tearing down on this node (its kill/destroy are
    // keyed by workload id): building the new copy first would let that destroy remove the new
    // namespace (seen in the matrix: restores then failed with "cannot open /run/netns/...").
    for (let set = this.teardowns.get(r.spec.id); set?.size; set = this.teardowns.get(r.spec.id)) await Promise.allSettled([...set]);
    await this.deps.network.createNamespace(r.spec.id, r.vip);
    this.deps.network.watchEgress(r.spec.id, () => this.onEgress(r));
  }

  /** Discard any local copy of a workload (process, image, netns). */
  private async wipe(wid: string) {
    const r = this.replicas.get(wid);
    if (r) this.clearFlush(r);
    this.replicas.delete(wid);
    await this.tearDown(wid, async () => {
      await this.deps.checkpoint.kill(wid);
      await this.deps.network.destroy(wid);
    });
  }

  async provision(req: ProvisionRequest): Promise<void> {
    const existing = this.replicas.get(req.spec.id);
    if (existing) {
      if (isHolderState(existing.state)) throw conflict(`${req.spec.id} is ${existing.state} on ${this.id}`);
      // Re-provision of a standby: discard any image it holds. A stale image could be older
      // than output another ACTIVE already released, so it must never be promotable.
      await this.wipe(req.spec.id);
    }
    const r = this.newReplica(req.spec, req.vip, S.PROVISIONING, req.epoch);
    this.replicas.set(req.spec.id, r);
    await this.createNamespace(r);
    await this.deps.checkpoint.prepareStandby(req.spec);
    this.transition(r, S.PASSIVE_STANDBY, 'provisioned');
  }

  /** Invariant 3, enforced locally: never thaw unless the gateway admits exactly (this node, epoch). */
  private async fenceConfirmed(wid: string, epoch: number): Promise<boolean> {
    const f = await this.deps.gateway.state(wid).catch(() => null);
    return !!f && f.epoch === epoch && f.activeNodeId === this.id;
  }

  async promote(req: PromoteRequest): Promise<PromoteResult> {
    const r = this.replicas.get(req.workloadId);
    if (!r) throw notFound(`no replica of ${req.workloadId} on ${this.id}`);
    if (r.state === S.ACTIVE && r.epoch === req.epoch) return { coldStart: false, resumedFromSeq: null }; // idempotent replay
    if (req.epoch < r.epoch || (req.epoch === r.epoch && r.state !== S.PASSIVE_STANDBY)) {
      this.log.warn(Ev.PROMOTE_REJECTED, { workloadId: req.workloadId, epoch: req.epoch, knownEpoch: r.epoch, reason: 'stale epoch' });
      throw conflict(`stale promote: epoch ${req.epoch} < known ${r.epoch}`);
    }
    if (r.state === S.ACTIVE || r.state === S.PAUSING) {
      // Re-key in place under a newer epoch:
      //  - ACTIVE: a previous PROMOTE's response was lost, or the router re-asserts the holder;
      //  - PAUSING: the pause failed after the network-lock; thaw the kept image in place.
      if (r.state === S.PAUSING && !r.pauseImage && !r.pauseAborted) throw conflict(`pause of ${req.workloadId} still in progress`);
      if (!(await this.fenceConfirmed(req.workloadId, req.epoch))) throw conflict(`fence for epoch ${req.epoch} not confirmed at gateway`);
      if (!this.replicas.has(req.workloadId) || (r.state !== S.ACTIVE && r.state !== S.PAUSING)) throw conflict(`replica of ${req.workloadId} changed state during re-key`);
      let resumedFromSeq: number | null = null;
      const resumedInPlace = r.state === S.PAUSING;
      if (resumedInPlace && r.pauseImage) {
        resumedFromSeq = (await this.deps.checkpoint.restore(req.workloadId)).resumedFromSeq;
        r.pauseImage = false;
        r.syncSeq = resumedFromSeq;
      } else if (resumedInPlace && this.deps.checkpoint.exited?.(req.workloadId)) {
        await this.selfFence(r, 'process exited while its pause was being aborted');
        throw conflict(`${req.workloadId} exited during the aborted pause`);
      }
      r.pauseAborted = false;
      this.setTargets(r, req.standbys, req.peerAddresses, req.redundancy);
      await this.deps.network.unlock(req.workloadId, req.epoch);
      r.epoch = req.epoch;
      if (resumedInPlace) this.transition(r, S.ACTIVE, `pause aborted, resumed in place at epoch ${req.epoch}`);
      this.log.info(Ev.REPLICA_PROMOTED, { workloadId: req.workloadId, nodeId: this.id, epoch: req.epoch, coldStart: false, resumedFromSeq, restoreMs: 0, vip: r.vip, rekeyed: true, resumedInPlace });
      return { coldStart: false, resumedFromSeq };
    }
    if (r.state !== S.PASSIVE_STANDBY) throw conflict(`cannot promote from ${r.state}`);
    this.transition(r, S.PROMOTING, `promote epoch ${req.epoch}`);

    const fence = await this.deps.gateway.state(req.workloadId).catch(() => null);
    if (!fence || fence.epoch !== req.epoch || fence.activeNodeId !== this.id) {
      if ((r.state as ReplicaState) === S.PROMOTING) this.transition(r, S.PASSIVE_STANDBY, 'fence not confirmed');
      this.log.warn(Ev.PROMOTE_REJECTED, { workloadId: req.workloadId, epoch: req.epoch, gatewayFence: fence, reason: 'fence not confirmed at gateway' });
      throw conflict(`fence for epoch ${req.epoch} not confirmed at gateway`);
    }
    if ((r.state as ReplicaState) !== S.PROMOTING) throw conflict(`promotion of ${req.workloadId} interrupted (${r.state})`);

    const t0 = this.deps.clock.now();
    // PROMOTING already refuses new pushes; a push that was mid-write when we got here (the old
    // ACTIVE may still reach us when only the router lost it) must finish first.
    await r.applying?.catch(() => {});
    const hadImage = this.deps.checkpoint.hasImage(req.workloadId);
    let resumedFromSeq: number | null = null;
    let boundTo: string | undefined;
    try {
      if (hadImage) resumedFromSeq = (await this.deps.checkpoint.restore(req.workloadId)).resumedFromSeq;
      else {
        const { spec, platform } = this.maskedSpec(r.spec, req.cpuBaseline);
        await this.deps.checkpoint.coldStart(spec);
        boundTo = platform;
      }
    } catch (err) {
      // Nothing runs: be a standby again (keeping the image) so the router can retry here.
      if ((r.state as ReplicaState) === S.PROMOTING) this.transition(r, S.PASSIVE_STANDBY, `promotion failed: ${(err as Error).message.slice(0, 120)}`);
      throw err;
    }
    // In-sync set is known BEFORE the first packet can leave: no unprotected output window.
    this.setTargets(r, req.standbys, req.peerAddresses, req.redundancy);
    await this.deps.network.unlock(req.workloadId, req.epoch);
    r.epoch = req.epoch;
    if (resumedFromSeq !== null) r.syncSeq = resumedFromSeq;
    this.transition(r, S.ACTIVE, `promoted at epoch ${req.epoch}`);
    this.log.info(Ev.REPLICA_PROMOTED, { workloadId: req.workloadId, nodeId: this.id, epoch: req.epoch, coldStart: !hadImage, resumedFromSeq, restoreMs: this.deps.clock.now() - t0, vip: r.vip, standbys: r.standbys });
    return hadImage ? { coldStart: false, resumedFromSeq } : { coldStart: true, resumedFromSeq, platform: boundTo };
  }

  /**
   * A new process on a node with more CPU features than the pool shares: hide the extra ones from
   * the libraries that dispatch on them, so its checkpoints restore on every node of the pool.
   */
  private maskedSpec(spec: WorkloadSpec, baseline: string | undefined): { spec: WorkloadSpec; platform: string | undefined } {
    const own = this.deps.platform;
    if (!baseline || spec.cpu === 'native' || !platformCompatible(own, baseline)) return { spec, platform: own };
    const mask = cpuMaskEnv(own, baseline);
    if (!mask) return { spec, platform: platformCompatible(baseline, own) ? baseline : own }; // nothing beyond the pool's
    this.log.info('cpu.masked', { workloadId: spec.id, nodeId: this.id, hidden: mask.hidden, unmasked: mask.unmasked, env: mask.env });
    return { spec: { ...spec, env: mergeMaskEnv(spec.env, mask.env) }, platform: baseline };
  }

  private setTargets(r: LocalReplica, standbys?: string[], addrs?: Record<string, string>, redundancy?: number) {
    if (redundancy !== undefined) r.spec.redundancy = redundancy;
    for (const [id, addr] of Object.entries(addrs ?? {})) if (addr) this.peerAddresses.set(id, addr);
    if (!standbys) return;
    const next = standbys.filter((s) => s !== this.id);
    for (const m of [r.ackedSeq, r.pendingSince]) for (const s of [...m.keys()]) if (!next.includes(s)) m.delete(s);
    r.standbys = next;
  }

  /** GRACEFUL_DRAIN: network-lock → final dump (left stopped) → ship final delta → release committed output. */
  async drain(req: DrainRequest): Promise<DrainResult> {
    const r = this.replicas.get(req.workloadId);
    if (!r) throw notFound(`no replica of ${req.workloadId}`);
    if (r.state !== S.ACTIVE) throw conflict(`cannot drain from ${r.state}`);
    this.transition(r, S.DRAINING, `drain to ${req.targetNodeId}`);
    this.clearFlush(r);
    await this.deps.network.lock(req.workloadId);
    let barrier: EgressBarrier | undefined;
    const delta = await this.deps.checkpoint.finalDump(req.workloadId, { onFrozen: () => (barrier = this.deps.network.barrier(req.workloadId)) });
    // Ship the final state to every in-sync standby (the router may need to fall back past the target).
    const targets = [...new Set([req.targetNodeId, ...r.standbys])];
    const results = await this.pushAll(req.workloadId, r.epoch, targets, delta);
    results.forEach((x, i) => {
      if (x.status === 'rejected') this.log.warn('replica.drain_push_failed', { workloadId: req.workloadId, target: targets[i], error: (x.reason as Error).message });
    });
    const ackedCount = results.filter((x) => x.status === 'fulfilled').length;
    const acked = ackedCount === targets.length;
    // Only output whose producing state is on EVERY promotable standby may leave.
    if (acked && barrier !== undefined) this.deps.network.release(req.workloadId, barrier);
    r.syncSeq = delta.seq;
    this.log.info(Ev.SYNC_DELTA, { workloadId: req.workloadId, nodeId: this.id, seq: delta.seq, bytes: delta.bytes, durationMs: delta.durationMs, final: true, trigger: 'drain', standbys: targets.length, acked: ackedCount });
    return { workloadId: req.workloadId, seq: delta.seq, bytes: delta.bytes, durationMs: delta.durationMs, acked };
  }

  /**
   * Final (pause) dump of a network-locked workload. A packet that passed the filter just before
   * the lock can still land in a socket queue while CRIU's TCP repair reads it ("recv failed …
   * want N"), which fails the dump. A failed dump leaves the tree running behind the lock, so
   * it is safe to let the stragglers settle and try again before giving up (rollback).
   */
  private async finalDumpRetrying(wid: string, attempts = 3): Promise<CheckpointDelta> {
    for (let i = 1; ; i++) {
      if (i > 1) await new Promise<void>((res) => this.deps.clock.setTimeout(res, 100 * i));
      try {
        return await this.deps.checkpoint.finalDump(wid, { full: true }); // snapshot must be self-contained
      } catch (err) {
        if (i >= attempts || this.deps.checkpoint.exited?.(wid)) throw err;
        this.log.warn('pause.dump_retry', { workloadId: wid, nodeId: this.id, attempt: i, error: (err as Error).message.slice(0, 300) });
      }
    }
  }

  /**
   * `ngd pause`, agent side. The router has already installed the network-lock at every
   * gateway (fence with no admitted node), so nothing this process does can reach a peer and
   * no RST can leak. Dump → durable upload → kill the process tree (0 CPU / 0 RAM).
   */
  async pause(req: PauseRequest): Promise<PauseResult> {
    const wid = req.workloadId;
    const r = this.replicas.get(wid);
    if (!r) throw notFound(`no replica of ${wid} on ${this.id}`);
    if (r.state !== S.ACTIVE) throw conflict(`cannot pause from ${r.state}`);
    if (req.epoch <= r.epoch) throw conflict(`stale pause: epoch ${req.epoch} <= ${r.epoch}`);
    const f = await this.deps.gateway.state(wid).catch(() => null);
    if (!f || f.epoch !== req.epoch || f.activeNodeId !== null) throw conflict(`network-lock for epoch ${req.epoch} not confirmed at gateway`);
    if (this.replicas.get(wid) !== r || (r.state as ReplicaState) !== S.ACTIVE) throw conflict(`replica of ${wid} changed state before pause`);

    this.transition(r, S.PAUSING, `pause at epoch ${req.epoch}`);
    this.clearFlush(r);
    await this.deps.network.lock(wid);
    const t0 = this.deps.clock.now();
    let delta: CheckpointDelta;
    try {
      // criu dump --tcp-established --network-lock skip --leave-stopped
      delta = await this.finalDumpRetrying(wid);
    } catch (err) {
      // CRIU thaws the tree when a dump fails: the process is still running, held behind the
      // network-lock with nothing committed. Keep it; the router aborts the pause and re-keys it
      // in place (no failover, no lost state). Only a process that is gone is torn down.
      if (this.deps.checkpoint.exited?.(wid) !== false || this.replicas.get(wid) !== r) {
        await this.selfFence(r, `pause dump failed: ${(err as Error).message}`);
      } else {
        r.pauseAborted = true;
        this.log.warn(Ev.PAUSE_FAILED, { workloadId: wid, nodeId: this.id, epoch: req.epoch, stage: 'dump', processKept: true, error: (err as Error).message.slice(0, 300) });
      }
      throw new RpcError(500, 'PAUSE_DUMP_FAILED', (err as Error).message);
    }
    const dumpMs = this.deps.clock.now() - t0;
    const blob: SnapshotBlob = { format: 'ngd-snapshot/1', workloadId: wid, vip: r.vip, delta };
    const t1 = this.deps.clock.now();
    let put: { sha256: string; bytes: number };
    try {
      put = await this.deps.objectStore.put(req.snapshotKey, JSON.stringify(blob));
    } catch (err) {
      // Keep the frozen image: the router aborts the pause and resumes us in place (new epoch).
      await this.deps.checkpoint.applyDelta(delta);
      r.pauseImage = true;
      this.log.warn(Ev.PAUSE_FAILED, { workloadId: wid, nodeId: this.id, epoch: req.epoch, stage: 'upload', error: (err as Error).message });
      throw new RpcError(503, 'PAUSE_UPLOAD_FAILED', (err as Error).message);
    }
    const uploadMs = this.deps.clock.now() - t1;
    // Durable. Output held in (T0, T1] is discarded with the netns: it is still in the
    // checkpointed TCP send queue and goes out for the first time after resume.
    this.transition(r, S.PAUSED, 'snapshot durable');
    await this.wipe(wid);
    this.log.info(Ev.REPLICA_PAUSED, { workloadId: wid, nodeId: this.id, epoch: req.epoch, key: req.snapshotKey, sha256: put.sha256, bytes: put.bytes, seq: delta.seq, dumpMs, uploadMs });
    return { workloadId: wid, key: req.snapshotKey, sha256: put.sha256, bytes: put.bytes, seq: delta.seq, dumpMs, uploadMs };
  }

  /**
   * `ngd resume`, target side: hydrate + verify the snapshot, create the netns (locked),
   * confirm the gateway fence admits (this node, epoch), `criu restore --tcp-established`,
   * then network-unlock. Every failure cleans up completely (the process never emitted
   * anything), so errors returned here are definitive.
   */
  async resume(req: ResumeRequest): Promise<ResumeResult> {
    const wid = req.spec.id;
    const existing = this.replicas.get(wid);
    if (existing) {
      if (existing.state === S.ACTIVE && existing.epoch === req.epoch) return { resumedFromSeq: existing.syncSeq ?? 0, bytes: 0, downloadMs: 0, restoreMs: 0 };
      if (isHolderState(existing.state)) throw conflict(`${wid} is ${existing.state} on ${this.id}`);
      await this.wipe(wid);
    }
    const r = this.newReplica(req.spec, req.vip, S.RESUMING, req.epoch);
    this.replicas.set(wid, r);
    const fail = async (status: number, code: string, msg: string): Promise<never> => {
      if (this.replicas.get(wid) === r) await this.wipe(wid);
      this.log.warn(Ev.RESUME_FAILED, { workloadId: wid, nodeId: this.id, epoch: req.epoch, code, error: msg });
      throw new RpcError(status, code, msg);
    };
    try {
      await this.createNamespace(r);
      const t0 = this.deps.clock.now();
      const data = await this.deps.objectStore.get(req.snapshot.key);
      if (data === null) return await fail(404, 'SNAPSHOT_MISSING', `snapshot ${req.snapshot.key} not found`);
      const sha = sha256Hex(data);
      if (sha !== req.snapshot.sha256) {
        this.log.error(Ev.SNAPSHOT_CORRUPT, { workloadId: wid, nodeId: this.id, key: req.snapshot.key, expected: req.snapshot.sha256, actual: sha });
        return await fail(422, 'SNAPSHOT_CORRUPT', `sha256 mismatch for ${req.snapshot.key}`);
      }
      const blob = JSON.parse(data) as SnapshotBlob;
      if (blob.format !== 'ngd-snapshot/1' || blob.workloadId !== wid) return await fail(422, 'SNAPSHOT_INVALID', `snapshot ${req.snapshot.key} is not for ${wid}`);
      const downloadMs = this.deps.clock.now() - t0;
      await this.deps.checkpoint.prepareStandby(req.spec);
      await this.deps.checkpoint.applyDelta(blob.delta);
      if (!(await this.fenceConfirmed(wid, req.epoch))) return await fail(409, 'CONFLICT', `fence for epoch ${req.epoch} not confirmed at gateway`);
      if (this.replicas.get(wid) !== r || (r.state as ReplicaState) !== S.RESUMING) return await fail(409, 'CONFLICT', `resume of ${wid} interrupted`);
      const t1 = this.deps.clock.now();
      const { resumedFromSeq } = await this.deps.checkpoint.restore(wid);
      const restoreMs = this.deps.clock.now() - t1;
      this.setTargets(r, req.standbys, req.peerAddresses, req.redundancy);
      await this.deps.network.unlock(wid, req.epoch);
      r.syncSeq = resumedFromSeq;
      this.transition(r, S.ACTIVE, `resumed at epoch ${req.epoch}`);
      this.log.info(Ev.REPLICA_RESUMED, { workloadId: wid, nodeId: this.id, epoch: req.epoch, key: req.snapshot.key, bytes: Buffer.byteLength(data), resumedFromSeq, downloadMs, restoreMs, vip: r.vip });
      return { resumedFromSeq, bytes: Buffer.byteLength(data), downloadMs, restoreMs };
    } catch (err) {
      if (err instanceof RpcError) throw err;
      return await fail(422, 'RESUME_FAILED', (err as Error).message);
    }
  }

  async fence(req: FenceRequest): Promise<void> {
    const r = this.replicas.get(req.workloadId);
    if (!r) return;
    if (isHolderState(r.state) && r.epoch < req.epoch) {
      await this.selfFence(r, `fenced by router at epoch ${req.epoch}`);
    } else if (r.state === S.PASSIVE_STANDBY || r.state === S.PROVISIONING) {
      r.epoch = Math.max(r.epoch, req.epoch);
    }
  }

  /** Apply the router's desired state. The list is authoritative for this node. */
  async assign(assignments: Assignment[]): Promise<void> {
    const byId = new Map(assignments.map((a) => [a.workloadId, a]));
    for (const r of [...this.replicas.values()]) {
      const a = byId.get(r.spec.id);
      if (!a || a.role === 'remove') {
        if (r.state === S.PROVISIONING) continue; // router may not have recorded it yet
        await this.selfFence(r, a ? 'removed by router' : 'unknown to router');
        continue;
      }
      if (r.state === S.ACTIVE || r.state === S.DRAINING || r.state === S.PAUSING) {
        if (a.role !== 'active' || a.activeNodeId !== this.id || a.epoch > r.epoch) {
          await this.selfFence(r, `superseded: router says ${a.role}@${a.activeNodeId} epoch ${a.epoch}`);
          continue;
        }
        if (r.state === S.ACTIVE) this.setTargets(r, a.standbys.filter((s) => !r.evicting.has(s)), a.peerAddresses, a.redundancy);
      } else if (r.state === S.PASSIVE_STANDBY) {
        if (a.role === 'standby') r.epoch = Math.max(r.epoch, a.epoch);
      }
    }
  }

  /** Standby side of the dirty-page stream. */
  async receiveDelta(push: DeltaPush): Promise<{ ackSeq: number }> {
    const r = this.replicas.get(push.workloadId);
    if (!r) throw notFound(`no standby for ${push.workloadId}`);
    if (r.state !== S.PASSIVE_STANDBY) {
      this.log.debug(Ev.SYNC_REJECTED, { workloadId: push.workloadId, from: push.fromNodeId, reason: `state ${r.state}` });
      throw conflict(`not a standby (${r.state})`);
    }
    if (push.epoch < r.epoch) {
      this.log.warn(Ev.SYNC_REJECTED, { workloadId: push.workloadId, from: push.fromNodeId, epoch: push.epoch, knownEpoch: r.epoch, reason: 'stale epoch' });
      throw conflict(`stale delta epoch ${push.epoch} < ${r.epoch}`);
    }
    r.epoch = push.epoch;
    const prev = r.applying;
    const apply = (async () => {
      await prev?.catch(() => {});
      await this.deps.checkpoint.applyDelta(push.delta);
    })();
    r.applying = apply;
    try {
      await apply;
    } finally {
      if (r.applying === apply) r.applying = undefined;
    }
    r.syncSeq = push.delta.seq;
    r.lastSyncAt = this.deps.clock.now();
    return { ackSeq: push.delta.seq };
  }

  /** SIGTERM path: ask the router to hand every ACTIVE replica off with a 0ms state gap, then exit. */
  async shutdown(): Promise<void> {
    for (const r of [...this.replicas.values()]) {
      if (r.state !== S.ACTIVE) continue;
      try {
        await this.deps.router.requestHandoff(r.spec.id, this.id);
      } catch (err) {
        this.log.warn('agent.shutdown_handoff_failed', { workloadId: r.spec.id, error: (err as Error).message });
      }
    }
    this.stop();
    for (const r of [...this.replicas.values()]) await this.selfFence(r, 'agent shutdown', true);
  }

  // ───────────────────────────── loops ─────────────────────────────

  private reports(): ReplicaReport[] {
    return [...this.replicas.values()].map((r) => ({
      workloadId: r.spec.id,
      state: r.state,
      epoch: r.epoch,
      syncSeq: r.syncSeq,
      lastSyncAt: r.lastSyncAt,
      latencyMs: r.state === S.ACTIVE ? this.deps.checkpoint.probeLatency(r.spec.id) : null,
      spec: r.spec,
      vip: r.vip,
    }));
  }

  async heartbeat(): Promise<void> {
    if (!this.running) return;
    const hb: TelemetryHeartbeat = {
      nodeId: this.id,
      provider: this.deps.provider,
      platform: this.deps.platform,
      region: this.deps.region,
      address: this.deps.address,
      sentAt: this.deps.clock.now(),
      nodeLatencyMs: this.deps.checkpoint.nodeLatency(),
      replicas: this.reports(),
    };
    const exits = this.pendingExits.slice();
    if (exits.length) hb.exits = exits;
    try {
      const res = await this.deps.router.heartbeat(hb);
      this.pendingExits = this.pendingExits.filter((e) => !exits.includes(e)); // delivered
      if (this.routerDown) {
        this.routerDown = false;
        this.log.info(Ev.ROUTER_REACHABLE, { nodeId: this.id });
      }
      if (!res.reconciling && this.running) {
        await this.assign(res.assignments);
        // Renewed only after the assignments are applied: a node the router had declared DEAD
        // self-fences its superseded ACTIVEs above before it may release anything again.
        this.leaseUntil = Math.max(this.leaseUntil, hb.sentAt + (res.leaseMs ?? DEFAULT_LEASE_MS));
        if (this.leaseLogged) {
          this.leaseLogged = false;
          this.log.info('output_commit.lease_renewed', { nodeId: this.id });
        }
      }
    } catch (err) {
      if (!this.routerDown) {
        this.routerDown = true;
        this.log.warn(Ev.ROUTER_UNREACHABLE, { nodeId: this.id, error: (err as Error).message, note: 'data plane continues' });
      }
    }
  }

  /** Activity gate: the first held packet of a burst schedules a coalesced T1 checkpoint. */
  private onEgress(r: LocalReplica) {
    if (!this.running || r.state !== S.ACTIVE || this.replicas.get(r.spec.id) !== r) return;
    if (r.syncing) {
      r.flushAgain = true;
      return;
    }
    if (r.flushTimer !== undefined) return;
    r.flushTimer = this.deps.clock.setTimeout(() => {
      r.flushTimer = undefined;
      if (r.state === S.ACTIVE && !r.syncing) void this.syncOnce(r, 'egress');
    }, this.cfg.egressCoalesceMs);
  }

  private clearFlush(r: LocalReplica) {
    if (r.flushTimer !== undefined) this.deps.clock.clear(r.flushTimer);
    r.flushTimer = undefined;
    r.flushAgain = false;
  }

  /** Relaxed background loop (no egress): pre-dump only if pages are dirty or a standby is behind. */
  private idleSyncAll() {
    if (!this.running) return;
    for (const r of this.replicas.values()) {
      if (r.state !== S.ACTIVE) continue;
      if (this.deps.checkpoint.exited?.(r.spec.id)) {
        void this.onProcessExited(r);
        continue;
      }
      if (!r.syncing && r.flushTimer === undefined) void this.syncOnce(r, 'idle');
    }
  }

  /**
   * The user process died on its own while ACTIVE. Whatever it emitted since the last committed
   * checkpoint is still held (never seen by the world), so the safe continuation is the last
   * checkpoint on a standby: self-fence here (drops the held output with the netns) and let the
   * router see the ACTIVE missing from our inventory and promote. With no standby, the router
   * cold-starts it (state lost, reported as such).
   */
  private async onProcessExited(r: LocalReplica) {
    if (this.replicas.get(r.spec.id) !== r || r.state !== S.ACTIVE) return;
    this.log.warn(Ev.WORKLOAD_EXITED, { workloadId: r.spec.id, nodeId: this.id, epoch: r.epoch, syncSeq: r.syncSeq, held: this.deps.network.held(r.spec.id) });
    // Queued before the self-fence, so whichever heartbeat first shows the ACTIVE gone also
    // carries the reason (the router's crash budget).
    this.pendingExits.push({ workloadId: r.spec.id, epoch: r.epoch, at: this.deps.clock.now() });
    if (this.pendingExits.length > 100) this.pendingExits.shift();
    await this.selfFence(r, 'workload process exited');
    void this.heartbeat();
  }

  /** One checkpoint T1: pre-dump (barrier while frozen) → all standbys → release output they all acknowledged. */
  async syncOnce(r: LocalReplica, trigger: 'egress' | 'idle' = 'idle'): Promise<void> {
    const wid = r.spec.id;
    if (trigger === 'idle') {
      const dirty = this.deps.checkpoint.dirtyPages(wid);
      const standbysCurrent = r.standbys.every((s) => r.ackedSeq.get(s) === r.syncSeq);
      if (dirty === 0 && this.deps.network.held(wid) === 0 && standbysCurrent && r.syncSeq !== null) {
        r.stats.idleSkips++;
        this.evictLagging(r);
        return;
      }
    } else r.stats.egressTriggered++;
    r.syncing = true;
    r.syncStage = 'dump';
    r.syncStartedAt = this.deps.clock.now();
    r.syncStuckLogged = false;
    try {
      let barrier: EgressBarrier | undefined;
      const delta = await this.deps.checkpoint.preDump(wid, { onFrozen: () => (barrier = this.deps.network.barrier(wid)) });
      r.stats.dumps++;
      if (r.state !== S.ACTIVE) return;
      const targets = [...r.standbys];
      r.syncStage = 'push';
      const results = await this.pushAll(wid, r.epoch, targets, delta);
      const now = this.deps.clock.now();
      let acked = 0;
      results.forEach((x, i) => {
        const s = targets[i]!;
        if (x.status === 'fulfilled') {
          acked++;
          r.ackedSeq.set(s, delta.seq);
          r.pendingSince.delete(s);
        } else if (!r.pendingSince.has(s)) {
          r.pendingSince.set(s, now);
          this.log.warn('sync.push_failed', { workloadId: wid, nodeId: this.id, standby: s, seq: delta.seq, error: (x.reason as Error)?.message ?? String(x.reason) });
        }
      });
      r.syncSeq = delta.seq;
      r.lastSyncAt = now;
      this.log.debug(Ev.SYNC_DELTA, { workloadId: wid, nodeId: this.id, seq: delta.seq, bytes: delta.bytes, durationMs: delta.durationMs, final: false, trigger, standbys: targets.length, acked });
      this.evictLagging(r);
      if (barrier === undefined || r.state !== S.ACTIVE) return;
      // Release (T1 -> T0) only when every promotable standby holds this checkpoint. With no
      // standbys, only an N=1 workload may run unprotected; otherwise hold until some exist.
      // ...and a live router lease (see AgentConfig.routerLease): without it the router may already
      // be starting another copy elsewhere (this node, or this node and its standbys, cut off).
      const needsLease = this.cfg.routerLease === 'all' || targets.length === 0;
      const leased = !needsLease || now < this.leaseUntil;
      if (!leased && !this.leaseLogged) {
        this.leaseLogged = true;
        this.log.warn('output_commit.lease_expired', { nodeId: this.id, workloadId: wid, note: 'output held until the router answers again' });
      }
      const protectedOk = targets.length > 0 ? acked === targets.length && sameMembers(targets, r.standbys) : r.spec.redundancy <= 1;
      const safe = protectedOk && leased;
      if (safe) {
        this.deps.network.release(wid, barrier);
        r.heldSince = null;
        if (r.outputStalled) {
          r.outputStalled = false;
          this.log.info('output_commit.resumed', { workloadId: wid, nodeId: this.id });
        }
      } else {
        r.heldSince ??= now;
        if (!r.outputStalled && now - r.heldSince > this.cfg.outputStallWarnMs) {
          r.outputStalled = true;
          this.log.warn(Ev.OUTPUT_COMMIT_DEGRADED, {
            workloadId: wid,
            nodeId: this.id,
            mode: 'holding',
            held: this.deps.network.held(wid),
            heldMs: now - r.heldSince,
            // Why: which standbys have not acked, membership changed mid-push, or no router lease.
            standbys: targets,
            acked,
            membersChanged: !sameMembers(targets, r.standbys),
            leased,
            seq: delta.seq,
          });
        }
      }
    } catch (err) {
      this.log.warn('sync.failed', { workloadId: wid, error: (err as Error).message });
      if (r.state === S.ACTIVE && this.deps.checkpoint.exited?.(wid)) void this.onProcessExited(r);
    } finally {
      r.syncing = false;
      r.syncStage = null;
      if (r.flushAgain) {
        r.flushAgain = false;
        this.onEgress(r);
      }
    }
  }

  /**
   * Push one checkpoint to every target. A standby that lacks the delta's base (newly
   * provisioned, or it missed a push) answers 409 BASE_MISMATCH and gets the full image instead.
   */
  private async pushAll(wid: string, epoch: number, targets: string[], delta: CheckpointDelta): Promise<PromiseSettledResult<unknown>[]> {
    let full: Promise<CheckpointDelta> | null = null;
    return Promise.allSettled(
      targets.map(async (s) => {
        try {
          return await this.deps.peers.pushDelta(s, { workloadId: wid, fromNodeId: this.id, epoch, delta });
        } catch (err) {
          if (!(err instanceof RpcError && err.code === 'BASE_MISMATCH') || !this.deps.checkpoint.fullDelta) throw err;
          full ??= this.deps.checkpoint.fullDelta(wid);
          const f = await full;
          if (f.seq !== delta.seq) throw new Error(`full image moved on (${f.seq} != ${delta.seq})`);
          this.log.info('sync.full_resync', { workloadId: wid, nodeId: this.id, standby: s, seq: f.seq, bytes: f.bytes });
          return await this.deps.peers.pushDelta(s, { workloadId: wid, fromNodeId: this.id, epoch, delta: f });
        }
      }),
    );
  }

  /** Standbys that stopped acknowledging are removed via the router, never unilaterally. */
  private evictLagging(r: LocalReplica) {
    const now = this.deps.clock.now();
    for (const s of r.standbys) {
      const since = r.pendingSince.get(s);
      if (r.evicting.has(s) || since === undefined || now - since <= this.cfg.standbyEvictMs) continue;
      // The last standby is kept while it is merely slow: evicting it cannot release anything
      // sooner (strict holding then waits for a whole replacement node), whereas a slow standby
      // that catches up releases the held output at once. A dead node is removed by the router;
      // a standby that stays silent for lastStandbyEvictMs is still replaced.
      const others = r.standbys.filter((x) => x !== s && !r.evicting.has(x)).length;
      if (others === 0 && now - since <= this.cfg.lastStandbyEvictMs) continue;
      r.evicting.add(s);
      if (!r.lagLogged.has(s)) {
        r.lagLogged.add(s);
        this.log.warn('sync.standby_lagging', { workloadId: r.spec.id, nodeId: this.id, standby: s, silentMs: now - since });
      }
      this.deps.router
        .evictStandby({ workloadId: r.spec.id, standbyNodeId: s, fromNodeId: this.id, epoch: r.epoch })
        .then(() => {
          this.setTargets(r, r.standbys.filter((x) => x !== s));
          r.lagLogged.delete(s);
          this.log.info('sync.standby_evicted', { workloadId: r.spec.id, nodeId: this.id, standby: s });
        })
        .catch(() => {})
        .finally(() => r.evicting.delete(s));
    }
  }

  private selfFence(r: LocalReplica, why: string, quiet = false): Promise<void> {
    // One fence per replica: duplicates (several queued heartbeats answered at once after a
    // partition or a freeze) would repeat lock/kill/destroy, and a late duplicate could hit a
    // newer copy of the same workload started on this node in between.
    r.fencing ??= this.tearDown(r.spec.id, () => this.doSelfFence(r, why, quiet));
    return r.fencing;
  }

  private async doSelfFence(r: LocalReplica, why: string, quiet: boolean) {
    const wasExecuting = isHolderState(r.state);
    this.clearFlush(r);
    if (this.replicas.get(r.spec.id) === r) this.replicas.delete(r.spec.id);
    if (r.state !== S.FENCED_DEAD) r.state = S.FENCED_DEAD;
    // The replica is already forgotten above, so every step runs even if an earlier one fails:
    // a lock error must never leave the process running untracked.
    const step = async (name: string, f: () => Promise<void>) => {
      try {
        await f();
      } catch (err) {
        this.log.error('replica.self_fence_step_failed', { workloadId: r.spec.id, nodeId: this.id, step: name, error: (err as Error).message });
      }
    };
    await step('lock', () => this.deps.network.lock(r.spec.id));
    await step('kill', () => this.deps.checkpoint.kill(r.spec.id));
    await step('destroy', () => this.deps.network.destroy(r.spec.id));
    if (!quiet) this.log[wasExecuting ? 'warn' : 'info'](Ev.REPLICA_SELF_FENCED, { workloadId: r.spec.id, nodeId: this.id, epoch: r.epoch, why });
  }

  private transition(r: LocalReplica, to: ReplicaState, why: string) {
    assertTransition(r.state, to, `${r.spec.id}@${this.id}: ${why}`);
    const from = r.state;
    r.state = to;
    this.log.debug(Ev.REPLICA_STATE, { workloadId: r.spec.id, nodeId: this.id, from, to, why });
  }

  // ── introspection ──
  replicaState(wid: string): ReplicaState | null {
    return this.replicas.get(wid)?.state ?? null;
  }
  replicaEpoch(wid: string): number | null {
    return this.replicas.get(wid)?.epoch ?? null;
  }
  syncStats(wid: string): { dumps: number; idleSkips: number; egressTriggered: number } | null {
    const r = this.replicas.get(wid);
    return r ? { ...r.stats } : null;
  }
}

function sameMembers(a: string[], b: string[]): boolean {
  return a.length === b.length && a.every((x) => b.includes(x));
}
