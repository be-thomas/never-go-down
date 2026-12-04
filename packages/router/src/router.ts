import {
  definedOnly,
  assertTransition,
  badRequest,
  conflict,
  Ev,
  isDefinitiveRejection,
  isHolderState,
  isLive,
  KeyedMutex,
  MAX_REDUNDANCY,
  NodeStatus,
  notFound,
  parseWorkloadSpec,
  ReplicaState,
  RpcError,
  sha256Hex,
  vipForIndex,
  withTimeout,
  WorkloadPhase,
  type AgentClient,
  type AgentInventory,
  type Assignment,
  type ClusterNode,
  type ClusterSnapshot,
  type Clock,
  type EventLog,
  type FenceState,
  type FloatingIpDriver,
  type GatewayClient,
  type HeartbeatResponse,
  type Logger,
  type NodeRef,
  type ObjectStore,
  type PauseResult,
  type ReplicaRecord,
  type SetEpochRequest,
  type SnapshotRef,
  type TelemetryHeartbeat,
  type TimerId,
  type WorkloadRecord,
  describePlatform,
  missingFeatures,
  platformArch,
  platformCompatible,
  poolBaseline,
} from '@ngd/shared';
import { pickNode } from './scheduler.ts';
import type { RouterStateStore } from './store.ts';

const S = ReplicaState;

export interface RouterConfig {
  /** Expected agent heartbeat cadence. */
  heartbeatIntervalMs: number;
  /** A node is declared DEAD after this long without a heartbeat. */
  heartbeatTimeoutMs: number;
  watchdogIntervalMs: number;
  /** Number of consecutive heartbeat samples in the rolling latency window. */
  latencyWindow: number;
  /** Node-level probe latency above which a node is DEGRADED (excluded from placement/promotion). */
  nodeDegradedLatencyMs: number;
  rpcTimeoutMs: number;
  /** After a gray-failure evacuation, the node stays DEGRADED (no placement/promotion) at least this long. */
  grayQuarantineMs: number;
  /** `move`: how long to wait for the destination to hold a first checkpoint before the final handoff. */
  moveSyncTimeoutMs: number;
  /** A node whose standby was evicted for not acknowledging is not re-chosen for that workload for this long. */
  evictCooldownMs: number;
  /** Crash budget: this many process exits of the ACTIVE within `crashLoopWindowMs` quarantine the workload. */
  crashLoopMax: number;
  crashLoopWindowMs: number;
}

export const DEFAULT_ROUTER_CONFIG: RouterConfig = {
  heartbeatIntervalMs: 3_000,
  heartbeatTimeoutMs: 10_000,
  watchdogIntervalMs: 1_000,
  latencyWindow: 3,
  nodeDegradedLatencyMs: 1_000,
  rpcTimeoutMs: 5_000,
  grayQuarantineMs: 5 * 60_000,
  moveSyncTimeoutMs: 5_000,
  evictCooldownMs: 30_000,
  crashLoopMax: 3,
  crashLoopWindowMs: 10 * 60_000,
};

export interface RouterDeps {
  clock: Clock;
  events: EventLog;
  store: RouterStateStore;
  agents: AgentClient;
  gateway: GatewayClient;
  /** Where paused workloads live. Used to recover pauses whose RPC response was lost and to delete consumed snapshots. */
  objectStore?: ObjectStore;
  /** Provider floating IP / anycast placement. Absent = addresses are not node-bound (simulator, single node). */
  floatingIp?: FloatingIpDriver;
  config?: Partial<RouterConfig>;
}

const key = (wid: string, nodeId: string) => `${wid}|${nodeId}`;
const avg = (xs: number[]) => xs.reduce((a, b) => a + b, 0) / xs.length;

/**
 * ngd-router: control plane. Owns the desired state, the fencing epochs and the
 * failover / heal decisions. Never on the data path: if it goes away, running
 * workloads keep running.
 *
 * Safety argument (no split brain):
 *  1. Epoch is persisted before the gateway is asked to fence.
 *  2. A standby is only ever sent PROMOTE after the gateway confirmed the fence
 *     that admits exactly that (node, epoch) and revokes every other peer.
 *  3. The agent re-verifies the fence at the gateway before unlocking egress.
 *  4. Agents reject PROMOTE/deltas carrying an epoch older than one they've seen.
 *  Hence at most one (node, epoch) can ever reach the outside world.
 */
export class Router {
  readonly cfg: RouterConfig;
  readonly nodes = new Map<string, ClusterNode>();
  /** Last node each workload's floating IP was moved to (re-asserted after a router restart). */
  private ipAt = new Map<string, string>();
  readonly workloads = new Map<string, WorkloadRecord>();
  private replicas = new Map<string, Map<string, ReplicaRecord>>();

  private nodeLat = new Map<string, number[]>();
  private replicaLat = new Map<string, number[]>();
  /** ACTIVE replicas flagged by the gray-failure detector for proactive handoff. */
  private evacuate = new Set<string>();
  /** ACTIVE replicas the hosting agent no longer reports as running. */
  private missingActive = new Set<string>();
  private insufficientLogged = new Map<string, number>();
  private quarantineUntil = new Map<string, number>();
  /** (workload|node) → time until which that node is not used for the workload's standbys again. */
  private evictedUntil = new Map<string, number>();
  /** Per workload: failed promotions of standbys that hold a checkpoint, since the last success. */
  private statefulPromoteFailures = new Map<string, number>();
  /** Gateway fences as of the last audit (used to detect an ACTIVE that a newer fence locked out). */
  private gwFences = new Map<string, FenceState>();

  private ready = false;
  private stopped = false;
  private watchdog: TimerId | undefined;
  private tickInFlight: Promise<void> | null = null;
  private mutex = new KeyedMutex();
  private log: Logger;

  private deps: RouterDeps;

  constructor(deps: RouterDeps) {
    this.deps = deps;
    this.cfg = { ...DEFAULT_ROUTER_CONFIG, ...definedOnly(deps.config) }; // an explicit undefined must not erase a default
    this.log = deps.events.scope('router');
  }

  get isReady() {
    return this.ready;
  }

  // ───────────────────────────── lifecycle ─────────────────────────────

  async start(): Promise<void> {
    this.stopped = false;
    await this.reconcile();
    this.watchdog = this.deps.clock.setInterval(() => void this.tick(), this.cfg.watchdogIntervalMs);
  }

  stop(): void {
    this.stopped = true;
    this.ready = false;
    this.deps.clock.clear(this.watchdog);
  }

  /** One watchdog pass: heartbeat timeouts, gateway audit, then converge every workload. */
  tick(): Promise<void> {
    if (this.tickInFlight) return this.tickInFlight;
    this.tickInFlight = (async () => {
      try {
        if (!this.ready || this.stopped) return;
        this.checkTimeouts();
        // Read the gateway first (adopting an epoch it is ahead on), converge (failover), and only
        // then re-assert lost fences: re-asserting waits on every node's gateway, and a dead node
        // costs a whole RPC timeout, which must never delay failing over away from it.
        const reassert = await this.auditGateway();
        for (const wid of [...this.workloads.keys()]) {
          if (this.stopped) return;
          // A pass can take a while (RPCs to a node that just died time out): re-check heartbeats
          // before each workload so a dead node is failed away from within this pass.
          this.checkTimeouts();
          await this.mutex.run(wid, () => this.converge(wid));
        }
        await this.reassertFences(reassert);
      } catch (err) {
        this.log.error('router.tick_failed', { error: (err as Error).message });
      } finally {
        this.tickInFlight = null;
      }
    })();
    return this.tickInFlight;
  }

  // ───────────────────────────── public API ─────────────────────────────

  deploy(input: unknown): WorkloadRecord {
    if (!this.ready) throw new RpcError(503, 'RECONCILING', 'router is reconciling');
    const spec = parseWorkloadSpec(input);
    if (this.workloads.has(spec.id)) throw conflict(`workload ${spec.id} already exists`);
    const idx = Number(this.deps.store.getMeta('vipIndex') ?? '0');
    this.deps.store.setMeta('vipIndex', String(idx + 1));
    const w: WorkloadRecord = {
      spec,
      vip: vipForIndex(idx),
      epoch: 0,
      activeNodeId: null,
      everActive: false,
      createdAt: this.deps.clock.now(),
      phase: WorkloadPhase.RUNNING,
      snapshot: null,
      pendingSnapshotKey: null,
    };
    this.workloads.set(spec.id, w);
    this.replicas.set(spec.id, new Map());
    this.saveW(w);
    this.log.info(Ev.WORKLOAD_DEPLOYED, { workloadId: spec.id, redundancy: spec.redundancy, vip: w.vip, maxDelayMs: spec.maxDelayMs, outputHolding: 'strict' });
    void this.kick(spec.id);
    return w;
  }

  /** The Invincibility Slider: change N (and/or the gray-failure threshold) live. */
  update(id: string, patch: { redundancy?: number; maxDelayMs?: number }): WorkloadRecord {
    const w = this.workloads.get(id);
    if (!w) throw notFound(`workload ${id}`);
    if (patch.redundancy !== undefined) {
      if (!Number.isInteger(patch.redundancy) || patch.redundancy < 1 || patch.redundancy > MAX_REDUNDANCY)
        throw badRequest(`redundancy must be 1..${MAX_REDUNDANCY}`);
      w.spec.redundancy = patch.redundancy;
    }
    if (patch.maxDelayMs !== undefined) {
      if (!(patch.maxDelayMs > 0)) throw badRequest('maxDelayMs must be > 0');
      w.spec.maxDelayMs = patch.maxDelayMs;
    }
    this.saveW(w);
    this.log.info('workload.updated', { workloadId: id, ...patch });
    void this.kick(id);
    return w;
  }

  /** Run convergence for one workload now (serialized with the watchdog). */
  kick(wid: string): Promise<void> {
    return this.mutex.run(wid, () => this.converge(wid)).catch((err) => {
      this.log.error('router.converge_failed', { workloadId: wid, error: (err as Error).message });
    });
  }

  heartbeat(hb: TelemetryHeartbeat): HeartbeatResponse {
    const now = this.deps.clock.now();
    let node = this.nodes.get(hb.nodeId);
    if (!node) {
      node = { id: hb.nodeId, provider: hb.provider, region: hb.region, address: hb.address, status: NodeStatus.ALIVE, lastHeartbeatAt: now, latencyMs: null, registeredAt: now };
      this.nodes.set(node.id, node);
      this.log.info(Ev.NODE_REGISTERED, { nodeId: node.id, provider: node.provider, region: node.region });
    } else if (node.status === NodeStatus.DEAD) {
      node.status = NodeStatus.ALIVE;
      this.nodeLat.delete(node.id);
      this.log.info(Ev.NODE_RECOVERED, { nodeId: node.id, silentMs: now - node.lastHeartbeatAt });
    }
    Object.assign(node, { provider: hb.provider, region: hb.region, address: hb.address, lastHeartbeatAt: now });
    if (hb.platform !== undefined) node.platform = hb.platform;
    this.trackNodeLatency(node, hb.nodeLatencyMs);
    this.deps.store.saveNode(node);

    if (!this.ready) return { reconciling: true, assignments: [], leaseMs: this.leaseMs };

    const reported = new Map(hb.replicas.map((r) => [r.workloadId, r]));
    for (const e of hb.exits ?? []) this.recordExit(node.id, e.workloadId, e.epoch);
    for (const rep of hb.replicas) {
      const w = this.workloads.get(rep.workloadId);
      const r = this.replicas.get(rep.workloadId)?.get(node.id);
      if (!w || !r) continue;
      if (rep.syncSeq !== r.syncSeq) {
        r.syncSeq = rep.syncSeq;
        r.lastSyncAt = rep.lastSyncAt;
        this.deps.store.saveReplica(r);
      }
      if (r.state === S.ACTIVE && rep.state === S.ACTIVE && rep.epoch === r.epoch && rep.latencyMs !== null) this.trackReplicaLatency(w, r, rep.latencyMs);
      // A resume whose RPC outcome was unknown: the target reports it running at our epoch.
      if (r.state === S.RESUMING && rep.state === S.ACTIVE && rep.epoch === r.epoch) {
        this.finishResume(w, r, null);
        void this.kick(w.spec.id);
      }
    }
    // Replicas we believe exist on this node but the agent no longer runs.
    for (const [wid, reps] of this.replicas) {
      const r = reps.get(node.id);
      if (!r || now - r.createdAt < this.cfg.heartbeatIntervalMs) continue;
      const rep = reported.get(wid);
      // PROMOTING at our epoch is a heartbeat built while the promotion we already saw succeed was
      // still finishing (it raced the PROMOTE reply), not a missing ACTIVE.
      const promotingNow = !!rep && rep.state === S.PROMOTING && rep.epoch === r.epoch;
      // A report below the epoch we saw it promoted at was built before that PROMOTE succeeded (an
      // agent never goes back to an older epoch after a successful promotion): with several
      // routers, a heartbeat retried on the next router after a timeout arrives this late.
      const builtBefore = !!rep && rep.epoch < r.epoch;
      const gone =
        (r.state === S.ACTIVE && !promotingNow && !builtBefore &&(!rep || (rep.state !== S.ACTIVE && rep.state !== S.DRAINING && rep.state !== S.PAUSING))) ||
        (r.state === S.RESUMING && (!rep || (rep.state !== S.RESUMING && rep.state !== S.ACTIVE)));
      if (gone) {
        if (!this.missingActive.has(key(wid, node.id))) this.log.warn('replica.active_missing', { workloadId: wid, nodeId: node.id, reportedState: rep?.state ?? null });
        this.missingActive.add(key(wid, node.id));
      } else if (r.state === S.PASSIVE_STANDBY && !rep) {
        this.setState(r, S.FENCED_DEAD, 'standby missing from agent inventory');
      }
    }
    return { reconciling: false, assignments: this.assignmentsFor(node.id, new Set(reported.keys())), leaseMs: this.leaseMs };
  }

  /**
   * The ACTIVE's process exited on its own (the agent already self-fenced it). Counts against the
   * crash budget; once it is spent the workload is QUARANTINED instead of failed over again,
   * because a deterministic crash would just replay from the restored checkpoint forever.
   */
  private recordExit(nodeId: string, wid: string, epoch: number) {
    const w = this.workloads.get(wid);
    if (!w || w.phase !== WorkloadPhase.RUNNING) return;
    const now = this.deps.clock.now();
    const crashes = (w.crashes ?? []).filter((c) => now - c.at < this.cfg.crashLoopWindowMs);
    if (crashes.some((c) => c.epoch === epoch && c.nodeId === nodeId)) return; // re-sent report
    crashes.push({ at: now, epoch, nodeId });
    w.crashes = crashes;
    if (crashes.length >= this.cfg.crashLoopMax) {
      w.phase = WorkloadPhase.QUARANTINED;
      w.quarantine = { at: now, reason: `${crashes.length} process exits within ${Math.round(this.cfg.crashLoopWindowMs / 1000)}s`, lastNodeId: nodeId };
      this.log.error(Ev.WORKLOAD_QUARANTINED, { workloadId: wid, nodeId, epoch, crashes: crashes.length, windowMs: this.cfg.crashLoopWindowMs, note: 'no failover; standbys keep the last committed checkpoint' });
    }
    this.saveW(w);
    void this.kick(wid);
  }

  /** Leave QUARANTINED: reset the crash budget and fail over to the freshest standby (or cold start). */
  release(wid: string): Promise<WorkloadRecord> {
    if (!this.ready) throw new RpcError(503, 'RECONCILING', 'router is reconciling');
    return this.mutex.run(wid, async () => {
      const w = this.workloads.get(wid);
      if (!w) throw notFound(`workload ${wid}`);
      if (w.phase !== WorkloadPhase.QUARANTINED) throw conflict(`${wid} is ${w.phase}, not QUARANTINED`);
      w.phase = WorkloadPhase.RUNNING;
      w.quarantine = null;
      w.crashes = [];
      this.saveW(w);
      this.log.warn(Ev.WORKLOAD_RELEASED, { workloadId: wid });
      await this.converge(wid);
      return w;
    });
  }

  async requestHandoff(wid: string, fromNodeId: string): Promise<void> {
    if (!this.ready) throw new RpcError(503, 'RECONCILING', 'router is reconciling');
    await this.mutex.run(wid, async () => {
      const w = this.workloads.get(wid);
      const active = this.replicas.get(wid)?.get(fromNodeId);
      if (!w || !active || active.state !== S.ACTIVE) throw conflict(`${fromNodeId} is not ACTIVE for ${wid}`);
      if (this.candidates(w, fromNodeId).length === 0) throw conflict(`no PASSIVE_STANDBY available to take over ${wid}`);
      const ok = await this.handoffLocked(w, active, 'graceful_shutdown');
      if (!ok) throw new RpcError(503, 'HANDOFF_FAILED', `handoff of ${wid} failed; router will retry via failover`);
    });
  }

  /**
   * Called by the ACTIVE when a standby stops acknowledging checkpoints. Removing it here
   * (durably) is what makes it safe for the ACTIVE to release output without that standby:
   * it can no longer be promoted with a stale image.
   */
  async evictStandby(req: { workloadId: string; standbyNodeId: string; fromNodeId: string; epoch: number }): Promise<void> {
    if (!this.ready) throw new RpcError(503, 'RECONCILING', 'router is reconciling');
    await this.mutex.run(req.workloadId, async () => {
      const w = this.workloads.get(req.workloadId);
      const active = this.replicas.get(req.workloadId)?.get(req.fromNodeId);
      if (!w || !active || active.state !== S.ACTIVE || active.epoch !== req.epoch) throw conflict(`${req.fromNodeId} is not the ACTIVE at epoch ${req.epoch}`);
      const sb = this.reps(req.workloadId).get(req.standbyNodeId);
      if (sb && (sb.state === S.PASSIVE_STANDBY || sb.state === S.PROVISIONING)) {
        this.setState(sb, S.FENCED_DEAD, `evicted by ACTIVE ${req.fromNodeId}: not acknowledging checkpoints`);
        this.evictedUntil.set(key(req.workloadId, req.standbyNodeId), this.deps.clock.now() + this.cfg.evictCooldownMs);
        this.log.warn('replica.standby_evicted', { workloadId: req.workloadId, nodeId: req.standbyNodeId, by: req.fromNodeId });
      }
    });
    void this.kick(req.workloadId);
  }

  // ───────────────────────────── pause / resume / move ─────────────────────────────

  /**
   * `ngd pause`: network-lock at every gateway (new epoch, nobody admitted) → the ACTIVE's agent
   * dumps with --tcp-established, uploads (SHA-256) and kills the process tree → standbys are
   * released. Afterwards the workload uses 0 CPU / 0 RAM anywhere; only its snapshot exists.
   */
  pause(wid: string): Promise<WorkloadRecord> {
    if (!this.ready) throw new RpcError(503, 'RECONCILING', 'router is reconciling');
    return this.mutex.run(wid, () => this.pauseLocked(wid));
  }

  private async pauseLocked(wid: string): Promise<WorkloadRecord> {
    const w = this.workloads.get(wid);
    if (!w) throw notFound(`workload ${wid}`);
    if (w.phase === WorkloadPhase.PAUSED) return w;
    if (w.phase !== WorkloadPhase.RUNNING) throw conflict(`${wid} is ${w.phase}`);
    const h = this.holder(wid);
    if (!h || h.state !== S.ACTIVE || this.nodeStatus(h.nodeId) === NodeStatus.DEAD || this.missingActive.has(key(wid, h.nodeId)) || this.lockedOut(h))
      throw conflict(`${wid} has no healthy ACTIVE to pause right now`);

    const t0 = this.deps.clock.now();
    const from = w.epoch;
    const epoch = from + 1;
    const snapshotKey = `snapshots/${wid}/${epoch}`;
    w.epoch = epoch; // write-ahead, like every fence
    w.phase = WorkloadPhase.PAUSING;
    w.pendingSnapshotKey = snapshotKey;
    this.saveW(w);
    this.setState(h, S.PAUSING, 'pause requested');
    this.log.info(Ev.WORKLOAD_PAUSING, { workloadId: wid, nodeId: h.nodeId, epoch, key: snapshotKey });

    // 1. network-lock: every gateway drops the VIP (no egress, and no RSTs while frozen/absent).
    try {
      await withTimeout(this.setEpoch({ workloadId: wid, vip: w.vip, epoch, activeNodeId: null, reason: 'pause' }), this.cfg.rpcTimeoutMs, 'gateway.fence');
    } catch (err) {
      this.log.error(Ev.FENCE_FAILED, { workloadId: wid, epoch, activeNodeId: null, reason: 'pause', error: (err as Error).message });
      w.phase = WorkloadPhase.RUNNING;
      w.pendingSnapshotKey = null;
      this.saveW(w);
      if (this.reps(wid).get(h.nodeId) === h) this.setState(h, S.ACTIVE, 'pause aborted: network-lock not confirmed');
      throw new RpcError(503, 'PAUSE_FAILED', `network-lock not confirmed: ${(err as Error).message}`);
    }
    this.deps.store.appendEpoch({ workloadId: wid, epoch, activeNodeId: null, revokedNodeIds: [h.nodeId], reason: 'pause', issuedAt: this.deps.clock.now() });
    this.log.warn(Ev.EPOCH_CHANGED, { workloadId: wid, fromEpoch: from, toEpoch: epoch, activeNodeId: null, revokedNodeId: h.nodeId, reason: 'pause' });

    // 2-3. Dump, durable upload, tear down compute.
    let res: Pick<PauseResult, 'sha256' | 'bytes'> & { seq: number | null };
    try {
      res = await withTimeout(this.deps.agents.pause(this.nodeRef(h.nodeId), { workloadId: wid, epoch, snapshotKey }), this.cfg.rpcTimeoutMs * 6, 'pause');
    } catch (err) {
      // The response may have been lost after the snapshot became durable.
      const stored = isDefinitiveRejection(err) ? null : await this.readSnapshot(snapshotKey);
      if (!stored) {
        await this.abortPause(w, h, err as Error);
        throw new RpcError(503, 'PAUSE_FAILED', `pause of ${wid} failed and was rolled back: ${(err as Error).message}`);
      }
      this.log.warn('pause.response_lost', { workloadId: wid, nodeId: h.nodeId, key: snapshotKey, note: 'snapshot found in object storage; completing pause' });
      res = { ...stored, seq: null };
    }
    await this.finishPause(w, h, { key: snapshotKey, sha256: res.sha256, bytes: res.bytes, epoch, seq: res.seq, takenAt: this.deps.clock.now(), fromNodeId: h.nodeId, platform: w.platform ?? this.nodes.get(h.nodeId)?.platform, pauseMs: this.deps.clock.now() - t0 });
    return w;
  }

  private async finishPause(w: WorkloadRecord, h: ReplicaRecord | null, snap: SnapshotRef) {
    const wid = w.spec.id;
    w.snapshot = snap;
    w.phase = WorkloadPhase.PAUSED;
    w.activeNodeId = null;
    w.pendingSnapshotKey = null;
    this.saveW(w);
    if (h && this.reps(wid).get(h.nodeId) === h && h.state === S.PAUSING) {
      this.setState(h, S.PAUSED, 'snapshot durable');
      this.setState(h, S.FENCED_DEAD, 'paused: compute released');
    }
    // A paused workload consumes nothing anywhere: release every standby too.
    const released: string[] = [];
    for (const r of [...this.reps(wid).values()]) {
      released.push(r.nodeId);
      this.setState(r, S.FENCED_DEAD, 'workload paused');
    }
    const tellNodes: Promise<unknown>[] = [];
    for (const id of new Set([...released, ...(h ? [h.nodeId] : [])])) {
      for (const k of [this.evacuate, this.missingActive]) k.delete(key(wid, id));
      this.replicaLat.delete(key(wid, id));
      if (this.nodeStatus(id) !== NodeStatus.DEAD)
        tellNodes.push(withTimeout(this.deps.agents.assign(this.nodeRef(id), this.assignmentsFor(id, new Set([wid]))), this.cfg.rpcTimeoutMs, 'assign').catch(() => {}));
    }
    // Best effort (unreachable hosts get 'remove' on their next heartbeat), but normally done before we return.
    await Promise.all(tellNodes);
    this.log.info(Ev.WORKLOAD_PAUSED, { workloadId: wid, nodeId: snap.fromNodeId, epoch: snap.epoch, key: snap.key, sha256: snap.sha256, bytes: snap.bytes, seq: snap.seq, pauseMs: snap.pauseMs, standbysReleased: released.length });
  }

  /** The pause did not become durable: roll back to RUNNING and thaw the ACTIVE in place under a new epoch. */
  private async abortPause(w: WorkloadRecord, h: ReplicaRecord, err: Error) {
    this.log.warn(Ev.PAUSE_FAILED, { workloadId: w.spec.id, nodeId: h.nodeId, epoch: w.epoch, error: err.message, action: 'resume_in_place' });
    w.phase = WorkloadPhase.RUNNING;
    w.pendingSnapshotKey = null;
    this.saveW(w);
    if (this.reps(w.spec.id).get(h.nodeId) !== h || h.state !== S.PAUSING) return;
    this.setState(h, S.ACTIVE, 'pause aborted');
    // If this fails, converge's locked-out rule retries it (or fails over to a standby).
    await this.refenceInPlace(w, h, 'pause_aborted');
  }

  /**
   * SET_EPOCH at every gateway, then (when a node is admitted) move the workload's public
   * address to that node. Either step failing means the fence is not confirmed: nothing is
   * promoted or resumed that the network would not route to.
   */
  private async setEpoch(req: SetEpochRequest): Promise<FenceState> {
    const f = await this.deps.gateway.fence(req);
    if (req.activeNodeId !== null && this.deps.floatingIp && this.ipAt.get(req.workloadId) !== req.activeNodeId) {
      const t0 = this.deps.clock.now();
      await this.deps.floatingIp.assign({ workloadId: req.workloadId, vip: req.vip, nodeId: req.activeNodeId });
      this.ipAt.set(req.workloadId, req.activeNodeId);
      this.log.info(Ev.FLOATING_IP_ASSIGNED, { workloadId: req.workloadId, vip: req.vip, nodeId: req.activeNodeId, epoch: req.epoch, driver: this.deps.floatingIp.name, ms: this.deps.clock.now() - t0 });
    }
    return f;
  }

  /** Node ids whose heartbeats are current (the gateways that must confirm every fence). */
  liveNodeIds(): string[] {
    return [...this.nodes.values()].filter((n) => n.status !== NodeStatus.DEAD).map((n) => n.id);
  }

  /** Fence the current holder again under a fresh epoch and re-key it (no restore unless it was frozen for a pause). */
  private async refenceInPlace(w: WorkloadRecord, h: ReplicaRecord, reason: string): Promise<boolean> {
    const wid = w.spec.id;
    const from = w.epoch;
    const epoch = from + 1;
    w.epoch = epoch;
    this.saveW(w);
    try {
      await withTimeout(this.setEpoch({ workloadId: wid, vip: w.vip, epoch, activeNodeId: h.nodeId, reason }), this.cfg.rpcTimeoutMs, 'gateway.fence');
    } catch (err) {
      this.log.error(Ev.FENCE_FAILED, { workloadId: wid, epoch, activeNodeId: h.nodeId, reason, error: (err as Error).message });
      return false;
    }
    this.deps.store.appendEpoch({ workloadId: wid, epoch, activeNodeId: h.nodeId, revokedNodeIds: [], reason, issuedAt: this.deps.clock.now() });
    this.log.warn(Ev.EPOCH_CHANGED, { workloadId: wid, fromEpoch: from, toEpoch: epoch, activeNodeId: h.nodeId, revokedNodeId: null, reason });
    const standbys = this.liveStandbys(wid, h.nodeId);
    try {
      await withTimeout(
        this.deps.agents.promote(this.nodeRef(h.nodeId), { workloadId: wid, epoch, standbys, peerAddresses: this.addresses(standbys), redundancy: w.spec.redundancy }),
        this.cfg.rpcTimeoutMs,
        'promote',
      );
    } catch (err) {
      this.log.error(Ev.PROMOTE_FAILED, { workloadId: wid, epoch, nodeId: h.nodeId, reason, error: (err as Error).message });
      return false;
    }
    if (this.reps(wid).get(h.nodeId) !== h || h.state !== S.ACTIVE) return false;
    h.epoch = epoch;
    this.deps.store.saveReplica(h);
    w.activeNodeId = h.nodeId;
    this.saveW(w);
    this.log.info(Ev.REPLICA_PROMOTED, { workloadId: wid, nodeId: h.nodeId, epoch, reason, inPlace: true });
    void this.pushAssignments(wid);
    return true;
  }

  private async readSnapshot(snapshotKey: string): Promise<{ sha256: string; bytes: number } | null> {
    if (!this.deps.objectStore) return null;
    try {
      const data = await withTimeout(this.deps.objectStore.get(snapshotKey), this.cfg.rpcTimeoutMs, 'objectStore.get');
      return data === null ? null : { sha256: sha256Hex(data), bytes: Buffer.byteLength(data) };
    } catch {
      return null;
    }
  }

  /**
   * `ngd resume [--on node]`: new epoch → fence the target (the only node admitted) → target
   * hydrates + verifies the snapshot, restores the process tree and its TCP sockets, unlocks.
   */
  resume(wid: string, opts: { on?: string } = {}): Promise<WorkloadRecord> {
    if (!this.ready) throw new RpcError(503, 'RECONCILING', 'router is reconciling');
    return this.mutex.run(wid, () => this.resumeLocked(wid, opts.on));
  }

  private resumeTarget(w: WorkloadRecord, on: string | undefined): ClusterNode {
    if (on) {
      const n = this.nodes.get(on);
      if (!n) throw notFound(`node ${on}`);
      if (n.status === NodeStatus.DEAD) throw conflict(`node ${on} is DEAD`);
      if (!compatible(n, w.snapshot?.platform)) throw conflict(`node ${on} is ${describePlatform(n.platform)}; the snapshot of ${w.spec.id} was taken on ${describePlatform(w.snapshot?.platform)}${lacking(n, w.snapshot?.platform)}`);
      return n;
    }
    const orig = w.snapshot?.fromNodeId ? this.nodes.get(w.snapshot.fromNodeId) : undefined;
    if (orig && orig.status === NodeStatus.ALIVE) return orig;
    const n = pickNode([...this.nodes.values()].filter((x) => compatible(x, w.snapshot?.platform)), [], (id) => this.nodes.get(id), (id) => this.load(id));
    if (!n) throw conflict(`no node available to resume ${w.spec.id} on`);
    return n;
  }

  private async resumeLocked(wid: string, on: string | undefined): Promise<WorkloadRecord> {
    const w = this.workloads.get(wid);
    if (!w) throw notFound(`workload ${wid}`);
    if (w.phase === WorkloadPhase.RUNNING && (!on || w.activeNodeId === on)) return w;
    if (w.phase !== WorkloadPhase.PAUSED || !w.snapshot) throw conflict(`${wid} is ${w.phase}${w.phase === WorkloadPhase.RUNNING ? ' (use move)' : ''}`);
    const target = this.resumeTarget(w, on);
    const snap = w.snapshot;
    const t0 = this.deps.clock.now();
    const from = w.epoch;
    const epoch = from + 1;
    w.epoch = epoch;
    w.phase = WorkloadPhase.RESUMING;
    this.saveW(w);
    const rec: ReplicaRecord = { workloadId: wid, nodeId: target.id, state: S.RESUMING, epoch, syncSeq: snap.seq, lastSyncAt: null, createdAt: t0, updatedAt: t0 };
    this.reps(wid).set(target.id, rec);
    this.deps.store.saveReplica(rec);
    this.log.info(Ev.WORKLOAD_RESUMING, { workloadId: wid, nodeId: target.id, epoch, key: snap.key, pausedForMs: t0 - snap.takenAt });

    try {
      await withTimeout(this.setEpoch({ workloadId: wid, vip: w.vip, epoch, activeNodeId: target.id, reason: 'resume' }), this.cfg.rpcTimeoutMs, 'gateway.fence');
    } catch (err) {
      this.log.error(Ev.FENCE_FAILED, { workloadId: wid, epoch, activeNodeId: target.id, reason: 'resume', error: (err as Error).message });
      this.setState(rec, S.FENCED_DEAD, 'resume fence not confirmed');
      w.phase = WorkloadPhase.PAUSED;
      this.saveW(w);
      throw new RpcError(503, 'RESUME_FAILED', `fence not confirmed: ${(err as Error).message}`);
    }
    this.deps.store.appendEpoch({ workloadId: wid, epoch, activeNodeId: target.id, revokedNodeIds: [], reason: 'resume', issuedAt: this.deps.clock.now() });
    this.log.warn(Ev.EPOCH_CHANGED, { workloadId: wid, fromEpoch: from, toEpoch: epoch, activeNodeId: target.id, revokedNodeId: null, reason: 'resume' });

    try {
      const res = await withTimeout(
        this.deps.agents.resume(this.nodeRef(target.id), { spec: w.spec, vip: w.vip, epoch, snapshot: { key: snap.key, sha256: snap.sha256 }, standbys: [], redundancy: w.spec.redundancy }),
        this.cfg.rpcTimeoutMs * 6,
        'resume',
      );
      this.finishResume(w, rec, { ...res, totalMs: this.deps.clock.now() - t0 });
    } catch (err) {
      if (isDefinitiveRejection(err)) {
        // The target cleaned up without ever running the process: the snapshot is still valid.
        if (this.reps(wid).get(target.id) === rec) this.setState(rec, S.FENCED_DEAD, 'resume rejected');
        w.phase = WorkloadPhase.PAUSED;
        this.saveW(w);
        this.log.warn(Ev.RESUME_FAILED, { workloadId: wid, nodeId: target.id, epoch, definitive: true, error: (err as Error).message });
        await this.relock(w, 'resume_failed');
        const e = err as RpcError;
        throw new RpcError(e.status, e.code, `resume of ${wid} on ${target.id} failed: ${e.message}`);
      }
      // Unknown outcome: wait for the target to report (adopt) or to vanish (fail over).
      this.log.warn(Ev.RESUME_FAILED, { workloadId: wid, nodeId: target.id, epoch, definitive: false, error: (err as Error).message, note: 'awaiting target report' });
      throw new RpcError(503, 'RESUME_PENDING', `resume of ${wid} on ${target.id} has an unknown outcome; the router will adopt or fail over`);
    }
    void this.kick(wid); // heal: provision N-1 standbys (output is held until they ack)
    return w;
  }

  private finishResume(w: WorkloadRecord, rec: ReplicaRecord, res: { bytes: number; downloadMs: number; restoreMs: number; totalMs: number } | null) {
    const wid = w.spec.id;
    if (this.reps(wid).get(rec.nodeId) !== rec || rec.state !== S.RESUMING) return;
    const snap = w.snapshot;
    this.setState(rec, S.ACTIVE, 'resumed');
    w.activeNodeId = rec.nodeId;
    w.everActive = true;
    w.phase = WorkloadPhase.RUNNING;
    w.snapshot = null; // consumed: resuming it again would replay side effects
    this.saveW(w);
    this.log.info(Ev.WORKLOAD_RESUMED, {
      workloadId: wid,
      nodeId: rec.nodeId,
      epoch: rec.epoch,
      key: snap?.key ?? null,
      sameNode: snap?.fromNodeId === rec.nodeId,
      pausedForMs: snap ? this.deps.clock.now() - snap.takenAt : null,
      bytes: res?.bytes ?? null,
      downloadMs: res?.downloadMs ?? null,
      restoreMs: res?.restoreMs ?? null,
      totalMs: res?.totalMs ?? null,
      adopted: res === null,
    });
    if (snap && this.deps.objectStore) this.deps.objectStore.delete(snap.key).catch(() => {});
    void this.pushAssignments(wid);
  }

  /** Re-install the network-lock (nobody admitted) under a fresh epoch. Best effort. */
  private async relock(w: WorkloadRecord, reason: string) {
    const from = w.epoch;
    const epoch = from + 1;
    w.epoch = epoch;
    this.saveW(w);
    try {
      await withTimeout(this.setEpoch({ workloadId: w.spec.id, vip: w.vip, epoch, activeNodeId: null, reason }), this.cfg.rpcTimeoutMs, 'gateway.fence');
      this.deps.store.appendEpoch({ workloadId: w.spec.id, epoch, activeNodeId: null, revokedNodeIds: [], reason, issuedAt: this.deps.clock.now() });
      this.log.warn(Ev.EPOCH_CHANGED, { workloadId: w.spec.id, fromEpoch: from, toEpoch: epoch, activeNodeId: null, revokedNodeId: null, reason });
    } catch (err) {
      this.log.warn(Ev.FENCE_FAILED, { workloadId: w.spec.id, epoch, activeNodeId: null, reason, error: (err as Error).message });
    }
  }

  /**
   * `ngd move --to node`: zero-downtime live migration. Provision a standby on the destination,
   * pre-copy until it holds a checkpoint, then the graceful handoff path: network-lock → final
   * dump → final delta → new epoch → restore on the destination → unlock. A paused workload is
   * simply resumed on the destination.
   */
  move(wid: string, opts: { to: string }): Promise<WorkloadRecord> {
    if (!this.ready) throw new RpcError(503, 'RECONCILING', 'router is reconciling');
    const w = this.workloads.get(wid);
    if (w?.phase === WorkloadPhase.PAUSED) return this.resume(wid, { on: opts.to });
    return this.mutex.run(wid, () => this.moveLocked(wid, opts.to));
  }

  private async moveLocked(wid: string, to: string): Promise<WorkloadRecord> {
    const w = this.workloads.get(wid);
    if (!w) throw notFound(`workload ${wid}`);
    if (w.phase !== WorkloadPhase.RUNNING) throw conflict(`${wid} is ${w.phase}`);
    const h = this.holder(wid);
    if (!h || h.state !== S.ACTIVE || this.nodeStatus(h.nodeId) === NodeStatus.DEAD || this.missingActive.has(key(wid, h.nodeId)))
      throw conflict(`${wid} has no healthy ACTIVE to move right now`);
    if (h.nodeId === to) return w;
    const dest = this.nodes.get(to);
    if (!dest) throw notFound(`node ${to}`);
    if (dest.status === NodeStatus.DEAD) throw conflict(`node ${to} is DEAD`);
    const plat = this.platformOf(w);
    if (!compatible(dest, plat)) throw conflict(`node ${to} is ${describePlatform(dest.platform)}; ${wid} was started on ${describePlatform(plat)}${lacking(dest, plat)} (checkpoints do not cross platforms)`);
    const t0 = this.deps.clock.now();
    const fromNodeId = h.nodeId;
    this.log.info(Ev.WORKLOAD_MOVE_START, { workloadId: wid, fromNodeId, toNodeId: to, epoch: h.epoch });

    let target = this.reps(wid).get(to);
    if (target && target.state !== S.PASSIVE_STANDBY) throw conflict(`${to} holds ${wid} as ${target.state}`);
    if (!target) {
      const now = this.deps.clock.now();
      target = { workloadId: wid, nodeId: to, state: S.PROVISIONING, epoch: this.standbyEpoch(w), syncSeq: null, lastSyncAt: null, createdAt: now, updatedAt: now };
      this.reps(wid).set(to, target);
      this.deps.store.saveReplica(target);
      try {
        await withTimeout(this.deps.agents.provision(this.nodeRef(to), { spec: w.spec, vip: w.vip, epoch: this.standbyEpoch(w), activeNodeId: w.activeNodeId }), this.cfg.rpcTimeoutMs, 'provision');
      } catch (err) {
        this.setState(target, S.FENCED_DEAD, 'move: provision failed');
        throw new RpcError(503, 'MOVE_FAILED', `could not provision ${wid} on ${to}: ${(err as Error).message}`);
      }
      this.setState(target, S.PASSIVE_STANDBY, 'provisioned for move');
      this.log.info(Ev.REPLICA_PROVISIONED, { workloadId: wid, nodeId: to, provider: dest.provider, region: dest.region, reason: 'move' });
      await this.pushAssignments(wid); // the ACTIVE starts streaming to the destination
    }
    // Pre-copy: wait until the destination holds a checkpoint (after that, deltas are incremental
    // and the final dump is small). The final drain ships the complete state regardless.
    const deadline = this.deps.clock.now() + this.cfg.moveSyncTimeoutMs;
    for (;;) {
      const inv = await withTimeout(this.deps.agents.inventory(this.nodeRef(to)), this.cfg.rpcTimeoutMs, 'inventory').catch(() => null);
      const rep = inv?.replicas.find((r) => r.workloadId === wid);
      if (rep && rep.syncSeq !== null) {
        target.syncSeq = rep.syncSeq;
        target.lastSyncAt = rep.lastSyncAt;
        break;
      }
      if (this.deps.clock.now() >= deadline) {
        this.log.warn('move.precopy_timeout', { workloadId: wid, toNodeId: to, waitedMs: this.cfg.moveSyncTimeoutMs });
        break;
      }
      await new Promise<void>((r) => this.deps.clock.setTimeout(r, 50));
    }
    const ok = await this.handoffLocked(w, h, 'move', to);
    if (!ok) throw new RpcError(503, 'MOVE_FAILED', `handoff of ${wid} to ${to} failed; the router will converge`);
    this.log.info(Ev.WORKLOAD_MOVED, { workloadId: wid, fromNodeId, toNodeId: w.activeNodeId, requestedNodeId: to, epoch: w.epoch, totalMs: this.deps.clock.now() - t0 });
    return w;
  }

  private liveStandbys(wid: string, exclude: string): string[] {
    return [...this.reps(wid).values()]
      .filter((x) => x.nodeId !== exclude && (x.state === S.PASSIVE_STANDBY || x.state === S.PROVISIONING) && this.nodeStatus(x.nodeId) !== NodeStatus.DEAD)
      .map((x) => x.nodeId);
  }

  private addresses(ids: string[]): Record<string, string> {
    return Object.fromEntries(ids.map((id) => [id, this.nodes.get(id)?.address ?? '']));
  }

  /**
   * WireGuard public keys of the mesh, published by each node when it provisions (persisted in
   * the router DB, so a node that restarts while the router is up, or a router restart, keeps
   * them). A reinstalled node publishes its new key; peers pick it up within 30 s.
   */
  meshKeys(): Record<string, string> {
    return JSON.parse(this.deps.store.getMeta('meshKeys') ?? '{}') as Record<string, string>;
  }

  publishMeshKey(nodeId: string, publicKey: string): { changed: boolean } {
    const keys = this.meshKeys();
    if (keys[nodeId] === publicKey) return { changed: false };
    const previous = keys[nodeId];
    keys[nodeId] = publicKey;
    this.deps.store.setMeta('meshKeys', JSON.stringify(keys));
    this.log.info('mesh.key_published', { nodeId, rotated: previous !== undefined });
    return { changed: true };
  }

  snapshot(): ClusterSnapshot {
    return {
      at: this.deps.clock.now(),
      ready: this.ready,
      nodes: [...this.nodes.values()].map((n) => ({ ...n })),
      workloads: [...this.workloads.values()].map((w) => ({
        ...w,
        spec: { ...w.spec },
        replicas: [...(this.replicas.get(w.spec.id)?.values() ?? [])].map((r) => ({ ...r })),
      })),
    };
  }

  replicasOf(wid: string): ReplicaRecord[] {
    return [...(this.replicas.get(wid)?.values() ?? [])];
  }

  // ───────────────────────────── watchdog ─────────────────────────────

  private checkTimeouts() {
    const now = this.deps.clock.now();
    for (const n of this.nodes.values()) {
      if (n.status === NodeStatus.DEAD) continue;
      const silent = now - n.lastHeartbeatAt;
      if (silent > this.cfg.heartbeatTimeoutMs) {
        n.status = NodeStatus.DEAD;
        this.deps.store.saveNode(n);
        this.log.warn(Ev.HEARTBEAT_TIMEOUT, { nodeId: n.id, silentMs: silent, timeoutMs: this.cfg.heartbeatTimeoutMs });
      }
    }
  }

  /** Re-assert fences the gateway lost (e.g. gateway restart): it is fail-closed, so a missing fence = outage. */
  private async auditGateway(): Promise<string[]> {
    const reassert: string[] = [];
    let fences: FenceState[];
    try {
      fences = await withTimeout(this.deps.gateway.list(), this.cfg.rpcTimeoutMs, 'gateway.list');
    } catch {
      return reassert;
    }
    const byId = new Map(fences.map((f) => [f.workloadId, f]));
    this.gwFences = byId;
    for (const w of this.workloads.values()) {
      const f = byId.get(w.spec.id);
      if (f && f.epoch > w.epoch) {
        // Gateway is ahead (e.g. our write-ahead epoch was lost): adopt; converge will act.
        this.log.warn('router.epoch_behind_gateway', { workloadId: w.spec.id, routerEpoch: w.epoch, gatewayEpoch: f.epoch });
        w.epoch = f.epoch;
        if (w.activeNodeId && w.activeNodeId !== f.activeNodeId) w.activeNodeId = null;
        this.saveW(w);
      } else {
        // Re-assert with the epoch the running ACTIVE was actually promoted at — NOT w.epoch,
        // which may be ahead after failed (write-ahead) fence attempts and would lock it out.
        const h = w.activeNodeId ? this.reps(w.spec.id).get(w.activeNodeId) : undefined;
        if (!h || h.state !== S.ACTIVE || (f && f.epoch >= h.epoch)) continue;
        reassert.push(w.spec.id);
      }
    }
    return reassert;
  }

  /** Re-assert (in parallel) the fences the audit found missing, if still current after converge. */
  private async reassertFences(ids: string[]) {
    await Promise.all(
      ids.map((wid) =>
        this.mutex.run(wid, async () => {
          const w = this.workloads.get(wid);
          const h = w?.activeNodeId ? this.reps(wid).get(w.activeNodeId) : undefined;
          const f = this.gwFences.get(wid);
          if (!w || !h || h.state !== S.ACTIVE || (f && f.epoch >= h.epoch)) return;
          try {
            await this.setEpoch({ workloadId: wid, vip: w.vip, epoch: h.epoch, activeNodeId: h.nodeId, reason: 'audit_reassert' });
          } catch (err) {
            this.log.warn(Ev.FENCE_FAILED, { workloadId: wid, epoch: h.epoch, reason: 'audit_reassert', error: (err as Error).message });
          }
        }),
      ),
    );
  }

  private trackNodeLatency(node: ClusterNode, ms: number) {
    const win = this.nodeLat.get(node.id) ?? [];
    win.push(ms);
    if (win.length > this.cfg.latencyWindow) win.shift();
    this.nodeLat.set(node.id, win);
    node.latencyMs = Math.round(avg(win));
    if (win.length < this.cfg.latencyWindow) return;
    if (node.status === NodeStatus.ALIVE && avg(win) > this.cfg.nodeDegradedLatencyMs) {
      node.status = NodeStatus.DEGRADED;
      this.log.warn(Ev.NODE_DEGRADED, { nodeId: node.id, avgLatencyMs: node.latencyMs, thresholdMs: this.cfg.nodeDegradedLatencyMs });
    } else if (
      node.status === NodeStatus.DEGRADED &&
      Math.max(...win) <= this.cfg.nodeDegradedLatencyMs &&
      this.deps.clock.now() >= (this.quarantineUntil.get(node.id) ?? 0)
    ) {
      node.status = NodeStatus.ALIVE;
      this.log.info(Ev.NODE_HEALTHY, { nodeId: node.id, avgLatencyMs: node.latencyMs });
    }
  }

  private trackReplicaLatency(w: WorkloadRecord, r: ReplicaRecord, ms: number) {
    const k = key(w.spec.id, r.nodeId);
    const win = this.replicaLat.get(k) ?? [];
    win.push(ms);
    if (win.length > this.cfg.latencyWindow) win.shift();
    this.replicaLat.set(k, win);
    if (win.length < this.cfg.latencyWindow) return;
    const a = avg(win);
    if (a > w.spec.maxDelayMs && !this.evacuate.has(k)) {
      this.evacuate.add(k);
      this.log.warn(Ev.LATENCY_SPIKE, { workloadId: w.spec.id, nodeId: r.nodeId, avgLatencyMs: Math.round(a), maxDelayMs: w.spec.maxDelayMs, samples: [...win] });
      // Gray failures are usually host-wide: quarantine the node from placement/promotion.
      const node = this.nodes.get(r.nodeId);
      this.quarantineUntil.set(r.nodeId, this.deps.clock.now() + this.cfg.grayQuarantineMs);
      if (node && node.status === NodeStatus.ALIVE) {
        node.status = NodeStatus.DEGRADED;
        this.deps.store.saveNode(node);
        this.log.warn(Ev.NODE_DEGRADED, { nodeId: node.id, reason: 'workload latency breach', workloadId: w.spec.id, quarantineMs: this.cfg.grayQuarantineMs });
      }
    } else if (a <= w.spec.maxDelayMs && this.evacuate.has(k)) {
      this.evacuate.delete(k);
    }
  }

  // ───────────────────────────── convergence ─────────────────────────────

  private reps(wid: string): Map<string, ReplicaRecord> {
    let m = this.replicas.get(wid);
    if (!m) this.replicas.set(wid, (m = new Map()));
    return m;
  }

  private nodeRef(id: string): NodeRef {
    const n = this.nodes.get(id);
    return { id, address: n?.address ?? '' };
  }

  private nodeStatus(id: string): NodeStatus {
    return this.nodes.get(id)?.status ?? NodeStatus.DEAD;
  }

  /** The replica currently holding (or last holding) the ACTIVE role. */
  private holder(wid: string): ReplicaRecord | undefined {
    for (const r of this.reps(wid).values()) if (isHolderState(r.state)) return r;
    return undefined;
  }

  /** Promotion candidates: standbys on non-dead nodes, healthiest and freshest first. */
  private candidates(w: WorkloadRecord, excludeNodeId?: string): ReplicaRecord[] {
    const plat = this.platformOf(w);
    return [...this.reps(w.spec.id).values()]
      .filter((r) => r.state === S.PASSIVE_STANDBY && r.nodeId !== excludeNodeId && this.nodeStatus(r.nodeId) !== NodeStatus.DEAD && compatible(this.nodes.get(r.nodeId)!, plat))
      .sort((a, b) => {
        const da = this.nodeStatus(a.nodeId) === NodeStatus.DEGRADED ? 1 : 0;
        const db = this.nodeStatus(b.nodeId) === NodeStatus.DEGRADED ? 1 : 0;
        if (da !== db) return da - db;
        return (b.syncSeq ?? -1) - (a.syncSeq ?? -1) || (b.lastSyncAt ?? -1) - (a.lastSyncAt ?? -1) || a.nodeId.localeCompare(b.nodeId);
      });
  }

  private async converge(wid: string): Promise<void> {
    const w = this.workloads.get(wid);
    if (!w || this.stopped) return;

    // A paused workload has no replica anywhere (0 CPU / 0 RAM): nothing to heal or fail over.
    // PAUSING only exists inside pause(), which holds this workload's mutex.
    if (w.phase === WorkloadPhase.PAUSED || w.phase === WorkloadPhase.PAUSING) {
      if (w.phase === WorkloadPhase.PAUSED) for (const r of [...this.reps(wid).values()]) this.setState(r, S.FENCED_DEAD, 'workload paused');
      return;
    }

    // Standbys on dead nodes are simply gone (they never had egress).
    for (const r of [...this.reps(wid).values()]) {
      if (!isHolderState(r.state) && this.nodeStatus(r.nodeId) === NodeStatus.DEAD) this.setState(r, S.FENCED_DEAD, 'node dead');
    }

    // Crash loop: nothing runs. Revoke the (already self-fenced) holder at the gateway, keep the
    // standbys and their pre-crash checkpoint, and wait for an operator `release`.
    if (w.phase === WorkloadPhase.QUARANTINED) {
      const h = this.holder(wid);
      if (h) {
        this.setState(h, S.FENCED_DEAD, 'quarantined');
        this.missingActive.delete(key(wid, h.nodeId));
        this.evacuate.delete(key(wid, h.nodeId));
        w.activeNodeId = null;
        this.saveW(w);
        this.deps.agents.fence(this.nodeRef(h.nodeId), { workloadId: wid, epoch: w.epoch + 1 }).catch(() => {});
        await this.relock(w, 'quarantined');
        void this.pushAssignments(wid);
      }
      return;
    }

    const h = this.holder(wid);
    if (h) {
      const k = key(wid, h.nodeId);
      const dead = this.nodeStatus(h.nodeId) === NodeStatus.DEAD;
      const reason = dead ? 'heartbeat_timeout' : this.missingActive.has(k) ? 'replica_missing' : 'stuck_' + h.state.toLowerCase();
      if (h.state === S.RESUMING) {
        // Outcome of a resume RPC was unknown. Wait for the target to report; if it died or lost
        // the replica, the snapshot may already have produced output, so it is never reused.
        if (dead || this.missingActive.has(k)) {
          if (w.phase === WorkloadPhase.RESUMING) {
            this.log.warn(Ev.RESUME_FAILED, { workloadId: wid, nodeId: h.nodeId, epoch: h.epoch, reason, snapshotConsumed: true });
            w.phase = WorkloadPhase.RUNNING;
            w.snapshot = null;
            this.saveW(w);
          }
          this.log.warn(Ev.FAILOVER_START, { workloadId: wid, fromNodeId: h.nodeId, epoch: w.epoch, reason });
          await this.failoverLocked(w, h, reason);
        }
      } else if (dead || this.missingActive.has(k) || h.state !== S.ACTIVE) {
        this.log.warn(Ev.FAILOVER_START, { workloadId: wid, fromNodeId: h.nodeId, epoch: w.epoch, reason });
        await this.failoverLocked(w, h, reason);
      } else if (this.lockedOut(h)) {
        // A newer fence (e.g. an aborted pause's network-lock) shuts this ACTIVE out of the gateway.
        if (this.candidates(w, h.nodeId).length > 0) await this.failoverLocked(w, h, 'locked_out');
        else await this.refenceInPlace(w, h, 'locked_out');
      } else if (this.evacuate.has(k) && this.candidates(w, h.nodeId).length > 0) {
        await this.handoffLocked(w, h, 'gray_failure');
      }
    }

    await this.heal(w);

    if (!this.holder(wid) && this.candidates(w).length > 0) {
      await this.failoverLocked(w, null, w.everActive ? 'no_active' : 'initial_start');
    }
  }

  /**
   * Unprotected-output lease handed to agents: well inside heartbeatTimeoutMs, so an N=1 ACTIVE on a
   * node the router stopped hearing has already stopped releasing when the node is declared DEAD.
   */
  get leaseMs(): number {
    return Math.floor(this.cfg.heartbeatTimeoutMs * 0.6);
  }

  /**
   * The CPU features a process cold-started on `nodeId` may use: those every registered node of
   * its architecture shares (spec.cpu 'native': no limit). Only sent when no checkpoint exists to
   * resume, i.e. for a cold start; agents ignore it on a restore.
   */
  private cpuBaseline(w: WorkloadRecord, nodeId: string): string | undefined {
    if (w.spec.cpu === 'native') return undefined;
    const own = this.nodes.get(nodeId)?.platform;
    const arch = platformArch(own);
    if (!arch || !own?.includes('|')) return undefined;
    return poolBaseline([...this.nodes.values()].map((n) => n.platform), arch);
  }

  /**
   * The platform a workload's state is bound to: that of its holder, else of any live replica
   * (they were all placed compatibly), else of its snapshot. Null = unbound (no state anywhere,
   * or platforms unknown): any node will do.
   */
  private platformOf(w: WorkloadRecord): string | undefined {
    if (w.phase === WorkloadPhase.PAUSED) return w.snapshot?.platform;
    const reps = [...this.reps(w.spec.id).values()].filter((r) => isLive(r.state));
    const h = this.holder(w.spec.id);
    const live = h ? [h, ...reps] : reps;
    if (live.length === 0) return undefined;
    // The process needs the CPU features of the node it was started on, wherever it runs now
    // (it may have failed over to a node with more features: it can still go back).
    if (w.platform) return w.platform;
    for (const r of live) {
      const p = this.nodes.get(r.nodeId)?.platform;
      if (p) return p;
    }
    return undefined;
  }

  private async failoverLocked(w: WorkloadRecord, oldHolder: ReplicaRecord | null, reason: string): Promise<boolean> {
    const cands = this.candidates(w, oldHolder?.nodeId);
    if (cands.length === 0) {
      this.log.warn('failover.no_candidate', { workloadId: w.spec.id, reason });
      return false;
    }
    return this.promoteWithFence(w, cands, oldHolder, reason);
  }

  /**
   * The epoch standbys must accept deltas from: the current holder's. Not `w.epoch`, which can
   * be ahead after write-ahead epochs that were burned by failed fences (e.g. an aborted pause);
   * standbys at that epoch would reject the legitimate ACTIVE's pages as stale.
   */
  private standbyEpoch(w: WorkloadRecord): number {
    return this.holder(w.spec.id)?.epoch ?? w.epoch;
  }

  /** True if the gateway (as of the last audit) admits a newer epoch than the one this ACTIVE runs at. */
  private lockedOut(h: ReplicaRecord): boolean {
    const f = this.gwFences.get(h.workloadId);
    return !!f && f.epoch > h.epoch;
  }

  /** Graceful path: drain the current ACTIVE into the freshest standby (or `targetId`) with a 0 state gap, then fence + promote. */
  private async handoffLocked(w: WorkloadRecord, active: ReplicaRecord, reason: string, targetId?: string): Promise<boolean> {
    const cands = this.candidates(w, active.nodeId);
    const target = cands.find((c) => c.nodeId === targetId) ?? cands[0];
    if (!target) return false;
    this.log.info(Ev.HANDOFF_START, { workloadId: w.spec.id, fromNodeId: active.nodeId, toNodeId: target.nodeId, reason });
    this.setState(active, S.DRAINING, reason);
    try {
      const res = await withTimeout(
        this.deps.agents.drain(this.nodeRef(active.nodeId), { workloadId: w.spec.id, targetNodeId: target.nodeId }),
        this.cfg.rpcTimeoutMs,
        'drain',
      );
      this.log.info(Ev.HANDOFF_DRAINED, { workloadId: w.spec.id, fromNodeId: active.nodeId, toNodeId: target.nodeId, finalSeq: res.seq, bytes: res.bytes, durationMs: res.durationMs, acked: res.acked });
      if (res.acked) {
        target.syncSeq = res.seq;
        target.lastSyncAt = this.deps.clock.now();
      }
    } catch (err) {
      // Proceed anyway: fencing makes a hard failover safe; we only lose the 0-gap guarantee.
      this.log.warn(Ev.HANDOFF_FAILED, { workloadId: w.spec.id, fromNodeId: active.nodeId, error: (err as Error).message });
    }
    const ordered = [target, ...cands.filter((c) => c !== target)];
    return this.promoteWithFence(w, ordered, active, reason);
  }

  /**
   * The only code path that grants ACTIVE. For each candidate:
   *   persist epoch+1 → gateway fence (revokes everyone else) → PROMOTE.
   * If the gateway cannot confirm the fence, nothing is promoted.
   */
  private async promoteWithFence(w: WorkloadRecord, cands: ReplicaRecord[], oldHolder: ReplicaRecord | null, reason: string): Promise<boolean> {
    const wid = w.spec.id;
    let revoke = oldHolder;
    // Live standbys holding a checkpoint (candidates come freshest first, so they are tried first).
    const stateful = cands.some((x) => x.syncSeq !== null);
    for (const c of cands) {
      if (this.stopped) return false;
      // Falling through to a standby with NO checkpoint means a cold start (state lost). While a
      // standby that holds state is still alive and only failed transiently, retry it next tick
      // instead; give up on it after a corrupt image or STATEFUL_PROMOTE_ATTEMPTS failures.
      const failures = this.statefulPromoteFailures.get(wid) ?? 0;
      if (c.syncSeq === null && w.everActive && stateful && failures > 0 && failures < STATEFUL_PROMOTE_ATTEMPTS) {
        this.log.warn('failover.retry_stateful', { workloadId: wid, attempts: failures, skipped: c.nodeId, note: 'a standby with a checkpoint failed to promote; retrying it before any cold start' });
        return false;
      }
      const from = w.epoch;
      const epoch = from + 1;
      w.epoch = epoch;
      this.saveW(w); // write-ahead: never reuse an epoch, even across router crashes

      try {
        await withTimeout(this.setEpoch({ workloadId: wid, vip: w.vip, epoch, activeNodeId: c.nodeId, reason }), this.cfg.rpcTimeoutMs, 'gateway.fence');
      } catch (err) {
        this.log.error(Ev.FENCE_FAILED, { workloadId: wid, epoch, activeNodeId: c.nodeId, reason, error: (err as Error).message });
        if (err instanceof RpcError && err.code === 'CONFLICT') {
          const gs = await this.deps.gateway.state(wid).catch(() => null);
          if (gs && gs.epoch > w.epoch) {
            w.epoch = gs.epoch;
            this.saveW(w);
          }
        }
        return false; // no confirmed fence → no promotion. Retried next tick.
      }
      if (this.stopped) return false;

      w.activeNodeId = null;
      this.saveW(w);
      this.deps.store.appendEpoch({ workloadId: wid, epoch, activeNodeId: c.nodeId, revokedNodeIds: revoke ? [revoke.nodeId] : [], reason, issuedAt: this.deps.clock.now() });
      this.log.warn(Ev.EPOCH_CHANGED, { workloadId: wid, fromEpoch: from, toEpoch: epoch, activeNodeId: c.nodeId, revokedNodeId: revoke?.nodeId ?? null, reason });

      if (revoke) {
        const revoked = revoke;
        this.setState(revoked, S.FENCED_DEAD, `fenced at epoch ${epoch}`);
        this.evacuate.delete(key(wid, revoked.nodeId));
        this.missingActive.delete(key(wid, revoked.nodeId));
        this.replicaLat.delete(key(wid, revoked.nodeId));
        // Best effort: tell the old holder to self-fence. Safety does NOT depend on this.
        this.deps.agents.fence(this.nodeRef(revoked.nodeId), { workloadId: wid, epoch }).catch(() => {});
      }

      c.epoch = epoch;
      this.setState(c, S.PROMOTING, reason);
      // The new ACTIVE learns its in-sync set up front so it never releases unprotected output.
      const standbys = [...this.reps(wid).values()]
        .filter((x) => x !== c && (x.state === S.PASSIVE_STANDBY || x.state === S.PROVISIONING) && this.nodeStatus(x.nodeId) !== NodeStatus.DEAD)
        .map((x) => x.nodeId);
      let result;
      try {
        result = await withTimeout(
          this.deps.agents.promote(this.nodeRef(c.nodeId), {
            workloadId: wid,
            epoch,
            standbys,
            peerAddresses: Object.fromEntries(standbys.map((id) => [id, this.nodes.get(id)?.address ?? ''])),
            redundancy: w.spec.redundancy,
            cpuBaseline: this.cpuBaseline(w, c.nodeId),
          }),
          this.cfg.rpcTimeoutMs,
          'promote',
        );
      } catch (err) {
        this.log.error(Ev.PROMOTE_FAILED, { workloadId: wid, epoch, nodeId: c.nodeId, error: (err as Error).message });
        // It may have partially promoted (response lost). The next fence (epoch+1) revokes it at the
        // gateway, and the agent self-fences when it sees a 'standby' assignment. Keep it as a candidate.
        if (this.reps(wid).get(c.nodeId) === c) this.setState(c, S.PASSIVE_STANDBY, 'promote failed');
        if (c.syncSeq !== null) {
          const corrupt = err instanceof RpcError && err.code === 'IMAGE_CORRUPT';
          this.statefulPromoteFailures.set(wid, corrupt ? STATEFUL_PROMOTE_ATTEMPTS : (this.statefulPromoteFailures.get(wid) ?? 0) + 1);
        }
        revoke = null;
        continue;
      }
      if (this.stopped) return false;
      if (w.everActive && result.coldStart) this.log.warn(Ev.WORKLOAD_STATE_LOST, { workloadId: wid, nodeId: c.nodeId, reason: 'promoted standby had no synced checkpoint (cold start)' });
      this.setState(c, S.ACTIVE, reason);
      this.statefulPromoteFailures.delete(wid);
      w.activeNodeId = c.nodeId;
      w.everActive = true;
      // A fresh process binds the workload to the CPU features it was started with (the pool
      // baseline, or its node's); a restored one keeps the binding it had.
      if (result.coldStart || !w.platform) w.platform = (result.coldStart ? result.platform : undefined) ?? this.nodes.get(c.nodeId)?.platform;
      this.saveW(w);
      this.log.info(Ev.REPLICA_PROMOTED, { workloadId: wid, nodeId: c.nodeId, epoch, fromSyncSeq: c.syncSeq, reason });
      void this.pushAssignments(wid);
      return true;
    }
    return false;
  }

  private async heal(w: WorkloadRecord): Promise<void> {
    const wid = w.spec.id;
    // A holder its agent no longer runs doesn't count toward N (lets N=1 workloads get a replacement).
    const live = () =>
      [...this.reps(wid).values()].filter((r) => isLive(r.state) && this.nodeStatus(r.nodeId) !== NodeStatus.DEAD && !this.missingActive.has(key(wid, r.nodeId)));
    let changed = false;
    while (live().length < w.spec.redundancy && !this.stopped) {
      const now0 = this.deps.clock.now();
      const plat = this.platformOf(w);
      // A node that has missed heartbeats is not given new standbys: if it is dying, provisioning
      // it costs a whole RPC timeout (stalling this watchdog pass, and failover with it).
      const quiet = this.cfg.heartbeatTimeoutMs / 2;
      const eligible = [...this.nodes.values()].filter(
        (n) => (this.evictedUntil.get(key(wid, n.id)) ?? 0) <= now0 && compatible(n, plat) && now0 - n.lastHeartbeatAt <= quiet,
      );
      const node = pickNode(eligible, [...this.reps(wid).values()], (id) => this.nodes.get(id), (id) => this.load(id));
      if (!node) {
        const have = live().length;
        if (this.insufficientLogged.get(wid) !== have) {
          this.insufficientLogged.set(wid, have);
          this.log.warn(Ev.PLACEMENT_INSUFFICIENT, { workloadId: wid, want: w.spec.redundancy, have });
        }
        break;
      }
      this.insufficientLogged.delete(wid);
      const now = this.deps.clock.now();
      const r: ReplicaRecord = { workloadId: wid, nodeId: node.id, state: S.PROVISIONING, epoch: this.standbyEpoch(w), syncSeq: null, lastSyncAt: null, createdAt: now, updatedAt: now };
      this.reps(wid).set(node.id, r);
      this.deps.store.saveReplica(r);
      try {
        await withTimeout(
          this.deps.agents.provision(this.nodeRef(node.id), { spec: w.spec, vip: w.vip, epoch: this.standbyEpoch(w), activeNodeId: w.activeNodeId }),
          this.cfg.rpcTimeoutMs,
          'provision',
        );
        this.setState(r, S.PASSIVE_STANDBY, 'provisioned');
        this.log.info(Ev.REPLICA_PROVISIONED, { workloadId: wid, nodeId: node.id, provider: node.provider, region: node.region });
        changed = true;
      } catch (err) {
        this.log.warn('replica.provision_failed', { workloadId: wid, nodeId: node.id, error: (err as Error).message });
        this.setState(r, S.FENCED_DEAD, 'provision failed');
        // Not that node again right away: if it is dying, every retry costs another RPC timeout.
        this.evictedUntil.set(key(wid, node.id), this.deps.clock.now() + this.cfg.evictCooldownMs);
        break;
      }
    }
    // Slider moved down: retire surplus standbys (worst first).
    let surplus = live().length - w.spec.redundancy;
    if (surplus > 0) {
      const standbys = this.candidates(w).reverse();
      for (const r of standbys) {
        if (surplus-- <= 0) break;
        this.setState(r, S.FENCED_DEAD, 'redundancy reduced');
        changed = true;
      }
    }
    if (changed) await this.pushAssignments(wid);
  }

  private load(nodeId: string): number {
    let n = 0;
    for (const m of this.replicas.values()) if (m.has(nodeId)) n++;
    return n;
  }

  private assignmentsFor(nodeId: string, reported: Set<string> = new Set()): Assignment[] {
    const out: Assignment[] = [];
    const wids = new Set([...reported]);
    for (const [wid, m] of this.replicas) if (m.has(nodeId)) wids.add(wid);
    for (const wid of wids) {
      const w = this.workloads.get(wid);
      const r = this.replicas.get(wid)?.get(nodeId);
      if (!w || !r) {
        out.push({ workloadId: wid, role: 'remove', epoch: w?.epoch ?? Number.MAX_SAFE_INTEGER, activeNodeId: w?.activeNodeId ?? null, standbys: [] });
        continue;
      }
      const standbys = [...this.reps(wid).values()].filter((x) => x.state === S.PASSIVE_STANDBY || x.state === S.PROVISIONING).map((x) => x.nodeId);
      if (isHolderState(r.state)) {
        const peerAddresses = Object.fromEntries(standbys.map((id) => [id, this.nodes.get(id)?.address ?? '']));
        out.push({ workloadId: wid, role: 'active', epoch: r.epoch, activeNodeId: nodeId, standbys, peerAddresses, redundancy: w.spec.redundancy });
      } else {
        out.push({ workloadId: wid, role: 'standby', epoch: this.standbyEpoch(w), activeNodeId: w.activeNodeId, standbys, redundancy: w.spec.redundancy });
      }
    }
    return out;
  }

  private async pushAssignments(wid: string): Promise<void> {
    const targets = [...this.reps(wid).values()].filter((r) => this.nodeStatus(r.nodeId) !== NodeStatus.DEAD).map((r) => r.nodeId);
    await Promise.all(targets.map((id) => this.deps.agents.assign(this.nodeRef(id), this.assignmentsFor(id)).catch(() => {})));
  }

  private setState(r: ReplicaRecord, to: ReplicaState, why: string) {
    const from = r.state;
    if (from === to) return;
    assertTransition(from, to, `${r.workloadId}@${r.nodeId}: ${why}`);
    r.state = to;
    r.updatedAt = this.deps.clock.now();
    if (to === S.ACTIVE) this.missingActive.delete(key(r.workloadId, r.nodeId));
    if (to === S.FENCED_DEAD) {
      this.missingActive.delete(key(r.workloadId, r.nodeId));
      this.reps(r.workloadId).delete(r.nodeId);
      this.deps.store.deleteReplica(r.workloadId, r.nodeId);
    } else {
      this.deps.store.saveReplica(r);
    }
    this.log.info(Ev.REPLICA_STATE, { workloadId: r.workloadId, nodeId: r.nodeId, from, to, why });
  }

  private saveW(w: WorkloadRecord) {
    this.deps.store.saveWorkload(w);
  }

  // ───────────────────────────── startup reconciliation ─────────────────────────────

  /**
   * Inventory reconciliation handshake. Runs before the watchdog acts on
   * anything: rebuilds the replica map from what agents actually run, adopts the
   * highest epoch seen anywhere (DB, gateway, agents), and fences stale ACTIVEs.
   * Unreachable nodes keep their DB view and get a full heartbeat-timeout grace.
   */
  async reconcile(): Promise<void> {
    this.ready = false;
    const { store, clock, agents, gateway } = this.deps;
    this.log.info(Ev.RECONCILE_START, {});
    this.nodes.clear();
    this.workloads.clear();
    this.replicas.clear();
    for (const n of store.loadNodes()) this.nodes.set(n.id, n);
    for (const w of store.loadWorkloads()) {
      w.phase ??= WorkloadPhase.RUNNING;
      w.snapshot ??= null;
      w.pendingSnapshotKey ??= null;
      this.workloads.set(w.spec.id, w);
    }
    for (const r of store.loadReplicas()) this.reps(r.workloadId).set(r.nodeId, r);

    let gw: FenceState[] = [];
    let gatewayReachable = true;
    try {
      gw = await withTimeout(gateway.list(), this.cfg.rpcTimeoutMs, 'gateway.list');
    } catch (err) {
      gatewayReachable = false;
      this.log.warn('router.reconcile.gateway_unreachable', { error: (err as Error).message });
    }
    const gwById = new Map(gw.map((f) => [f.workloadId, f]));

    const now = clock.now();
    const inventories = new Map<string, AgentInventory>();
    await Promise.all(
      [...this.nodes.values()].map(async (n) => {
        n.lastHeartbeatAt = now; // grace window starts at router boot
        try {
          inventories.set(n.id, await withTimeout(agents.inventory({ id: n.id, address: n.address }), this.cfg.rpcTimeoutMs, 'inventory'));
          if (n.status === NodeStatus.DEAD) n.status = NodeStatus.ALIVE;
        } catch {
          /* unreachable: keep DB view; watchdog decides after the grace window */
        }
        store.saveNode(n);
      }),
    );

    // Adopt workloads the DB doesn't know about (DB loss) from agent inventories.
    const adopted = new Set<string>();
    for (const inv of inventories.values()) {
      for (const rep of inv.replicas) {
        if (this.workloads.has(rep.workloadId)) continue;
        const w: WorkloadRecord = { spec: rep.spec, vip: rep.vip, epoch: 0, activeNodeId: null, everActive: true, createdAt: now, phase: WorkloadPhase.RUNNING, snapshot: null, pendingSnapshotKey: null };
        this.workloads.set(rep.workloadId, w);
        adopted.add(rep.workloadId);
        this.log.warn('router.reconcile.adopted', { workloadId: rep.workloadId, fromNodeId: inv.nodeId });
      }
    }

    for (const w of this.workloads.values()) {
      const wid = w.spec.id;
      const gf = gwById.get(wid);
      let E = Math.max(w.epoch, gf?.epoch ?? 0);
      for (const inv of inventories.values()) for (const rep of inv.replicas) if (rep.workloadId === wid) E = Math.max(E, rep.epoch);
      w.epoch = E;
      w.activeNodeId = null;
      const reps = this.reps(wid);

      // A pause interrupted by the router crash: it completed iff the snapshot is durable.
      if (w.phase === WorkloadPhase.PAUSING) {
        const stored = w.pendingSnapshotKey ? await this.readSnapshot(w.pendingSnapshotKey) : null;
        if (stored && w.pendingSnapshotKey) {
          w.snapshot = { key: w.pendingSnapshotKey, ...stored, epoch: E, seq: null, takenAt: now, fromNodeId: null, pauseMs: null };
          w.phase = WorkloadPhase.PAUSED;
        } else w.phase = WorkloadPhase.RUNNING; // stale replicas are fenced below; standbys take over
        w.pendingSnapshotKey = null;
        this.log.warn('router.reconcile.pause_resolved', { workloadId: wid, outcome: w.phase });
      }
      // A resume interrupted by the router crash. If the gateway still holds the network-lock,
      // no node was ever admitted, so the snapshot is untouched and the workload stays PAUSED.
      if (w.phase === WorkloadPhase.RESUMING && gf && gf.activeNodeId === null) {
        w.phase = WorkloadPhase.PAUSED;
        this.log.warn('router.reconcile.resume_resolved', { workloadId: wid, outcome: w.phase });
      }
      const paused = w.phase === WorkloadPhase.PAUSED;
      const fenceStale = (nodeId: string, state: string, epoch: number) => {
        this.log.warn(Ev.RECONCILE_FENCED_STALE, { workloadId: wid, nodeId, state, epoch, currentEpoch: E });
        agents.fence(this.nodeRef(nodeId), { workloadId: wid, epoch: E }).catch(() => {});
        reps.delete(nodeId);
        store.deleteReplica(wid, nodeId);
      };
      const isLegitActive = (nodeId: string, epoch: number) =>
        epoch === E && (gf ? gf.epoch === E && gf.activeNodeId === nodeId : !gatewayReachable || E === 0);

      for (const n of this.nodes.values()) {
        const existing = reps.get(n.id);
        const inv = inventories.get(n.id);
        if (!inv) {
          // Unreachable: trust DB only if consistent with the authoritative epoch.
          if (existing && (paused || isHolderState(existing.state))) {
            if (!paused && existing.state === S.ACTIVE && isLegitActive(n.id, existing.epoch)) w.activeNodeId = n.id;
            else if (!paused && existing.state === S.RESUMING && isLegitActive(n.id, existing.epoch)) {
              /* keep: converge waits for the target's report, or fails over if it never comes */
            } else {
              reps.delete(n.id);
              store.deleteReplica(wid, n.id);
            }
          }
          continue;
        }
        const rep = inv.replicas.find((r) => r.workloadId === wid);
        if (!rep) {
          if (existing) {
            reps.delete(n.id);
            store.deleteReplica(wid, n.id);
          }
          continue;
        }
        const base = { workloadId: wid, nodeId: n.id, syncSeq: rep.syncSeq, lastSyncAt: rep.lastSyncAt, createdAt: existing?.createdAt ?? now, updatedAt: now };
        if (paused) {
          fenceStale(n.id, rep.state, rep.epoch); // nothing may run while the snapshot is the only copy
        } else if (rep.state === S.ACTIVE || rep.state === S.PROMOTING || rep.state === S.RESUMING) {
          if (isLegitActive(n.id, rep.epoch) && !w.activeNodeId) {
            const resuming = rep.state === S.RESUMING;
            reps.set(n.id, { ...base, state: resuming ? S.RESUMING : S.ACTIVE, epoch: E });
            if (!resuming) {
              w.activeNodeId = n.id;
              if (w.phase === WorkloadPhase.RESUMING) {
                w.phase = WorkloadPhase.RUNNING;
                w.snapshot = null;
              }
            }
          } else fenceStale(n.id, rep.state, rep.epoch);
        } else if ((rep.state === S.PASSIVE_STANDBY || rep.state === S.PROVISIONING) && (existing || adopted.has(wid))) {
          reps.set(n.id, { ...base, state: S.PASSIVE_STANDBY, epoch: rep.epoch });
        } else {
          // Includes standbys the router evicted/removed: the ACTIVE may have released output
          // without them, so their image can be stale. Never resurrect them.
          fenceStale(n.id, rep.state, rep.epoch);
        }
      }
      if (w.phase === WorkloadPhase.RESUMING && ![...reps.values()].some((r) => r.state === S.RESUMING || r.state === S.ACTIVE)) {
        // The admitted target no longer has it: it may have produced output, so never reuse the snapshot.
        this.log.warn(Ev.RESUME_FAILED, { workloadId: wid, reason: 'target lost during router restart', snapshotConsumed: true });
        w.phase = WorkloadPhase.RUNNING;
        w.snapshot = null;
      }
      for (const r of reps.values()) store.saveReplica(r);
      if (w.activeNodeId) w.everActive = true;
      this.saveW(w);
    }

    this.ready = true;
    this.log.info(Ev.RECONCILE_DONE, {
      workloads: this.workloads.size,
      nodesReachable: inventories.size,
      nodesUnreachable: this.nodes.size - inventories.size,
      gatewayReachable,
      active: Object.fromEntries([...this.workloads.values()].map((w) => [w.spec.id, { epoch: w.epoch, activeNodeId: w.activeNodeId }])),
    });
  }
}

/** Failed promotions of checkpoint-holding standbys tolerated before a cold start (state loss) is allowed. */
const STATEFUL_PROMOTE_ATTEMPTS = 3;

/** May node `n` restore state taken on `platform`? (shared/platform.ts: same arch, feature superset.) */
function compatible(n: ClusterNode, platform: string | undefined): boolean {
  return platformCompatible(n.platform, platform);
}

function lacking(n: ClusterNode, platform: string | undefined): string {
  const m = missingFeatures(n.platform, platform);
  return m.length ? `, lacking ${m.join(', ')}` : '';
}
