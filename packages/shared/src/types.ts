// Core domain types shared by router, agent, gateway and simulator.
// Enums are expressed as `as const` objects so the code runs under Node's
// native TypeScript type-stripping (no `enum` emit required).

export const ReplicaState = {
  PROVISIONING: 'PROVISIONING',
  PASSIVE_STANDBY: 'PASSIVE_STANDBY',
  PROMOTING: 'PROMOTING',
  ACTIVE: 'ACTIVE',
  DRAINING: 'DRAINING',
  /** Network locked at every gateway; final `criu dump --tcp-established` being written to object storage. */
  PAUSING: 'PAUSING',
  /** Image durably stored; process tree killed (0 CPU / 0 RAM). Transient on the replica, terminal for its host. */
  PAUSED: 'PAUSED',
  /** Target host is hydrating the snapshot and running `criu restore`; egress still locked. */
  RESUMING: 'RESUMING',
  FENCED_DEAD: 'FENCED_DEAD',
} as const;
export type ReplicaState = (typeof ReplicaState)[keyof typeof ReplicaState];

/** Workload-level lifecycle (orthogonal to the per-replica states). */
export const WorkloadPhase = {
  RUNNING: 'RUNNING',
  PAUSING: 'PAUSING',
  /** No replica exists anywhere; the only copy of the workload is its snapshot in object storage. */
  PAUSED: 'PAUSED',
  RESUMING: 'RESUMING',
  /**
   * Crash loop: the process died on its own too often (crash budget exhausted). Nothing is
   * promoted or restarted; the gateway stays locked and the standbys keep the last committed
   * (pre-crash) checkpoint for debugging. Leaves only via `POST /workloads/:id/release`.
   */
  QUARANTINED: 'QUARANTINED',
} as const;
export type WorkloadPhase = (typeof WorkloadPhase)[keyof typeof WorkloadPhase];

export const NodeStatus = {
  ALIVE: 'ALIVE',
  /** Responding, but latency is above threshold (gray failure). Not eligible for placement/promotion. */
  DEGRADED: 'DEGRADED',
  /** Missed heartbeats beyond the timeout. Its ACTIVE replicas are fenced and failed over. */
  DEAD: 'DEAD',
} as const;
export type NodeStatus = (typeof NodeStatus)[keyof typeof NodeStatus];

export interface ClusterNode {
  id: string;
  provider: string; // e.g. "hetzner", "ovh"
  region: string; // e.g. "nbg1", "hel1", "gra"
  address: string; // agent RPC base URL (or sim:// id)
  /**
   * Checkpoint compatibility class, e.g. "x64" or "arm64/graviton3". A checkpoint (machine code,
   * registers, memory layout, CPU features) restores only on a node of the same class.
   * Undefined = unknown (treated as compatible with everything).
   */
  platform?: string;
  status: NodeStatus;
  lastHeartbeatAt: number;
  /** Rolling mean of node-level probe latency (ms). */
  latencyMs: number | null;
  registeredAt: number;
}

export interface WorkloadSpec {
  id: string;
  name: string;
  /** Command line of the unmodified user process (e.g. ["node", "worker.js"]). */
  command: string[];
  env?: Record<string, string>;
  /** Invincibility slider N: 1 ACTIVE + (N-1) PASSIVE_STANDBY replicas. */
  redundancy: number;
  /** Gray-failure threshold: rolling execution latency above this triggers proactive failover. */
  maxDelayMs: number;
  /**
   * CPU features a new process may use. 'pool' (default): only those every node of the cluster
   * shares, so its checkpoints restore on any of them (shared/platform.ts). 'native': all of the
   * first node's, at the price of only moving to nodes that have them all.
   */
  cpu?: 'pool' | 'native';
  // There is deliberately no output-commit toggle: every workload runs with strict T0 -> T1
  // egress holding (packets leave only once the checkpoint that produced them is acknowledged
  // by every in-sync standby).
}

/** A paused workload's durable image in object storage. */
export interface SnapshotRef {
  key: string;
  sha256: string;
  bytes: number;
  /** Fencing epoch of the pause (the gateway lock). */
  epoch: number;
  /** Checkpoint sequence captured (null when recovered by a restarted router). */
  seq: number | null;
  takenAt: number;
  fromNodeId: string | null;
  /** Platform of the node that took it: it can only be resumed on the same platform. */
  platform?: string;
  /** Wall time from network-lock to durable upload. */
  pauseMs: number | null;
}

export interface WorkloadRecord {
  spec: WorkloadSpec;
  /** Persistent virtual private IP inside the WireGuard mesh, 10.99.x.y. */
  vip: string;
  /** Current fencing epoch. Monotonic; persisted BEFORE the gateway is asked to fence. */
  epoch: number;
  activeNodeId: string | null;
  /** True once any replica has ever executed (used to detect state loss on cold restarts). */
  everActive: boolean;
  createdAt: number;
  phase: WorkloadPhase;
  /** Set while PAUSED: the only copy of the workload. Consumed (cleared) by a resume. */
  snapshot: SnapshotRef | null;
  /** Write-ahead object key of an in-flight pause (lets a restarted router finish or abort it). */
  pendingSnapshotKey: string | null;
  /** Recent process exits of the ACTIVE (router clock), the crash budget's window. */
  crashes?: Array<{ at: number; epoch: number; nodeId: string }>;
  /**
   * Platform (shared/platform.ts) of the node the process was started on. Its state may only be
   * restored on nodes whose platform is compatible with it (same arch, superset of ISA features).
   */
  platform?: string;
  /** Set while QUARANTINED. */
  quarantine?: { at: number; reason: string; lastNodeId: string } | null;
}

export interface ReplicaRecord {
  workloadId: string;
  nodeId: string;
  state: ReplicaState;
  /** For ACTIVE/PROMOTING: the epoch it was promoted at. For standbys: latest epoch it has seen. */
  epoch: number;
  /** Sequence number of the latest checkpoint delta applied (standby) / produced (active). */
  syncSeq: number | null;
  lastSyncAt: number | null;
  createdAt: number;
  updatedAt: number;
}

export interface FencingEpoch {
  workloadId: string;
  epoch: number;
  /** null = network-locked (pause): no node may emit traffic for the workload. */
  activeNodeId: string | null;
  revokedNodeIds: string[];
  reason: string;
  issuedAt: number;
}

export interface ReplicaReport {
  workloadId: string;
  state: ReplicaState;
  epoch: number;
  syncSeq: number | null;
  lastSyncAt: number | null;
  /** Rolling execution/response latency of the user process (ACTIVE only). */
  latencyMs: number | null;
  spec: WorkloadSpec;
  vip: string;
}

export interface TelemetryHeartbeat {
  nodeId: string;
  provider: string;
  region: string;
  address: string;
  sentAt: number;
  /** Node-level probe latency (ms) — scheduler/event-loop lag, disk/network probe, etc. */
  nodeLatencyMs: number;
  /** See ClusterNode.platform. */
  platform?: string;
  replicas: ReplicaReport[];
  /** ACTIVE workload processes that exited on their own since the last delivered heartbeat. */
  exits?: ProcessExitReport[];
}

export interface ProcessExitReport {
  workloadId: string;
  /** Epoch of the ACTIVE whose process died. */
  epoch: number;
  /** Agent clock. */
  at: number;
}

export type AssignmentRole = 'active' | 'standby' | 'remove';

/** Desired state the router pushes to an agent for one workload. */
export interface Assignment {
  workloadId: string;
  role: AssignmentRole;
  epoch: number;
  activeNodeId: string | null;
  /** Standby node ids the ACTIVE replica must stream dirty pages to. */
  standbys: string[];
  /** Agent RPC addresses of the standbys (for the page stream). */
  peerAddresses?: Record<string, string>;
  /** Current redundancy target N (the slider). */
  redundancy?: number;
}

export interface HeartbeatResponse {
  /** While the router is reconciling after a restart, agents must not act on assignments. */
  reconciling: boolean;
  assignments: Assignment[];
  /**
   * Router lease for unprotected output. An ACTIVE with no standby (N=1) may release output only
   * until `sentAt + leaseMs` of the last heartbeat the router answered (and whose assignments the
   * agent applied). The router sets it below its dead-node timeout, so a node it can no longer
   * hear stops emitting before anything is cold-started elsewhere.
   */
  leaseMs?: number;
}

export interface AgentInventory {
  nodeId: string;
  replicas: ReplicaReport[];
}

export interface FenceState {
  workloadId: string;
  /** Workload VIP (10.99.x.y): nftables matches egress on `ip saddr <vip>`. */
  vip: string;
  epoch: number;
  /** null = locked: every gateway drops all traffic for the workload's VIP (no RSTs leak). */
  activeNodeId: string | null;
  updatedAt: number;
}

export interface CheckpointDelta {
  workloadId: string;
  /** Monotonic dump sequence number on the producing node. */
  seq: number;
  /** Size of the (compressed) dirty-page payload in bytes. */
  bytes: number;
  durationMs: number;
  final: boolean;
  /** Opaque driver payload (mock: serialized process state; CRIU: page-server image dir ref). */
  data: string;
}

export interface DeltaPush {
  workloadId: string;
  fromNodeId: string;
  /** Epoch of the producing ACTIVE replica — standbys reject deltas from stale epochs. */
  epoch: number;
  delta: CheckpointDelta;
}

export interface ProvisionRequest {
  spec: WorkloadSpec;
  vip: string;
  epoch: number;
  activeNodeId: string | null;
}

export interface PromoteRequest {
  workloadId: string;
  epoch: number;
  /** Standbys the new ACTIVE must replicate to before releasing any output (in-sync set). */
  standbys?: string[];
  peerAddresses?: Record<string, string>;
  redundancy?: number;
  /** Platform string of the features a cold-started process may use (pool baseline). */
  cpuBaseline?: string;
}

export interface PromoteResult {
  coldStart: boolean;
  resumedFromSeq: number | null;
  /** On a cold start: the platform the new process is bound to (its masked baseline, or the node's). */
  platform?: string;
}

export interface DrainRequest {
  workloadId: string;
  targetNodeId: string;
}

export interface DrainResult {
  workloadId: string;
  seq: number;
  bytes: number;
  durationMs: number;
  acked: boolean;
}

export interface PauseRequest {
  workloadId: string;
  /** Epoch of the gateway network-lock that is already in force. */
  epoch: number;
  snapshotKey: string;
}

export interface PauseResult {
  workloadId: string;
  key: string;
  sha256: string;
  bytes: number;
  seq: number;
  dumpMs: number;
  uploadMs: number;
}

export interface ResumeRequest {
  spec: WorkloadSpec;
  vip: string;
  epoch: number;
  snapshot: { key: string; sha256: string };
  standbys?: string[];
  peerAddresses?: Record<string, string>;
  redundancy?: number;
}

export interface ResumeResult {
  resumedFromSeq: number;
  bytes: number;
  downloadMs: number;
  restoreMs: number;
}

/** What a pause writes to object storage (mock: JSON; CRIU: tar of the image dir + overlayfs upperdir). */
export interface SnapshotBlob {
  format: 'ngd-snapshot/1';
  workloadId: string;
  vip: string;
  delta: CheckpointDelta;
}

export interface FenceRequest {
  workloadId: string;
  epoch: number;
}

export interface ClusterSnapshot {
  at: number;
  ready: boolean;
  nodes: ClusterNode[];
  workloads: Array<WorkloadRecord & { replicas: ReplicaRecord[] }>;
}

/** SET_EPOCH(workload, vip, epoch, allowed_node), pushed by the router to every gateway. */
export interface SetEpochRequest {
  workloadId: string;
  vip: string;
  epoch: number;
  /** null = network-lock (nobody admitted). */
  activeNodeId: string | null;
  reason: string;
}

/** What a FirewallDriver must make durable for one workload. */
export interface FenceRule {
  workloadId: string;
  vip: string;
  epoch: number;
  activeNodeId: string | null;
  revokedNodeIds: string[];
}
