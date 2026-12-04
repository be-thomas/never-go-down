import { ReplicaState, type NgdEvent } from '@ngd/shared';
import type { DbAnalysis, SimCluster } from './cluster.ts';

export interface DemoNodeView {
  id: string;
  provider: string;
  region: string;
  status: string; // router's view: ALIVE / DEGRADED / DEAD / UNKNOWN
  crashed: boolean;
  throttled: boolean;
  partitioned: boolean;
  latencyMs: number | null;
  /** Live user processes on this host. */
  processes: number;
  replicas: Record<string, { state: string; epoch: number | null; counter: number | null; held: number }>;
}

export interface DemoWorkloadView {
  id: string;
  redundancy: number;
  epoch: number;
  vip: string;
  phase: string;
  activeNodeId: string | null;
  fence: { epoch: number; activeNodeId: string | null } | null;
  /** Live processes of this workload across the cluster (0 while paused). */
  processes: number;
  /** Packets currently held by strict T0 -> T1 output commit. */
  held: number;
  snapshot: { key: string; bytes: number; sha256: string; fromNodeId: string | null; ageMs: number } | null;
  replicas: Array<{ nodeId: string; state: string; syncSeq: number | null; syncAgeMs: number | null }>;
  db: DbAnalysis;
}

export interface DemoView {
  at: number;
  routerUp: boolean;
  routerReady: boolean;
  routerGeneration: number;
  timings: DemoTimings;
  nodes: DemoNodeView[];
  workloads: DemoWorkloadView[];
  gateway: { forwarded: number; dropped: number };
}

export interface DemoTimings {
  heartbeatMs: number;
  timeoutMs: number;
  /** Background pre-dump cadence while idle. */
  idleSyncMs: number;
  /** Coalescing window after the first held packet before checkpoint T1. */
  coalesceMs: number;
}

export function demoView(c: SimCluster, timings: DemoTimings): DemoView {
  const snap = c.router.snapshot();
  const routerUp = !c.net.isDown('router');
  const wids = snap.workloads.map((w) => w.spec.id);
  const now = c.clock.now();
  return {
    at: now,
    routerUp,
    routerReady: routerUp && snap.ready,
    routerGeneration: c.routerGeneration,
    timings,
    gateway: { ...c.gateway.stats },
    nodes: [...c.nodes.values()].map((n) => {
      const rn = snap.nodes.find((x) => x.id === n.spec.id);
      const replicas: DemoNodeView['replicas'] = {};
      for (const wid of wids) {
        const st = n.crashed ? null : n.agent.replicaState(wid);
        if (st) replicas[wid] = { state: st, epoch: n.agent.replicaEpoch(wid), counter: n.checkpoint.counterOf(wid), held: n.network.held(wid) };
      }
      return {
        id: n.spec.id,
        provider: n.spec.provider,
        region: n.spec.region,
        status: rn?.status ?? 'UNKNOWN',
        crashed: n.crashed,
        throttled: n.checkpoint.throttle > 1,
        partitioned: c.net.isPartitioned(n.spec.id, 'router'),
        latencyMs: rn?.latencyMs ?? null,
        processes: n.crashed ? 0 : n.checkpoint.processCount(),
        replicas,
      };
    }),
    workloads: snap.workloads.map((w) => {
      const f = c.gateway.state(w.spec.id);
      return {
        id: w.spec.id,
        redundancy: w.spec.redundancy,
        epoch: w.epoch,
        vip: w.vip,
        phase: w.phase,
        activeNodeId: w.activeNodeId,
        fence: f ? { epoch: f.epoch, activeNodeId: f.activeNodeId } : null,
        processes: c.processesOf(w.spec.id),
        held: [...c.nodes.values()].reduce((a, n) => a + (n.crashed ? 0 : n.network.held(w.spec.id)), 0),
        snapshot: w.snapshot
          ? { key: w.snapshot.key, bytes: w.snapshot.bytes, sha256: w.snapshot.sha256.slice(0, 12), fromNodeId: w.snapshot.fromNodeId, ageMs: now - w.snapshot.takenAt }
          : null,
        replicas: w.replicas.map((r) => ({ nodeId: r.nodeId, state: r.state, syncSeq: r.syncSeq, syncAgeMs: r.lastSyncAt ? now - r.lastSyncAt : null })),
        db: c.db.analyze(w.spec.id),
      };
    }),
  };
}

/** Events worth showing a human (sync deltas are too chatty; they're summarized instead). */
export function interesting(e: NgdEvent): boolean {
  return e.level !== 'debug' && e.event !== 'sync.delta' && e.event !== 'sync.rejected' && e.event !== 'replica.state';
}

export function describeEvent(e: NgdEvent): string {
  const f = e as Record<string, unknown>;
  switch (e.event) {
    case 'chaos.injected':
      return `⚡ CHAOS ${String(f.action).toUpperCase()} ${f.nodeId ?? `${f.a ?? ''}${f.b ? '↔' + f.b : ''}`}${f.factor ? ' x' + f.factor : ''}`;
    case 'fence.epoch_changed':
      return `🔒 ${f.workloadId}: epoch ${f.fromEpoch}→${f.toEpoch}, ${f.activeNodeId === null ? 'LOCKED (nobody admitted)' : `ACTIVE=${f.activeNodeId}`}${f.revokedNodeId ? `, revoked ${f.revokedNodeId}` : ''} (${f.reason})`;
    case 'workload.paused':
      return `⏸ ${f.workloadId} PAUSED: ${kb(f.bytes)} snapshot sha256:${String(f.sha256).slice(0, 12)}… in ${f.pauseMs}ms; ${f.standbysReleased} standby(s) released → 0 CPU / 0 RAM`;
    case 'replica.paused':
      return `💾 ${f.nodeId} dumped ${f.workloadId} (--tcp-established) in ${f.dumpMs}ms, uploaded ${kb(f.bytes)} in ${f.uploadMs}ms, killed the process tree`;
    case 'workload.resuming':
      return `⏯ ${f.workloadId} resuming on ${f.nodeId} at epoch ${f.epoch} (paused for ${secs(f.pausedForMs)})`;
    case 'replica.resumed':
      return `▶ ${f.nodeId} restored ${f.workloadId} from ${kb(f.bytes)} snapshot (download ${f.downloadMs}ms, restore ${f.restoreMs}ms): same TCP sockets, no RST`;
    case 'workload.resumed':
      return `✅ ${f.workloadId} RUNNING on ${f.nodeId}${f.sameNode ? ' (same host)' : ' (different host)'}`;
    case 'workload.move.start':
      return `🚚 moving ${f.workloadId} ${f.fromNodeId} → ${f.toNodeId} (pre-copy, then 0-gap handoff)`;
    case 'workload.moved':
      return `🚚 ${f.workloadId} moved to ${f.toNodeId} at epoch ${f.epoch} in ${f.totalMs}ms`;
    case 'pause.failed':
    case 'resume.failed':
      return `⚠ ${e.event} ${f.workloadId}${f.nodeId ? '@' + f.nodeId : ''}: ${f.error ?? f.reason ?? ''}`;
    case 'demo.action_failed':
      return `⚠ ${f.action}: ${f.error}`;
    case 'gateway.fence_applied':
      return f.activeNodeId === null
        ? `🧱 gateway: ${f.workloadId} NETWORK-LOCKED at epoch ${f.epoch} (all traffic dropped, no RSTs); revoked [${(f.revoked as string[]).join(', ')}]`
        : `🧱 gateway: ${f.workloadId} admits only ${f.activeNodeId}@${f.epoch}; revoked [${(f.revoked as string[]).join(', ')}]`;
    case 'gateway.egress_dropped':
      return `🚫 gateway dropped ${f.workloadId} packets from ${f.nodeId}@epoch ${f.epoch} (current ${f.currentEpoch})`;
    case 'heartbeat.timeout':
      return `💀 ${f.nodeId} missed heartbeats for ${f.silentMs}ms`;
    case 'latency.spike':
      return `🐢 ${f.workloadId}@${f.nodeId} latency ${f.avgLatencyMs}ms > max ${f.maxDelayMs}ms (gray failure)`;
    case 'replica.promoted':
      return e.component === 'router'
        ? `⬆ ${f.workloadId}: ${f.nodeId} ACTIVE at epoch ${f.epoch}`
        : `▶ ${f.nodeId} restored ${f.workloadId} ${f.coldStart ? 'COLD (state lost)' : `from checkpoint #${f.resumedFromSeq}`} on VIP ${f.vip}`;
    case 'handoff.drained':
      return `📦 ${f.workloadId}: final dump ${f.bytes}B in ${f.durationMs}ms ${f.fromNodeId}→${f.toNodeId} (acked=${f.acked})`;
    case 'replica.self_fenced':
      return `☠ ${f.nodeId} self-fenced ${f.workloadId}: ${f.why}`;
    default: {
      const rest = Object.entries(f)
        .filter(([k]) => !['ts', 'level', 'component', 'event'].includes(k))
        .map(([k, v]) => `${k}=${typeof v === 'object' ? JSON.stringify(v) : v}`)
        .join(' ');
      return `${e.event} ${rest}`.slice(0, 160);
    }
  }
}

const kb = (b: unknown) => `${(Number(b) / 1024).toFixed(1)}KB`;
const secs = (ms: unknown) => `${(Number(ms) / 1000).toFixed(1)}s`;

export const isExecuting = (s: string) => s === ReplicaState.ACTIVE;
