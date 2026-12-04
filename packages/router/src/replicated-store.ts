// Router state replicated through Raft. The router keeps calling the same synchronous store
// methods; on the leader each write becomes a log entry, and every router applies committed
// entries to its own SQLite tables. `barrier()` resolves once everything written so far is on a
// majority of routers: nothing may leave the router (a fence, a command to an agent, an API
// answer) before that, so a deposed or cut-off leader can never act on state that could be lost.
import type { ClusterNode, FencingEpoch, ReplicaRecord, WorkloadRecord } from '@ngd/shared';
import type { RaftEntry, RaftLogStorage, RaftNode, RaftStateMachine } from './raft.ts';
import type { RouterStateDump, RouterStateStore, RouterStore } from './store.ts';

type Op =
  | { op: 'saveNode'; a: [ClusterNode] }
  | { op: 'saveWorkload'; a: [WorkloadRecord] }
  | { op: 'deleteWorkload'; a: [string] }
  | { op: 'saveReplica'; a: [ReplicaRecord] }
  | { op: 'deleteReplica'; a: [string, string] }
  | { op: 'appendEpoch'; a: [FencingEpoch] }
  | { op: 'setMeta'; a: [string, string] };

/** Raft log, term and vote in the router's own SQLite file (same fsync guarantees as its state). */
export class SqliteRaftStorage implements RaftLogStorage {
  private s: RouterStore;
  constructor(store: RouterStore) {
    this.s = store;
    store.db.exec('CREATE TABLE IF NOT EXISTS raft_log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, data TEXT NOT NULL)');
  }
  hardState() {
    return { term: Number(this.s.getMeta('raft.term') ?? 0), votedFor: this.s.getMeta('raft.votedFor') || null };
  }
  setHardState(term: number, votedFor: string | null) {
    this.s.transaction(() => {
      this.s.setMeta('raft.term', String(term));
      this.s.setMeta('raft.votedFor', votedFor ?? '');
    });
  }
  snapshotMeta() {
    return { index: Number(this.s.getMeta('raft.snapIndex') ?? 0), term: Number(this.s.getMeta('raft.snapTerm') ?? 0) };
  }
  entries(): RaftEntry[] {
    return (this.s.db.prepare('SELECT idx, term, data FROM raft_log ORDER BY idx').all() as Array<{ idx: number; term: number; data: string }>).map((r) => ({ index: r.idx, term: r.term, data: JSON.parse(r.data) }));
  }
  append(entries: RaftEntry[]) {
    const ins = this.s.db.prepare('INSERT INTO raft_log (idx, term, data) VALUES (?, ?, ?)');
    this.s.transaction(() => {
      for (const e of entries) ins.run(e.index, e.term, JSON.stringify(e.data));
    });
  }
  truncateFrom(index: number) {
    this.s.db.prepare('DELETE FROM raft_log WHERE idx >= ?').run(index);
  }
  compact(index: number, term: number) {
    this.s.transaction(() => {
      this.s.db.prepare('DELETE FROM raft_log WHERE idx <= ?').run(index);
      this.s.setMeta('raft.snapIndex', String(index));
      this.s.setMeta('raft.snapTerm', String(term));
    });
  }
}

/** Fields that change on every heartbeat and are rebuilt by a new leader anyway (reconcile). */
const volatileNode = (n: ClusterNode) => JSON.stringify({ ...n, lastHeartbeatAt: 0, latencyMs: null });

export class ReplicatedRouterStore implements RouterStateStore, RaftStateMachine {
  readonly local: RouterStore;
  raft!: RaftNode;
  /** setMeta writes proposed but not yet applied (read-your-writes for the leader). */
  private pendingMeta = new Map<string, { v: string; index: number }>();
  private lastNode = new Map<string, string>();

  constructor(local: RouterStore) {
    this.local = local;
  }

  attach(raft: RaftNode) {
    this.raft = raft;
  }

  /** Forget leader-side caches (called when this router starts or stops leading). */
  resetLeaderState() {
    this.pendingMeta.clear();
    this.lastNode.clear();
  }

  private propose(o: Op): number {
    return this.raft.propose(o);
  }

  /** Resolves once every write made so far is committed on a majority and applied here. */
  barrier(): Promise<void> {
    return this.raft.barrier();
  }

  // ── writes (leader) ──
  saveNode(n: ClusterNode) {
    const v = volatileNode(n);
    if (this.lastNode.get(n.id) === v) return;
    this.propose({ op: 'saveNode', a: [n] });
    this.lastNode.set(n.id, v);
  }
  saveWorkload(w: WorkloadRecord) {
    this.propose({ op: 'saveWorkload', a: [w] });
  }
  deleteWorkload(id: string) {
    this.propose({ op: 'deleteWorkload', a: [id] });
  }
  saveReplica(r: ReplicaRecord) {
    this.propose({ op: 'saveReplica', a: [r] });
  }
  deleteReplica(workloadId: string, nodeId: string) {
    this.propose({ op: 'deleteReplica', a: [workloadId, nodeId] });
  }
  appendEpoch(e: FencingEpoch) {
    this.propose({ op: 'appendEpoch', a: [e] });
  }
  setMeta(k: string, v: string) {
    if (k.startsWith('raft.')) throw new Error(`reserved meta key ${k}`);
    const index = this.propose({ op: 'setMeta', a: [k, v] });
    this.pendingMeta.set(k, { v, index });
  }

  // ── reads (applied state, plus this leader's own pending meta writes) ──
  getMeta(k: string): string | null {
    return this.pendingMeta.get(k)?.v ?? this.local.getMeta(k);
  }
  loadNodes() {
    return this.local.loadNodes();
  }
  loadWorkloads() {
    return this.local.loadWorkloads();
  }
  loadReplicas() {
    return this.local.loadReplicas();
  }
  epochHistory(workloadId: string) {
    return this.local.epochHistory(workloadId);
  }

  // ── state machine ──
  appliedIndex(): number {
    return Number(this.local.getMeta('raft.applied') ?? 0);
  }
  apply(e: RaftEntry) {
    this.local.transaction(() => {
      const o = e.data as Op | null;
      if (o) {
        // The ops are a fixed whitelist; anything else is a corrupt log.
        switch (o.op) {
          case 'saveNode': this.local.saveNode(o.a[0]); break;
          case 'saveWorkload': this.local.saveWorkload(o.a[0]); break;
          case 'deleteWorkload': this.local.deleteWorkload(o.a[0]); break;
          case 'saveReplica': this.local.saveReplica(o.a[0]); break;
          case 'deleteReplica': this.local.deleteReplica(o.a[0], o.a[1]); break;
          case 'appendEpoch': this.local.appendEpoch(o.a[0]); break;
          case 'setMeta': this.local.setMeta(o.a[0], o.a[1]); break;
          default: throw new Error(`unknown router log op ${(o as { op: string }).op}`);
        }
        if (o.op === 'setMeta' && this.pendingMeta.get(o.a[0])?.index === e.index) this.pendingMeta.delete(o.a[0]);
      }
      this.local.setMeta('raft.applied', String(e.index));
    });
  }
  snapshot(): RouterStateDump {
    return this.local.dump();
  }
  restore(data: unknown, index: number) {
    this.local.transaction(() => {
      this.local.replaceAll(data as RouterStateDump);
      this.local.setMeta('raft.applied', String(index));
    });
  }
}
