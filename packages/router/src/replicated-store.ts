// Router state replicated through Raft. The router keeps calling the same synchronous store
// methods; on the leader each write becomes a log entry, and every router applies committed
// entries to its own SQLite tables. `barrier()` resolves once everything written so far is on a
// majority of routers: nothing may leave the router (a fence, a command to an agent, an API
// answer) before that, so a deposed or cut-off leader can never act on state that could be lost.
import type { ClusterNode, FencingEpoch, ReplicaRecord, WorkloadRecord } from '@ngd/shared';
import { NotLeaderError, type RaftEntry, type RaftLogStorage, type RaftNode, type RaftStateMachine } from './raft.ts';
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
  /** The Raft log and the router state share one SQLite file, so one transaction covers both. */
  atomic<T>(fn: () => T): T {
    return this.s.transaction(fn);
  }
  /** Any Raft state at all (term, vote, snapshot, applied index or log entries)? */
  initialized(): boolean {
    return this.s.hasMeta('raft.') || !!this.s.db.prepare('SELECT 1 FROM raft_log LIMIT 1').get();
  }
}

/**
 * Router state written by a router that ran without Raft (before router HA). That state is in no
 * Raft log: a cluster that elected one of the other, empty routers would silently drop it here.
 * True if there is router state but no Raft state.
 */
export function hasPreHaState(store: RouterStore): boolean {
  return store.hasState() && !new SqliteRaftStorage(store).initialized();
}

/**
 * Turn pre-HA router state into the Raft snapshot at index 1, term 0. Its log is then ahead of every
 * empty router's (they vote for it), and no leader ever writes a term-0 entry, so the seed can never
 * be mistaken for an entry some other leader wrote. The other routers must start with `joining`
 * (they wait to be caught up rather than elect each other with empty logs).
 */
export function adoptPreHaState(store: RouterStore) {
  store.transaction(() => {
    store.setMeta('raft.snapIndex', '1');
    store.setMeta('raft.snapTerm', '0');
    store.setMeta('raft.applied', '1');
  });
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

  /** Still the leader of `term`? Otherwise a Router started in that term must not act any more. */
  private checkTerm(term: number) {
    if (!this.raft.isLeader() || this.raft.term !== term) throw new NotLeaderError(this.raft.leaderId);
  }

  /** `barrier()`, refused once this router is no longer the leader of `term`. */
  barrierFor(term: number): Promise<void> {
    try {
      this.checkTerm(term);
    } catch (err) {
      return Promise.reject(err);
    }
    return this.barrier();
  }

  /**
   * The store as seen by the Router started for leadership term `term`: every write throws once this
   * router is no longer the leader of that term. A Router's `stop()` does not abort an operation
   * already running, and this router may be leader again (a later term, a new Router) by the time
   * that operation writes: its stale view must not reach the new term's log.
   */
  forTerm(term: number): RouterStateStore {
    const guard = <A extends unknown[]>(fn: (...a: A) => void) => (...a: A) => {
      this.checkTerm(term);
      fn(...a);
    };
    return {
      saveNode: guard((n: ClusterNode) => this.saveNode(n)),
      saveWorkload: guard((w: WorkloadRecord) => this.saveWorkload(w)),
      deleteWorkload: guard((id: string) => this.deleteWorkload(id)),
      saveReplica: guard((r: ReplicaRecord) => this.saveReplica(r)),
      deleteReplica: guard((wid: string, nid: string) => this.deleteReplica(wid, nid)),
      appendEpoch: guard((e: FencingEpoch) => this.appendEpoch(e)),
      setMeta: guard((k: string, v: string) => this.setMeta(k, v)),
      getMeta: (k) => this.getMeta(k),
      loadNodes: () => this.loadNodes(),
      loadWorkloads: () => this.loadWorkloads(),
      loadReplicas: () => this.loadReplicas(),
      epochHistory: (wid) => this.epochHistory(wid),
    };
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
