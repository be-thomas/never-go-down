// Raft consensus for the router's state (leader election + replicated log), after Ongaro &
// Ousterhout, "In Search of an Understandable Consensus Algorithm", plus three extensions from
// the Raft thesis that matter for a control plane that grants leases:
//   - leader stickiness: a follower that heard from a live leader within the minimum election
//     timeout ignores vote requests (a rejoining, partitioned router cannot depose a healthy leader);
//   - check-quorum: a leader that has not heard from a majority within the minimum election timeout
//     steps down, so a cut-off leader stops acting on its own;
//   - leader lease: `hasLeaderLease()` is true only while a majority acknowledged this leader within
//     the minimum election timeout. Together with stickiness, no other router can have been elected
//     during that window, so the leader may grant time-bound promises (node leases).
// Membership is static (the configured router set). Log compaction uses state-machine snapshots.
import type { Clock, TimerId } from '@ngd/shared';

export interface RaftEntry {
  index: number;
  term: number;
  /** null: the no-op a new leader appends to commit its predecessors' entries. */
  data: unknown;
}
export interface VoteReq { term: number; candidateId: string; lastLogIndex: number; lastLogTerm: number }
export interface VoteRes { term: number; granted: boolean }
export interface AppendReq { term: number; leaderId: string; prevLogIndex: number; prevLogTerm: number; entries: RaftEntry[]; leaderCommit: number }
export interface AppendRes { term: number; success: boolean; matchIndex: number }
export interface SnapshotReq { term: number; leaderId: string; lastIndex: number; lastTerm: number; data: unknown }
export interface SnapshotRes { term: number }

export interface RaftTransport {
  vote(to: string, req: VoteReq): Promise<VoteRes>;
  append(to: string, req: AppendReq): Promise<AppendRes>;
  snapshot(to: string, req: SnapshotReq): Promise<SnapshotRes>;
}

/** Durable Raft state. Every method must be persistent (fsynced) when it returns. */
export interface RaftLogStorage {
  hardState(): { term: number; votedFor: string | null };
  setHardState(term: number, votedFor: string | null): void;
  snapshotMeta(): { index: number; term: number };
  /** Entries after the snapshot, ascending and contiguous. */
  entries(): RaftEntry[];
  append(entries: RaftEntry[]): void;
  /** Delete every entry with index >= `index`. */
  truncateFrom(index: number): void;
  /** Record a snapshot at (index, term) and delete every entry with index <= `index`. */
  compact(index: number, term: number): void;
  /**
   * Run `fn` so that its storage writes and the state machine's are durable together or not at all.
   * Installing a snapshot needs it (state, then log): without it a crash in between leaves an applied
   * index the log disagrees with. Storage that cannot do this may omit it.
   */
  atomic?<T>(fn: () => T): T;
}

/** The replicated state machine. `apply` must persist its effect and the applied index atomically. */
export interface RaftStateMachine {
  appliedIndex(): number;
  apply(entry: RaftEntry): void;
  /** Full state as of `appliedIndex()`. */
  snapshot(): unknown;
  /** Replace the state with a snapshot taken at `index`. */
  restore(data: unknown, index: number): void;
}

export type RaftRole = 'follower' | 'candidate' | 'leader';

export interface RaftOptions {
  id: string;
  /** The other members (static membership). */
  peers: string[];
  transport: RaftTransport;
  storage: RaftLogStorage;
  stateMachine: RaftStateMachine;
  clock: Clock;
  electionMinMs?: number;
  electionMaxMs?: number;
  heartbeatMs?: number;
  /** Entries per AppendEntries. */
  maxBatch?: number;
  /** Compact the log once this many applied entries follow the last snapshot. */
  compactEvery?: number;
  random?: () => number;
  /**
   * Joining an existing cluster: while this node's log is empty it never starts an election (it
   * still votes), so empty routers cannot elect each other ahead of the router holding the state.
   */
  joining?: boolean;
  /** Called after every role / leader change. `ready` is true once a leader has applied its own no-op. */
  onChange?: (s: { role: RaftRole; term: number; leaderId: string | null; ready: boolean }) => void;
  onError?: (where: string, err: unknown) => void;
}

export class NotLeaderError extends Error {
  readonly leaderId: string | null;
  constructor(leaderId: string | null) {
    super(`not the leader${leaderId ? ` (leader: ${leaderId})` : ''}`);
    this.leaderId = leaderId;
  }
}

interface Waiter { index: number; term: number; resolve: () => void; reject: (e: Error) => void }

export class RaftNode {
  readonly id: string;
  private o: Required<Omit<RaftOptions, 'onChange' | 'onError'>> & Pick<RaftOptions, 'onChange' | 'onError'>;

  role: RaftRole = 'follower';
  term = 0;
  private votedFor: string | null = null;
  leaderId: string | null = null;
  /** True once this leader's no-op is applied: its state machine holds every committed entry. */
  ready = false;

  private log: RaftEntry[] = [];
  private snapIndex = 0;
  private snapTerm = 0;
  commitIndex = 0;
  lastApplied = 0;
  /** Highest own-log index known to be on this node's disk. */
  private persistedIndex = 0;
  private pending: RaftEntry[] = [];
  private flushScheduled = false;

  private nextIndex = new Map<string, number>();
  private matchIndex = new Map<string, number>();
  private inflight = new Set<string>();
  /** Send time of the last request each peer answered in the current term (leader only). */
  private ackAt = new Map<string, number>();
  private lastLeaderContact = -Infinity;
  private leaderSince = 0;
  private electionTimer: TimerId | undefined;
  private heartbeatTimer: TimerId | undefined;
  private waiters: Waiter[] = [];
  private stopped = false;
  private noopIndex = 0;

  constructor(opts: RaftOptions) {
    this.id = opts.id;
    this.o = {
      electionMinMs: 1500,
      electionMaxMs: 3000,
      heartbeatMs: 250,
      maxBatch: 256,
      compactEvery: 4096,
      random: Math.random,
      joining: false,
      ...opts,
    };
    const hs = opts.storage.hardState();
    this.term = hs.term;
    this.votedFor = hs.votedFor;
    const snap = opts.storage.snapshotMeta();
    this.snapIndex = snap.index;
    this.snapTerm = snap.term;
    this.log = opts.storage.entries();
    this.persistedIndex = this.lastIndex();
    this.lastApplied = Math.max(opts.stateMachine.appliedIndex(), this.snapIndex);
    this.commitIndex = this.lastApplied;
  }

  get members(): number {
    return this.o.peers.length + 1;
  }
  private get majority(): number {
    return Math.floor(this.members / 2) + 1;
  }

  start(): void {
    this.stopped = false;
    // Refuse votes for one minimum election timeout after (re)starting, as if a leader had just been
    // heard. This node may have acknowledged a leader right before it went down: voting at once could
    // elect a second leader while the first still holds its lease (lease safety needs stickiness to
    // survive restarts).
    this.lastLeaderContact = this.o.clock.now();
    this.resetElectionTimer();
    if (!this.o.peers.length) this.startElection(); // a single router is its own majority: no need to wait
  }

  stop(): void {
    this.stopped = true;
    this.o.clock.clear(this.electionTimer);
    this.o.clock.clear(this.heartbeatTimer);
    this.failWaiters();
  }

  // ───────────────────────────── log helpers ─────────────────────────────

  lastIndex(): number {
    return this.log.length ? this.log[this.log.length - 1]!.index : this.snapIndex;
  }
  private lastTerm(): number {
    return this.log.length ? this.log[this.log.length - 1]!.term : this.snapTerm;
  }
  /** Term of entry `i`; -1 if it is unknown (compacted away or beyond the end). */
  termAt(i: number): number {
    if (i === this.snapIndex) return this.snapTerm;
    if (i < this.snapIndex || i > this.lastIndex()) return -1;
    return this.log[i - this.snapIndex - 1]!.term;
  }
  private entry(i: number): RaftEntry | undefined {
    return this.log[i - this.snapIndex - 1];
  }

  // ───────────────────────────── roles ─────────────────────────────

  private notify() {
    this.o.onChange?.({ role: this.role, term: this.term, leaderId: this.leaderId, ready: this.ready });
  }

  private setHard(term: number, votedFor: string | null) {
    this.o.storage.setHardState(term, votedFor);
    this.term = term;
    this.votedFor = votedFor;
  }

  private becomeFollower(term: number, leaderId: string | null) {
    const wasLeader = this.role === 'leader';
    if (term > this.term) this.setHard(term, null);
    const changed = this.role !== 'follower' || this.leaderId !== leaderId;
    this.role = 'follower';
    this.leaderId = leaderId;
    this.ready = false;
    if (wasLeader) {
      this.o.clock.clear(this.heartbeatTimer);
      this.failWaiters();
    }
    this.resetElectionTimer();
    if (changed) this.notify();
  }

  private resetElectionTimer() {
    if (this.stopped) return;
    this.o.clock.clear(this.electionTimer);
    const { electionMinMs: lo, electionMaxMs: hi } = this.o;
    this.electionTimer = this.o.clock.setTimeout(() => this.onElectionTimeout(), lo + Math.floor(this.o.random() * (hi - lo)));
  }

  /** Start an election now (operator-triggered leadership transfer, tests). */
  campaign(): void {
    if (!this.stopped && this.role !== 'leader' && this.mayCampaign()) this.startElection();
  }

  private onElectionTimeout() {
    if (this.stopped || this.role === 'leader') return;
    if (!this.mayCampaign()) return this.resetElectionTimer();
    this.startElection();
  }

  /** A joining node with an empty log waits to be caught up instead of competing for leadership. */
  private mayCampaign(): boolean {
    return !this.o.joining || this.lastIndex() > 0;
  }

  private startElection() {
    this.setHard(this.term + 1, this.id);
    this.role = 'candidate';
    this.leaderId = null;
    this.ready = false;
    const term = this.term;
    let votes = 1;
    this.notify();
    this.resetElectionTimer();
    if (votes >= this.majority) return this.becomeLeader();
    const req: VoteReq = { term, candidateId: this.id, lastLogIndex: this.lastIndex(), lastLogTerm: this.lastTerm() };
    for (const p of this.o.peers) {
      this.o.transport.vote(p, req).then(
        (res) => {
          if (this.stopped) return;
          if (res.term > this.term) return this.becomeFollower(res.term, null);
          if (this.role !== 'candidate' || this.term !== term || !res.granted) return;
          if (++votes >= this.majority) this.becomeLeader();
        },
        () => {
          /* unreachable: the election timer retries */
        },
      );
    }
  }

  private becomeLeader() {
    this.role = 'leader';
    this.leaderId = this.id;
    this.ready = false;
    this.leaderSince = this.o.clock.now();
    this.ackAt.clear();
    this.inflight.clear();
    for (const p of this.o.peers) {
      this.nextIndex.set(p, this.lastIndex() + 1);
      this.matchIndex.set(p, 0);
    }
    this.o.clock.clear(this.electionTimer);
    this.notify();
    this.noopIndex = this.propose(null);
    this.o.clock.clear(this.heartbeatTimer);
    this.heartbeatTimer = this.o.clock.setInterval(() => this.onHeartbeat(), this.o.heartbeatMs);
  }

  private onHeartbeat() {
    if (this.role !== 'leader' || this.stopped) return;
    // check-quorum: without a majority for a whole minimum election timeout, stop leading.
    if (this.o.clock.now() - this.quorumAckTime(false) > this.o.electionMinMs) return this.becomeFollower(this.term, null);
    this.broadcast(true);
  }

  /**
   * Latest time t such that a majority (counting this leader at `now`) acknowledged a request sent at
   * >= t. For the lease, a peer that never answered counts as never; for check-quorum, a new leader
   * gets one minimum election timeout of grace from the moment it was elected.
   */
  private quorumAckTime(forLease: boolean): number {
    const now = this.o.clock.now();
    const none = forLease ? -Infinity : this.leaderSince;
    const times = [now, ...this.o.peers.map((p) => this.ackAt.get(p) ?? none)];
    times.sort((a, b) => b - a);
    return times[this.majority - 1]!;
  }

  isLeader(): boolean {
    return this.role === 'leader' && !this.stopped;
  }

  /** Leader, its state machine is current, and no other router can have been elected right now. */
  hasLeaderLease(): boolean {
    return this.isLeader() && this.ready && this.o.clock.now() - this.quorumAckTime(true) < this.o.electionMinMs;
  }

  // ───────────────────────────── client API ─────────────────────────────

  /** Append a command to the log (leader only). Returns its index; see `waitApplied`. */
  propose(data: unknown): number {
    if (this.role !== 'leader' || this.stopped) throw new NotLeaderError(this.leaderId);
    const e: RaftEntry = { index: this.lastIndex() + 1, term: this.term, data };
    this.log.push(e);
    this.pending.push(e);
    if (!this.flushScheduled) {
      this.flushScheduled = true;
      queueMicrotask(() => this.flush());
    }
    return e.index;
  }

  /** Persist proposed entries in one batch, then replicate them. */
  private flush() {
    this.flushScheduled = false;
    const batch = this.pending.filter((e) => this.entry(e.index) === e);
    this.pending = [];
    if (!batch.length) return;
    try {
      this.o.storage.append(batch);
    } catch (err) {
      this.o.onError?.('raft.persist', err);
      this.becomeFollower(this.term, null);
      return;
    }
    this.persistedIndex = Math.max(this.persistedIndex, batch[batch.length - 1]!.index);
    if (this.role !== 'leader') return;
    this.advanceCommit();
    this.broadcast(false);
  }

  /** Resolves once entry `index` (proposed in the current term) is committed and applied. */
  waitApplied(index: number): Promise<void> {
    if (this.role !== 'leader' || this.stopped) return Promise.reject(new NotLeaderError(this.leaderId));
    if (index <= this.lastApplied) return Promise.resolve();
    const term = this.termAt(index);
    return new Promise((resolve, reject) => this.waiters.push({ index, term, resolve, reject }));
  }

  /** Resolves once everything proposed so far is committed and applied. */
  barrier(): Promise<void> {
    return this.waitApplied(this.lastIndex());
  }

  private failWaiters() {
    const ws = this.waiters;
    this.waiters = [];
    for (const w of ws) w.reject(new NotLeaderError(this.leaderId));
  }

  // ───────────────────────────── replication (leader) ─────────────────────────────

  private broadcast(heartbeat: boolean) {
    for (const p of this.o.peers) this.replicate(p, heartbeat);
  }

  private replicate(p: string, heartbeat: boolean) {
    if (this.role !== 'leader' || this.stopped) return;
    if (this.inflight.has(p)) return;
    const next = this.nextIndex.get(p) ?? this.lastIndex() + 1;
    if (!heartbeat && next > this.persistedIndex) return; // nothing new for this peer
    const term = this.term;
    const sentAt = this.o.clock.now();
    this.inflight.add(p);
    if (next <= this.snapIndex) {
      const req: SnapshotReq = { term, leaderId: this.id, lastIndex: this.lastApplied, lastTerm: this.termAt(this.lastApplied), data: this.o.stateMachine.snapshot() };
      this.o.transport.snapshot(p, req).then(
        (res) => {
          this.inflight.delete(p);
          if (this.stopped) return;
          if (res.term > this.term) return this.becomeFollower(res.term, null);
          if (this.role !== 'leader' || this.term !== term) return;
          this.ackAt.set(p, sentAt);
          this.matchIndex.set(p, Math.max(this.matchIndex.get(p) ?? 0, req.lastIndex));
          this.nextIndex.set(p, req.lastIndex + 1);
          this.replicate(p, false);
        },
        () => this.inflight.delete(p),
      );
      return;
    }
    const prev = next - 1;
    const upto = Math.min(this.persistedIndex, prev + this.o.maxBatch);
    const entries = upto > prev ? this.log.slice(prev - this.snapIndex, upto - this.snapIndex) : [];
    const req: AppendReq = { term, leaderId: this.id, prevLogIndex: prev, prevLogTerm: this.termAt(prev), entries, leaderCommit: this.commitIndex };
    this.o.transport.append(p, req).then(
      (res) => {
        this.inflight.delete(p);
        if (this.stopped) return;
        if (res.term > this.term) return this.becomeFollower(res.term, null);
        if (this.role !== 'leader' || this.term !== term) return;
        this.ackAt.set(p, sentAt);
        if (res.success) {
          this.matchIndex.set(p, Math.max(this.matchIndex.get(p) ?? 0, res.matchIndex));
          this.nextIndex.set(p, (this.matchIndex.get(p) ?? 0) + 1);
          this.advanceCommit();
          if ((this.nextIndex.get(p) ?? 0) <= this.persistedIndex) this.replicate(p, false);
        } else {
          // The follower's log diverges or is short: back up to what it says it has (its committed
          // prefix or its end; both are safe lower bounds) and retry at once.
          this.nextIndex.set(p, Math.max(1, Math.min(next - 1, res.matchIndex + 1)));
          this.replicate(p, true);
        }
      },
      () => this.inflight.delete(p),
    );
  }

  private advanceCommit() {
    if (this.role !== 'leader') return;
    for (let n = this.persistedIndex; n > this.commitIndex; n--) {
      if (this.termAt(n) !== this.term) break; // only entries of the current term commit by counting
      let count = 1;
      for (const p of this.o.peers) if ((this.matchIndex.get(p) ?? 0) >= n) count++;
      if (count >= this.majority) {
        this.commitIndex = n;
        this.applyCommitted();
        break;
      }
    }
  }

  // ───────────────────────────── RPC handlers ─────────────────────────────

  handleVote(req: VoteReq): VoteRes {
    if (this.stopped) return { term: this.term, granted: false };
    if (req.term < this.term) return { term: this.term, granted: false };
    // Stickiness: a live leader exists (or we are it). Do not even adopt the higher term.
    const now = this.o.clock.now();
    if (req.term > this.term && (this.role === 'leader' ? now - this.quorumAckTime(true) < this.o.electionMinMs : now - this.lastLeaderContact < this.o.electionMinMs)) {
      return { term: this.term, granted: false };
    }
    if (req.term > this.term) this.becomeFollower(req.term, null);
    const upToDate = req.lastLogTerm > this.lastTerm() || (req.lastLogTerm === this.lastTerm() && req.lastLogIndex >= this.lastIndex());
    if ((this.votedFor === null || this.votedFor === req.candidateId) && upToDate && this.role !== 'leader') {
      this.setHard(this.term, req.candidateId);
      this.resetElectionTimer();
      return { term: this.term, granted: true };
    }
    return { term: this.term, granted: false };
  }

  handleAppend(req: AppendReq): AppendRes {
    if (this.stopped || req.term < this.term) return { term: this.term, success: false, matchIndex: 0 };
    if (req.term > this.term || this.role !== 'follower' || this.leaderId !== req.leaderId) this.becomeFollower(req.term, req.leaderId);
    this.lastLeaderContact = this.o.clock.now();
    this.resetElectionTimer();

    let prev = req.prevLogIndex;
    let entries = req.entries;
    if (prev < this.snapIndex) {
      // Everything up to our snapshot is committed, hence identical: skip that part.
      entries = entries.filter((e) => e.index > this.snapIndex);
      prev = this.snapIndex;
    } else {
      if (prev > this.lastIndex()) return { term: this.term, success: false, matchIndex: this.lastIndex() };
      if (this.termAt(prev) !== req.prevLogTerm) return { term: this.term, success: false, matchIndex: Math.min(this.commitIndex, prev - 1) };
    }
    const fresh: RaftEntry[] = [];
    for (const e of entries) {
      if (fresh.length) {
        fresh.push(e);
        continue;
      }
      const have = this.termAt(e.index);
      if (have === e.term) continue;
      if (have !== -1) {
        if (e.index <= this.commitIndex) throw new Error(`raft: leader ${req.leaderId} would overwrite committed entry ${e.index}`);
        this.o.storage.truncateFrom(e.index);
        this.log.length = e.index - this.snapIndex - 1;
      }
      fresh.push(e);
    }
    if (fresh.length) {
      this.o.storage.append(fresh);
      this.log.push(...fresh);
    }
    this.persistedIndex = this.lastIndex();
    const lastNew = entries.length ? entries[entries.length - 1]!.index : prev;
    if (req.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(req.leaderCommit, lastNew);
      this.applyCommitted();
    }
    return { term: this.term, success: true, matchIndex: lastNew };
  }

  handleSnapshot(req: SnapshotReq): SnapshotRes {
    if (this.stopped || req.term < this.term) return { term: this.term };
    if (req.term > this.term || this.role !== 'follower' || this.leaderId !== req.leaderId) this.becomeFollower(req.term, req.leaderId);
    this.lastLeaderContact = this.o.clock.now();
    this.resetElectionTimer();
    if (req.lastIndex <= this.lastApplied) return { term: this.term };
    const keepTail = this.termAt(req.lastIndex) === req.lastTerm;
    const install = () => {
      this.o.stateMachine.restore(req.data, req.lastIndex);
      if (!keepTail) this.o.storage.truncateFrom(this.snapIndex + 1);
      this.o.storage.compact(req.lastIndex, req.lastTerm);
    };
    if (this.o.storage.atomic) this.o.storage.atomic(install);
    else install();
    this.log = keepTail ? this.log.filter((e) => e.index > req.lastIndex) : [];
    this.snapIndex = req.lastIndex;
    this.snapTerm = req.lastTerm;
    this.lastApplied = req.lastIndex;
    this.commitIndex = Math.max(this.commitIndex, req.lastIndex);
    this.persistedIndex = this.lastIndex();
    this.applyCommitted();
    return { term: this.term };
  }

  // ───────────────────────────── apply + compaction ─────────────────────────────

  private applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      const e = this.entry(this.lastApplied + 1);
      if (!e) break;
      try {
        this.o.stateMachine.apply(e);
      } catch (err) {
        this.o.onError?.('raft.apply', err);
        throw err;
      }
      this.lastApplied = e.index;
    }
    if (this.waiters.length) {
      const keep: Waiter[] = [];
      for (const w of this.waiters) {
        if (w.index > this.lastApplied) keep.push(w);
        else if (this.termAt(w.index) === w.term || this.termAt(w.index) === -1) w.resolve();
        else w.reject(new NotLeaderError(this.leaderId));
      }
      this.waiters = keep;
    }
    if (this.role === 'leader' && !this.ready && this.lastApplied >= this.noopIndex) {
      this.ready = true;
      this.notify();
    }
    if (this.lastApplied - this.snapIndex >= this.o.compactEvery) this.compact();
  }

  private compact() {
    const idx = this.lastApplied;
    const term = this.termAt(idx);
    this.o.storage.compact(idx, term);
    this.log = this.log.filter((e) => e.index > idx);
    this.snapIndex = idx;
    this.snapTerm = term;
  }

  /** Debug / test view. */
  status() {
    return { id: this.id, role: this.role, term: this.term, leaderId: this.leaderId, ready: this.ready, commitIndex: this.commitIndex, lastApplied: this.lastApplied, lastIndex: this.lastIndex(), snapIndex: this.snapIndex };
  }
}

/** In-memory storage (tests, and a single-router cluster without a DB path). */
export class MemoryRaftStorage implements RaftLogStorage {
  term = 0;
  votedFor: string | null = null;
  snap = { index: 0, term: 0 };
  log: RaftEntry[] = [];
  hardState() {
    return { term: this.term, votedFor: this.votedFor };
  }
  setHardState(term: number, votedFor: string | null) {
    this.term = term;
    this.votedFor = votedFor;
  }
  snapshotMeta() {
    return { ...this.snap };
  }
  entries() {
    return this.log.map((e) => ({ ...e }));
  }
  append(entries: RaftEntry[]) {
    for (const e of entries) {
      const last = this.log.length ? this.log[this.log.length - 1]!.index : this.snap.index;
      if (e.index !== last + 1) throw new Error(`raft storage: non-contiguous append ${e.index} after ${last}`);
      this.log.push({ ...e });
    }
  }
  truncateFrom(index: number) {
    this.log = this.log.filter((e) => e.index < index);
  }
  compact(index: number, term: number) {
    this.log = this.log.filter((e) => e.index > index);
    this.snap = { index, term };
  }
}
