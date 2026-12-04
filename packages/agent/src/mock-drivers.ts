import type {
  CapabilityReport,
  CheckpointDelta,
  CheckpointDriver,
  Clock,
  DumpOptions,
  EgressBarrier,
  NetworkDriver,
  TimerId,
  WorkloadSpec,
} from '@ngd/shared';

/** What the simulated user process writes to the outside world (think: one INSERT). */
export interface SimWrite {
  workloadId: string;
  counter: number;
  at: number;
  /** TCP connection identity. Survives `criu restore --tcp-established`; a cold start opens a new one. */
  conn: string;
}

export interface EgressUplink {
  (pkt: { workloadId: string; nodeId: string; epoch: number; payload: SimWrite }): void;
}

interface Netns {
  vip: string;
  locked: boolean;
  epoch: number;
  queue: Array<{ barrier: number } | { payload: SimWrite }>;
  /** Packets held since the last barrier (the open T1 window). */
  sinceBarrier: number;
  onEgress?: () => void;
}

/**
 * Mock of the workload netns + veth + ngd-gw-ns NFQUEUE holder. Every outbound packet
 * is held (strict T0 -> T1) until released by a barrier, then leaves through `uplink`
 * stamped with this node's peer identity and the epoch its key was issued for.
 */
export class MockNetworkDriver implements NetworkDriver {
  readonly name = 'mock-netns';
  private ns = new Map<string, Netns>();
  private barrierSeq = 0;
  readonly stats = { sent: 0, droppedLocked: 0 };

  private nodeId: string;
  private uplink: EgressUplink;

  constructor(nodeId: string, uplink: EgressUplink) {
    this.nodeId = nodeId;
    this.uplink = uplink;
  }

  async check(): Promise<CapabilityReport> {
    return { ok: true, driver: this.name, details: { netns: 'mock', wireguard: 'mock', plug: 'mock' } };
  }
  async createNamespace(workloadId: string, vip: string) {
    if (!this.ns.has(workloadId)) this.ns.set(workloadId, { vip, locked: true, epoch: 0, queue: [], sinceBarrier: 0 });
  }
  watchEgress(workloadId: string, fn: () => void) {
    const n = this.ns.get(workloadId);
    if (n) n.onEgress = fn;
  }
  async lock(workloadId: string) {
    const n = this.ns.get(workloadId);
    if (n) n.locked = true;
  }
  async unlock(workloadId: string, epoch: number) {
    const n = this.ns.get(workloadId);
    if (!n) throw new Error(`netns ${workloadId} missing`);
    n.epoch = epoch;
    n.locked = false;
  }
  barrier(workloadId: string): EgressBarrier {
    const id = ++this.barrierSeq;
    const n = this.ns.get(workloadId);
    if (n) {
      n.queue.push({ barrier: id });
      n.sinceBarrier = 0;
    }
    return id;
  }
  release(workloadId: string, barrier: EgressBarrier) {
    const n = this.ns.get(workloadId);
    if (!n || !n.queue.some((q) => 'barrier' in q && q.barrier === barrier)) return;
    for (;;) {
      const item = n.queue.shift();
      if (!item) return;
      if ('barrier' in item) {
        if (item.barrier === barrier) return;
        continue;
      }
      this.forward(workloadId, n, item.payload);
    }
  }
  held(workloadId: string): number {
    return this.ns.get(workloadId)?.queue.filter((q) => 'payload' in q).length ?? 0;
  }
  async destroy(workloadId: string) {
    this.ns.delete(workloadId);
  }

  /** Called by the simulated process for every outbound write. */
  send(workloadId: string, payload: SimWrite): boolean {
    const n = this.ns.get(workloadId);
    if (!n || n.locked) {
      this.stats.droppedLocked++;
      return false; // dropped on the wire: TCP keeps it in the send queue and retransmits
    }
    n.queue.push({ payload });
    // Activity gate: the first packet of a burst wakes the agent's checkpoint loop.
    if (++n.sinceBarrier === 1) n.onEgress?.();
    return true;
  }

  private forward(workloadId: string, n: Netns, payload: SimWrite) {
    this.stats.sent++;
    this.uplink({ workloadId, nodeId: this.nodeId, epoch: n.epoch, payload });
  }
}

/** Socket send-buffer depth (writes). Unacknowledged data lives here and is part of every checkpoint. */
const SEND_BUFFER = 128;
/** Output-commit backpressure: the app blocks once this many writes are held in the netns. */
const MAX_HELD = 64;

interface SimProc {
  spec: WorkloadSpec;
  counter: number;
  conn: string;
  /** Models the TCP write queue that `criu dump --tcp-established` captures. */
  sendLog: SimWrite[];
  retransmit: boolean;
  running: boolean;
  timer: TimerId | undefined;
  lastDumpCounter: number;
  dumpSeq: number;
  credit: number;
}

export interface MockCheckpointOptions {
  /** Simulated process step period (one "query" per step). */
  tickMs?: number;
  baseLatencyMs?: number;
  /** Outbound path for the simulated process (normally MockNetworkDriver.send). */
  send: (workloadId: string, w: SimWrite) => boolean | void;
  /** Writes currently held by output commit (for backpressure). */
  held?: (workloadId: string) => number;
  /** Used to name TCP connections opened by cold starts. */
  nodeId?: string;
}

interface Image {
  seq: number;
  counter: number;
  sendLog: SimWrite[];
  conn: string;
}

/**
 * Mock of CRIU + an unmodified user process. The "process" increments a counter
 * every tick and writes it to an external DB through the netns. Its entire
 * memory state is that counter, so restores are exactly verifiable.
 */
export class MockCheckpointDriver implements CheckpointDriver {
  readonly name = 'mock-criu';
  private procs = new Map<string, SimProc>();
  private images = new Map<string, Image>();
  readonly specs = new Map<string, WorkloadSpec>();
  /** Workloads whose process is currently only reading (no writes, no dirty pages). */
  private idle = new Set<string>();
  /** Processes that died on their own (still listed until ngd kills/cleans them up). */
  private crashed = new Set<string>();
  private connSeq = 0;
  /** Gray-failure knob: >1 slows the process and inflates latency probes. */
  throttle = 1;
  /** Test knob: while set, applyDelta blocks on it with the image half-written (torn). */
  applyGate: Promise<void> | null = null;
  /** Test knob: the next N restores fail as if CRIU rejected the image (transient). */
  failRestores = 0;
  /** Next N final dumps fail like a CRIU TCP-repair error; the process keeps running (CRIU thaws it). */
  failFinalDumps = 0;
  private torn = new Set<string>();
  private tickMs: number;
  private baseLatencyMs: number;

  private clock: Clock;
  private opts: MockCheckpointOptions;

  constructor(clock: Clock, opts: MockCheckpointOptions) {
    this.clock = clock;
    this.opts = opts;
    this.tickMs = opts.tickMs ?? 100;
    this.baseLatencyMs = opts.baseLatencyMs ?? 8;
  }

  async check(): Promise<CapabilityReport> {
    return { ok: true, driver: this.name, details: { criu: 'mock', tcpEstablished: true, trackMem: true } };
  }
  async prepareStandby(spec: WorkloadSpec) {
    this.specs.set(spec.id, spec);
  }
  hasImage(workloadId: string) {
    return this.images.has(workloadId);
  }
  async coldStart(spec: WorkloadSpec) {
    this.specs.set(spec.id, spec);
    // A fresh process opens a NEW connection to the database (the old one, if any, is gone).
    this.startProc(spec, 0, 0, [], `${spec.id}/${this.opts.nodeId ?? 'node'}#${++this.connSeq}`);
  }
  async preDump(workloadId: string, opts?: DumpOptions): Promise<CheckpointDelta> {
    return this.dump(workloadId, false, opts);
  }
  async finalDump(workloadId: string, opts?: DumpOptions): Promise<CheckpointDelta> {
    return this.dump(workloadId, true, opts);
  }
  async applyDelta(delta: CheckpointDelta) {
    const { counter, sendLog, conn } = JSON.parse(delta.data) as { counter: number; sendLog?: SimWrite[]; conn?: string };
    if (this.applyGate) {
      // Like a real image directory mid-write: memory pages and cwd files from different checkpoints.
      this.torn.add(delta.workloadId);
      try {
        await this.applyGate;
      } finally {
        this.torn.delete(delta.workloadId);
      }
    }
    this.images.set(delta.workloadId, { seq: delta.seq, counter, sendLog: sendLog ?? [], conn: conn ?? `${delta.workloadId}/unknown` });
  }
  async restore(workloadId: string) {
    const img = this.images.get(workloadId);
    const spec = this.specs.get(workloadId);
    if (!img || !spec) throw new Error(`no image for ${workloadId}`);
    if (this.torn.has(workloadId)) throw new Error(`criu restore of ${workloadId} failed: File cwd/journal has bad size (torn image)`);
    if (this.failRestores > 0) {
      this.failRestores--;
      throw new Error(`criu restore of ${workloadId} failed (injected)`);
    }
    // TCP_REPAIR: the same connection continues at the checkpointed sequence numbers.
    this.startProc(spec, img.counter, img.seq, img.sendLog, img.conn, true);
    return { resumedFromSeq: img.seq };
  }
  dirtyPages(workloadId: string): number | null {
    const p = this.procs.get(workloadId);
    if (!p) return null;
    return p.counter - p.lastDumpCounter;
  }
  async kill(workloadId: string) {
    const p = this.procs.get(workloadId);
    if (p) this.clock.clear(p.timer);
    this.procs.delete(workloadId);
    this.crashed.delete(workloadId);
    this.images.delete(workloadId);
  }
  killAll() {
    for (const id of [...this.procs.keys()]) void this.kill(id);
    this.images.clear();
  }
  probeLatency(workloadId: string) {
    const p = this.procs.get(workloadId);
    if (!p?.running) return null;
    return Math.round(this.baseLatencyMs * this.throttle + (p.counter % 3));
  }
  nodeLatency() {
    return Math.round(4 * this.throttle);
  }

  exited(workloadId: string): boolean {
    return this.crashed.has(workloadId) && this.procs.has(workloadId);
  }
  /** Chaos: the user process dies on its own (segfault, OOM, uncaught exception). */
  crash(workloadId: string): boolean {
    const p = this.procs.get(workloadId);
    if (!p) return false;
    this.clock.clear(p.timer);
    p.running = false;
    this.crashed.add(workloadId);
    return true;
  }

  // ── introspection for the simulator/tests ──
  counterOf(workloadId: string): number | null {
    return this.procs.get(workloadId)?.counter ?? null;
  }
  isRunning(workloadId: string): boolean {
    return !!this.procs.get(workloadId)?.running;
  }
  imageOf(workloadId: string) {
    return this.images.get(workloadId) ?? null;
  }
  connOf(workloadId: string): string | null {
    return this.procs.get(workloadId)?.conn ?? null;
  }
  /** Number of live user processes on this host (0 CPU / 0 RAM when nothing runs). */
  processCount(): number {
    return this.procs.size;
  }
  /** Read-only phase knob: the process keeps running but stops writing (and dirtying pages). */
  setIdle(workloadId: string, idle: boolean) {
    if (idle) this.idle.add(workloadId);
    else this.idle.delete(workloadId);
  }

  private startProc(spec: WorkloadSpec, counter: number, dumpSeq: number, sendLog: SimWrite[], conn: string, retransmit = false) {
    const existing = this.procs.get(spec.id);
    if (existing) this.clock.clear(existing.timer);
    this.crashed.delete(spec.id);
    const p: SimProc = { spec, counter, conn, sendLog: [...sendLog], retransmit, running: true, timer: undefined, lastDumpCounter: counter, dumpSeq, credit: 0 };
    p.timer = this.clock.setInterval(() => this.step(p), this.tickMs);
    this.procs.set(spec.id, p);
  }

  private step(p: SimProc) {
    if (!p.running) return;
    if (p.retransmit) {
      // Restored TCP socket retransmits its unacknowledged write queue (receiver dedups by seq).
      p.retransmit = false;
      for (const w of p.sendLog) if (this.opts.send(p.spec.id, w) === false) p.retransmit = true;
    }
    if (this.idle.has(p.spec.id)) return;
    p.credit += 1 / Math.max(1, this.throttle);
    if (p.credit < 1) return;
    if ((this.opts.held?.(p.spec.id) ?? 0) >= MAX_HELD) return; // send() would block
    p.credit -= 1;
    p.counter++;
    const w: SimWrite = { workloadId: p.spec.id, counter: p.counter, at: this.clock.now(), conn: p.conn };
    p.sendLog.push(w);
    if (p.sendLog.length > SEND_BUFFER) p.sendLog.shift();
    // A segment dropped by a network-lock (e.g. an aborted pause) is retransmitted once it lifts.
    if (this.opts.send(p.spec.id, w) === false) p.retransmit = true;
  }

  private dump(workloadId: string, final: boolean, opts?: DumpOptions): CheckpointDelta {
    const p = this.procs.get(workloadId);
    if (!p) throw new Error(`no process for ${workloadId}`);
    if (this.crashed.has(workloadId)) throw new Error(`process of ${workloadId} has exited`);
    if (final && this.failFinalDumps > 0) {
      this.failFinalDumps--;
      throw new Error(`criu dump of ${workloadId} failed: Error (soccr/soccr.c:371): recv failed (1200, want 1128) (injected)`);
    }
    p.running = false; // frozen (cgroup freezer)
    opts?.onFrozen?.();
    const dirtyPages = 8 + (p.counter - p.lastDumpCounter) * 24;
    const bytes = Math.round(dirtyPages * 4096 * 0.42); // LZ4-ish ratio
    p.lastDumpCounter = p.counter;
    p.dumpSeq++;
    const delta: CheckpointDelta = {
      workloadId,
      seq: p.dumpSeq,
      bytes,
      durationMs: Math.max(1, Math.round(bytes / 250_000)),
      final,
      data: JSON.stringify({ counter: p.counter, sendLog: p.sendLog, conn: p.conn }),
    };
    if (final) this.clock.clear(p.timer);
    else p.running = true;
    return delta;
  }
}
