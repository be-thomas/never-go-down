import { Agent, MockCheckpointDriver, MockNetworkDriver, type AgentConfig, type SimWrite } from '@ngd/agent';
import { Gateway, MockFirewallDriver, type EgressPacket } from '@ngd/gateway';
import { Router, RouterStore, type RouterConfig } from '@ngd/router';
import {
  Ev,
  EventLog,
  MemoryObjectStore,
  ReplicaState,
  SimNetwork,
  unreachable,
  WorkloadPhase,
  type ObjectStore,
  type AgentClient,
  type Clock,
  type GatewayClient,
  type NodeRef,
  type PeerClient,
  type PauseRequest,
  type PromoteRequest,
  type ResumeRequest,
  type RouterClient,
} from '@ngd/shared';

export interface SimNodeSpec {
  id: string;
  provider: string;
  region: string;
  platform?: string;
}

export const DEFAULT_TOPOLOGY: SimNodeSpec[] = [
  { id: 'hz-nbg1', provider: 'hetzner', region: 'nbg1' },
  { id: 'hz-hel1', provider: 'hetzner', region: 'hel1' },
  { id: 'ovh-gra', provider: 'ovh', region: 'gra' },
  { id: 'hz-fsn1', provider: 'hetzner', region: 'fsn1' },
  { id: 'ovh-bhs', provider: 'ovh', region: 'bhs' },
];

export interface DbRow {
  counter: number;
  nodeId: string;
  epoch: number;
  at: number;
  conn: string;
}

export interface DbAnalysis {
  rows: number;
  maxCounter: number;
  /** Same counter written twice with DIFFERENT content (state rollback → replayed side effect). */
  duplicates: number;
  /** Byte-identical retransmissions, discarded like TCP does by sequence number. */
  retransmits: number;
  /** Counter jumped forward (lost side effect). */
  gaps: number;
  /** A write from an older epoch landed after a newer epoch had written: split brain. */
  epochRegressions: number;
  /** More than one node wrote under the same epoch: split brain. */
  multiWriterEpochs: number;
  writers: Array<{ nodeId: string; epoch: number; rows: number }>;
  /** Distinct TCP connections the workload used. 1 = never reconnected (sockets survived every failover/pause). */
  connections: number;
}

/** The "external Postgres" the unmodified workload writes to, seen through the gateway's static IP. */
export class SimDatabase {
  readonly rows = new Map<string, DbRow[]>();
  private delivered = new Map<string, Set<string>>();
  private retx = new Map<string, number>();

  insert(pkt: EgressPacket, at: number) {
    const w = pkt.payload as SimWrite;
    const ids = this.delivered.get(pkt.workloadId) ?? new Set<string>();
    this.delivered.set(pkt.workloadId, ids);
    const id = `${w.counter}@${w.at}`;
    if (ids.has(id)) {
      this.retx.set(pkt.workloadId, (this.retx.get(pkt.workloadId) ?? 0) + 1);
      return;
    }
    ids.add(id);
    let list = this.rows.get(pkt.workloadId);
    if (!list) this.rows.set(pkt.workloadId, (list = []));
    list.push({ counter: w.counter, nodeId: pkt.nodeId, epoch: pkt.epoch, at, conn: w.conn });
  }

  analyze(workloadId: string): DbAnalysis {
    const rows = this.rows.get(workloadId) ?? [];
    const seen = new Set<number>();
    const epochWriters = new Map<number, Set<string>>();
    const writers = new Map<string, { nodeId: string; epoch: number; rows: number }>();
    let duplicates = 0;
    let gaps = 0;
    let maxCounter = 0;
    let maxEpoch = -1;
    let epochRegressions = 0;
    for (const r of rows) {
      if (seen.has(r.counter)) duplicates++;
      else if (seen.size > 0 && r.counter > maxCounter + 1) gaps++;
      seen.add(r.counter);
      maxCounter = Math.max(maxCounter, r.counter);
      if (r.epoch < maxEpoch) epochRegressions++;
      maxEpoch = Math.max(maxEpoch, r.epoch);
      const s = epochWriters.get(r.epoch) ?? new Set();
      s.add(r.nodeId);
      epochWriters.set(r.epoch, s);
      const k = `${r.nodeId}@${r.epoch}`;
      const wr = writers.get(k) ?? { nodeId: r.nodeId, epoch: r.epoch, rows: 0 };
      wr.rows++;
      writers.set(k, wr);
    }
    const multiWriterEpochs = [...epochWriters.values()].filter((s) => s.size > 1).length;
    const connections = new Set(rows.map((r) => r.conn)).size;
    return { rows: rows.length, maxCounter, duplicates, retransmits: this.retx.get(workloadId) ?? 0, gaps, epochRegressions, multiWriterEpochs, writers: [...writers.values()], connections };
  }
}

export interface SimNode {
  spec: SimNodeSpec;
  agent: Agent;
  checkpoint: MockCheckpointDriver;
  network: MockNetworkDriver;
  crashed: boolean;
}

export interface SimClusterOptions {
  clock: Clock;
  topology?: SimNodeSpec[];
  routerConfig?: Partial<RouterConfig>;
  agentConfig?: Partial<AgentConfig>;
  /** SQLite path for router state (":memory:" by default; shared across router restarts). */
  dbPath?: string;
  events?: EventLog;
  processTickMs?: number;
}

export interface SimHooks {
  /** Runs on the router->agent PROMOTE path, after the gateway fence. Tests use it to crash the router mid-failover. */
  beforePromote?: (nodeId: string, req: PromoteRequest) => Promise<void> | void;
  /** Runs on the router->agent PAUSE path, after the gateway network-lock. */
  beforePause?: (nodeId: string, req: PauseRequest) => Promise<void> | void;
  /** Runs on the router->agent RESUME path, after the gateway fence admitted the target. */
  beforeResume?: (nodeId: string, req: ResumeRequest) => Promise<void> | void;
}

/**
 * A complete ngd cluster in one process: real Router, Gateway and Agent logic
 * wired through a partitionable SimNetwork, with mock CRIU/netns drivers.
 */
export class SimCluster {
  readonly clock: Clock;
  readonly events: EventLog;
  readonly net = new SimNetwork();
  readonly firewall = new MockFirewallDriver();
  readonly gateway: Gateway;
  readonly db = new SimDatabase();
  /** Object storage for paused workloads (S3/R2 stand-in), reachable as the `objstore` endpoint. */
  readonly objects = new MemoryObjectStore();
  /** Simulated provider floating IPs: workload -> node its address is routed to. */
  readonly floating = new Map<string, string>();
  readonly store: RouterStore;
  readonly nodes = new Map<string, SimNode>();
  readonly hooks: SimHooks = {};
  router: Router;
  routerGeneration = 1;
  private opts: SimClusterOptions;

  constructor(opts: SimClusterOptions) {
    this.opts = opts;
    this.clock = opts.clock;
    this.events = opts.events ?? new EventLog(opts.clock);
    this.gateway = new Gateway(this.clock, this.events, this.firewall, (pkt) => this.db.insert(pkt, this.clock.now()));
    this.store = new RouterStore(opts.dbPath ?? ':memory:');
    this.router = this.newRouter();
  }

  async start(): Promise<void> {
    await this.router.start();
    for (const spec of this.opts.topology ?? DEFAULT_TOPOLOGY) await this.addNode(spec);
  }

  stop(): void {
    this.router.stop();
    for (const n of this.nodes.values()) {
      n.agent.stop();
      n.checkpoint.killAll();
    }
  }

  private newRouter(): Router {
    return new Router({
      clock: this.clock,
      events: this.events,
      store: this.store,
      agents: this.agentClient(),
      gateway: this.gatewayClient('router'),
      objectStore: this.objectClient('router'),
      floatingIp: {
        name: 'sim-floating-ip',
        assign: (req) => this.net.call('router', 'provider', () => void this.floating.set(req.workloadId, req.nodeId)),
      },
      config: this.opts.routerConfig,
    });
  }

  // ───────────────────────────── in-process transports ─────────────────────────────

  private agentOf(id: string): Agent {
    const n = this.nodes.get(id);
    if (!n || n.crashed) throw unreachable('router', id);
    return n.agent;
  }

  private agentClient(): AgentClient {
    const call = <T>(node: NodeRef, fn: (a: Agent) => Promise<T> | T) => this.net.call('router', node.id, () => fn(this.agentOf(node.id)));
    return {
      inventory: (n) => call(n, (a) => a.inventory()),
      provision: (n, req) => call(n, (a) => a.provision(structuredClone(req))),
      promote: async (n, req) => {
        await this.hooks.beforePromote?.(n.id, req);
        return call(n, (a) => a.promote(structuredClone(req)));
      },
      drain: (n, req) => call(n, (a) => a.drain(req)),
      fence: (n, req) => call(n, (a) => a.fence(req)),
      assign: (n, list) => call(n, (a) => a.assign(structuredClone(list))),
      pause: async (n, req) => {
        await this.hooks.beforePause?.(n.id, req);
        return call(n, (a) => a.pause(structuredClone(req)));
      },
      resume: async (n, req) => {
        await this.hooks.beforeResume?.(n.id, req);
        return call(n, (a) => a.resume(structuredClone(req)));
      },
    };
  }

  private objectClient(from: string): ObjectStore {
    return {
      name: 'sim-object-store',
      put: (k, d) => this.net.call(from, 'objstore', () => this.objects.put(k, d)),
      get: (k) => this.net.call(from, 'objstore', () => this.objects.get(k)),
      delete: (k) => this.net.call(from, 'objstore', () => this.objects.delete(k)),
    };
  }

  private gatewayClient(from: string): GatewayClient {
    return {
      fence: (req) => this.net.call(from, 'gateway', () => this.gateway.fence(req)),
      state: (wid) => this.net.call(from, 'gateway', () => this.gateway.state(wid)),
      list: () => this.net.call(from, 'gateway', () => this.gateway.list()),
    };
  }

  private routerClient(from: string): RouterClient {
    return {
      heartbeat: (hb) => this.net.call(from, 'router', () => this.router.heartbeat(structuredClone(hb))),
      requestHandoff: (wid, nodeId) => this.net.call(from, 'router', () => this.router.requestHandoff(wid, nodeId)),
      evictStandby: (req) => this.net.call(from, 'router', () => this.router.evictStandby(req)),
    };
  }

  private peerClient(from: string): PeerClient {
    return {
      pushDelta: (to, push) =>
        this.net.call(from, to, () => {
          const n = this.nodes.get(to);
          if (!n || n.crashed) throw unreachable(from, to);
          return n.agent.receiveDelta(structuredClone(push));
        }),
    };
  }

  // ───────────────────────────── topology ─────────────────────────────

  async addNode(spec: SimNodeSpec): Promise<SimNode> {
    const old = this.nodes.get(spec.id);
    if (old && !old.crashed) throw new Error(`node ${spec.id} already running`);
    this.net.setDown(spec.id, false);
    const network = new MockNetworkDriver(spec.id, (pkt) => {
      this.net.send(spec.id, 'gateway', () => this.gateway.egress(pkt));
    });
    const checkpoint = new MockCheckpointDriver(this.clock, { nodeId: spec.id, tickMs: this.opts.processTickMs ?? 100, send: (wid, w) => network.send(wid, w), held: (wid) => network.held(wid) });
    const agent = new Agent({
      nodeId: spec.id,
      provider: spec.provider,
      region: spec.region,
      platform: spec.platform,
      address: `sim://${spec.id}`,
      clock: this.clock,
      events: this.events,
      checkpoint,
      network,
      router: this.routerClient(spec.id),
      peers: this.peerClient(spec.id),
      gateway: this.gatewayClient(spec.id),
      objectStore: this.objectClient(spec.id),
      config: this.opts.agentConfig,
    });
    const node: SimNode = { spec, agent, checkpoint, network, crashed: false };
    this.nodes.set(spec.id, node);
    await agent.start();
    return node;
  }

  // ───────────────────────────── chaos ─────────────────────────────

  private chaos(action: string, fields: Record<string, unknown>) {
    this.events.emit('warn', 'chaos', Ev.CHAOS, { action, ...fields });
  }

  /** Hard crash: power loss. No goodbye, processes and in-memory state vanish. */
  hammer(nodeId: string) {
    const n = this.nodes.get(nodeId);
    if (!n || n.crashed) return;
    this.chaos('hammer_smash', { nodeId });
    n.crashed = true;
    n.agent.stop();
    n.checkpoint.killAll();
    this.net.setDown(nodeId, true);
  }

  /** SIGTERM: graceful drain + handoff with a 0ms state gap, then the node leaves. */
  async graceful(nodeId: string) {
    const n = this.nodes.get(nodeId);
    if (!n || n.crashed) return;
    this.chaos('graceful_shutdown', { nodeId });
    await n.agent.shutdown();
    n.crashed = true;
    this.net.setDown(nodeId, true);
  }

  /** Gray failure: node stays up but crawls (latency × factor). factor=1 restores. */
  throttle(nodeId: string, factor: number) {
    const n = this.nodes.get(nodeId);
    if (!n) return;
    this.chaos('gray_failure_throttle', { nodeId, factor });
    n.checkpoint.throttle = factor;
  }

  partition(a: string, b: string) {
    this.chaos('partition', { a, b });
    this.net.partition(a, b);
  }

  heal(a: string, b: string) {
    this.chaos('heal_partition', { a, b });
    this.net.heal(a, b);
  }

  /** Cut a node off from the router only (it can still reach peers and the gateway). */
  partitionFromRouter(nodeId: string) {
    this.partition(nodeId, 'router');
  }

  /** Bring a crashed node back as a fresh, empty host. */
  async revive(nodeId: string) {
    const n = this.nodes.get(nodeId);
    if (!n || !n.crashed) return;
    this.chaos('revive_node', { nodeId });
    await this.addNode(n.spec);
  }

  /** The workload's own process dies on whichever node runs it (app crash, not a host failure). */
  crashWorkload(workloadId: string): string | null {
    for (const n of this.nodes.values()) {
      if (!n.crashed && n.agent.replicaState(workloadId) === ReplicaState.ACTIVE && n.checkpoint.crash(workloadId)) {
        this.chaos('workload_crash', { workloadId, nodeId: n.spec.id });
        return n.spec.id;
      }
    }
    return null;
  }

  /** Kill the router process. Agents keep running their workloads. */
  killRouter() {
    this.chaos('router_kill', { generation: this.routerGeneration });
    this.router.stop();
    this.net.setDown('router', true);
  }

  /** Start a fresh router process on the same SQLite state; it reconciles inventory first. */
  async startRouter() {
    this.routerGeneration++;
    this.router = this.newRouter();
    this.net.setDown('router', false);
    this.chaos('router_start', { generation: this.routerGeneration });
    await this.router.start();
  }

  /** `ngd pause` from the CLI/dashboard. */
  async pause(workloadId: string) {
    this.chaos('pause', { workloadId });
    return this.router.pause(workloadId);
  }

  /** `ngd resume [--on node]`. */
  async resume(workloadId: string, on?: string) {
    this.chaos('resume', { workloadId, nodeId: on ?? null });
    return this.router.resume(workloadId, { on });
  }

  /** `ngd move --to node`. */
  async move(workloadId: string, to: string) {
    this.chaos('move', { workloadId, nodeId: to });
    return this.router.move(workloadId, { to });
  }

  /** Live user processes of a workload across the whole cluster (0 while paused). */
  processesOf(workloadId: string): number {
    let n = 0;
    for (const node of this.nodes.values()) if (!node.crashed && node.checkpoint.counterOf(workloadId) !== null) n++;
    return n;
  }

  // ───────────────────────────── invariants ─────────────────────────────

  /** Replicas that are executing AND whose packets the gateway would accept right now. */
  egressCapable(workloadId: string): string[] {
    const out: string[] = [];
    for (const n of this.nodes.values()) {
      if (n.crashed) continue;
      const st = n.agent.replicaState(workloadId);
      const ep = n.agent.replicaEpoch(workloadId);
      if (st === ReplicaState.ACTIVE && ep !== null && n.checkpoint.isRunning(workloadId) && this.gateway.allows(workloadId, n.spec.id, ep)) out.push(n.spec.id);
    }
    return out;
  }

  /** Throws if any architectural safety invariant is violated. */
  assertInvariants(): void {
    for (const wid of this.router.workloads.keys()) {
      const cap = this.egressCapable(wid);
      if (cap.length > 1) throw new Error(`SPLIT BRAIN: ${wid} egress-capable on ${cap.join(', ')}`);
      // The provider must route the workload's address to whoever the gateway lets out.
      if (cap.length === 1 && this.floating.get(wid) !== cap[0]) throw new Error(`FLOATING IP of ${wid} is at ${this.floating.get(wid)} but ${cap[0]} is the admitted ACTIVE`);
      const a = this.db.analyze(wid);
      if (a.epochRegressions > 0) throw new Error(`SPLIT BRAIN: ${wid} stale-epoch write reached the database (${a.epochRegressions})`);
      if (a.multiWriterEpochs > 0) throw new Error(`SPLIT BRAIN: ${wid} two nodes wrote under one epoch`);
      const w = this.router.workloads.get(wid);
      if (w?.phase === WorkloadPhase.PAUSED && !this.net.isDown('router')) {
        if (cap.length > 0) throw new Error(`PAUSED ${wid} can still egress from ${cap.join(', ')}`);
        if (!w.snapshot) throw new Error(`PAUSED ${wid} has no snapshot`);
      }
    }
  }

  /** Actual (agent-side) ACTIVE replicas of a workload. */
  activeNodes(workloadId: string): string[] {
    return [...this.nodes.values()].filter((n) => !n.crashed && n.agent.replicaState(workloadId) === ReplicaState.ACTIVE).map((n) => n.spec.id);
  }
}
