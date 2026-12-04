// Router high availability: several routers, one leader elected by majority vote (Raft).
//
//  - Every router keeps the full router state, replicated through the Raft log (replicated-store.ts).
//  - Only the leader runs a `Router` (watchdog, failover, API). It starts it once its Raft state
//    machine holds every committed entry, through the same reconcile path as a router restart,
//    and stops it the moment it stops being leader.
//  - Nothing leaves the leader before the state behind it is on a majority: calls to gateways,
//    agents and the floating-IP API wait for the Raft barrier, and so does every API answer.
//  - A node lease (heartbeat answer) is granted only under the Raft leader lease, so a leader that
//    lost its majority can no longer let a node send output while another leader fails it over.
//  - Followers forward API calls to the leader; agents list every router and try the next one.
import type http from 'node:http';
import { authorized, callJson, JsonRouter, RpcError, type Clock, type EventLog } from '@ngd/shared';
import { NotLeaderError, RaftNode, type AppendReq, type RaftTransport, type SnapshotReq, type VoteReq } from './raft.ts';
import { adoptPreHaState, hasPreHaState, ReplicatedRouterStore, SqliteRaftStorage } from './replicated-store.ts';
import type { Router } from './router.ts';
import type { RouterStateStore, RouterStore } from './store.ts';

/** Parse `r1=http://10.0.0.5:7300,r2=http://10.0.0.6:7300` (self included or not). */
export function parseRouterPeers(spec: string | undefined): Map<string, string> {
  const out = new Map<string, string>();
  for (const part of (spec ?? '').split(',').map((s) => s.trim()).filter(Boolean)) {
    const i = part.indexOf('=');
    const id = part.slice(0, i);
    const url = part.slice(i + 1).replace(/\/$/, '');
    if (i <= 0 || !/^[a-z0-9-]{1,63}$/.test(id) || !/^https?:\/\//.test(url)) throw new Error(`bad router peer "${part}" (want id=http://host:port)`);
    out.set(id, url);
  }
  return out;
}

/** Raft RPCs over the routers' own HTTP API (cluster-token authenticated). */
export class HttpRaftTransport implements RaftTransport {
  private peers: Map<string, string>;
  private timeoutMs: number;
  constructor(peers: Map<string, string>, timeoutMs: number) {
    this.peers = peers;
    this.timeoutMs = timeoutMs;
  }
  private url(id: string) {
    const u = this.peers.get(id);
    if (!u) throw new Error(`unknown router ${id}`);
    return u;
  }
  vote(to: string, req: VoteReq) {
    return callJson<ReturnType<RaftNode['handleVote']>>(this.url(to), 'POST', '/raft/vote', req, this.timeoutMs);
  }
  append(to: string, req: AppendReq) {
    return callJson<ReturnType<RaftNode['handleAppend']>>(this.url(to), 'POST', '/raft/append', req, this.timeoutMs);
  }
  snapshot(to: string, req: SnapshotReq) {
    return callJson<ReturnType<RaftNode['handleSnapshot']>>(this.url(to), 'POST', '/raft/snapshot', req, this.timeoutMs * 4);
  }
}

/** Every async method waits for `barrier()` first (nothing leaves before the state is replicated). */
export function gated<T extends object>(client: T, barrier: () => Promise<void>): T {
  return new Proxy(client, {
    get(target, prop, recv) {
      const v = Reflect.get(target, prop, recv) as unknown;
      if (typeof v !== 'function') return v;
      return async (...args: unknown[]) => {
        await barrier();
        return (v as (...a: unknown[]) => unknown).apply(target, args);
      };
    },
  });
}

export interface RouterHaOptions {
  id: string;
  /** Every router, this one included (id -> base URL). Empty or just self: a single router. */
  peers: Map<string, string>;
  local: RouterStore;
  clock: Clock;
  events: EventLog;
  /** Build the router for a new leadership term (wrap its clients with `gate`). */
  makeRouter: (store: RouterStateStore, gate: <T extends object>(c: T) => T) => Router;
  electionMinMs?: number;
  electionMaxMs?: number;
  heartbeatMs?: number;
  /**
   * Upgrade from a single router: this router's database holds state written without Raft; make it
   * the cluster's initial state. Every other router must start with `joining`.
   */
  adoptDb?: boolean;
  /** This router starts empty next to routers that hold the state: wait to be caught up, never campaign while empty. */
  joining?: boolean;
}

export class RouterHa {
  readonly id: string;
  readonly raft: RaftNode;
  readonly store: ReplicatedRouterStore;
  router: Router | null = null;
  private o: RouterHaOptions;
  private starting: Promise<void> | null = null;
  private retryMs: number;
  private log: ReturnType<EventLog['scope']>;

  constructor(o: RouterHaOptions) {
    this.o = o;
    this.id = o.id;
    this.log = o.events.scope('router-ha');
    const others = new Map([...o.peers].filter(([id]) => id !== o.id));
    if (o.peers.size && !o.peers.has(o.id)) throw new Error(`--id ${o.id} is not in the router peer list (${[...o.peers.keys()].join(', ')})`);
    if (others.size && hasPreHaState(o.local)) {
      if (!o.adoptDb) {
        throw new Error(
          `router ${o.id}: this database holds state from a router that ran without --routers. Raft does not know it, and an ` +
            'empty router elected leader would drop it. To upgrade: start this router with --adopt-db and every other ' +
            'router with --join (they start empty and are caught up from this one).',
        );
      }
      adoptPreHaState(o.local);
      this.log.warn('router.adopted_db', { id: o.id, note: 'pre-HA state is now the Raft snapshot at index 1; start the other routers with --join' });
    }
    this.store = new ReplicatedRouterStore(o.local);
    const electionMinMs = o.electionMinMs ?? 1500;
    this.retryMs = electionMinMs;
    this.raft = new RaftNode({
      id: o.id,
      peers: [...others.keys()],
      transport: new HttpRaftTransport(others, Math.max(200, Math.floor(electionMinMs / 2))),
      storage: new SqliteRaftStorage(o.local),
      stateMachine: this.store,
      clock: o.clock,
      electionMinMs,
      electionMaxMs: o.electionMaxMs ?? electionMinMs * 2,
      heartbeatMs: o.heartbeatMs ?? Math.max(50, Math.floor(electionMinMs / 6)),
      joining: !!o.joining,
      onChange: (s) => this.onChange(s),
      onError: (where, err) => this.log.error('raft.error', { where, error: (err as Error).message }),
    });
    this.store.attach(this.raft);
  }

  start() {
    this.raft.start();
    this.log.info('raft.started', { id: this.id, routers: [...this.o.peers.keys()], status: this.raft.status() });
  }

  stop() {
    this.router?.stop();
    this.router = null;
    this.raft.stop();
  }

  private onChange(s: { role: string; term: number; leaderId: string | null; ready: boolean }) {
    this.log.info('raft.role', { role: s.role, term: s.term, leaderId: s.leaderId, ready: s.ready });
    if (s.role === 'leader' && s.ready) {
      this.ensureRouter();
    } else if (this.router) {
      this.log.warn('router.leadership_lost', { term: s.term, leaderId: s.leaderId });
      this.router.stop();
      this.router = null;
      this.store.resetLeaderState();
    }
  }

  /**
   * Start a Router if this router leads (and is ready) and none runs or is starting. Called on every
   * role change and again whenever a start attempt ends: leadership may have been lost and regained
   * while a Router was starting, and no further role change would come to start the new one.
   */
  private ensureRouter() {
    if (this.router || this.starting || !this.raft.isLeader() || !this.raft.ready) return;
    this.starting = this.lead(this.raft.term).finally(() => {
      this.starting = null;
      this.ensureRouter();
    });
  }

  private async lead(term: number) {
    this.store.resetLeaderState();
    // The Router of this term writes and calls out only while this router leads this term.
    const r = this.o.makeRouter(this.store.forTerm(term), (c) => gated(c, () => this.store.barrierFor(term)));
    this.router = r;
    this.log.info('router.leading', { term });
    let failed = false;
    try {
      await r.start();
    } catch (err) {
      failed = true;
      this.log.error('router.start_failed', { term, error: (err as Error).message });
    }
    const stillLeading = this.raft.isLeader() && this.raft.term === term;
    if (failed || !stillLeading) {
      r.stop();
      if (this.router === r) this.router = null;
    }
    // A start that failed while this router still leads: retry (from ensureRouter) after a pause.
    if (failed && stillLeading) await new Promise<void>((res) => this.o.clock.setTimeout(res, this.retryMs));
  }

  /** This router may answer API calls and grant node leases right now. */
  canServe(): boolean {
    return !!this.router && this.raft.hasLeaderLease();
  }

  leaderUrl(): string | null {
    const l = this.raft.leaderId;
    return l && l !== this.id ? this.o.peers.get(l) ?? null : null;
  }

  status() {
    return { ...this.raft.status(), routers: [...this.o.peers.keys()], leaderUrl: this.leaderUrl(), serving: this.canServe() };
  }

  /** /raft/* endpoints (vote, append, snapshot) plus /raft/status. */
  raftRoutes(): JsonRouter {
    const num = (b: unknown, k: string) => typeof (b as Record<string, unknown>)?.[k] === 'number';
    const check = (b: unknown, keys: string[]) => {
      if (!b || typeof b !== 'object' || !keys.every((k) => num(b, k))) throw new RpcError(400, 'BAD_REQUEST', `raft request needs ${keys.join(', ')}`);
    };
    return new JsonRouter()
      .on('POST', '/raft/vote', ({ body }) => (check(body, ['term', 'lastLogIndex', 'lastLogTerm']), this.raft.handleVote(body as VoteReq)))
      .on('POST', '/raft/append', ({ body }) => (check(body, ['term', 'prevLogIndex', 'prevLogTerm', 'leaderCommit']), this.raft.handleAppend(body as AppendReq)))
      .on('POST', '/raft/snapshot', ({ body }) => (check(body, ['term', 'lastIndex', 'lastTerm']), this.raft.handleSnapshot(body as SnapshotReq)))
      .on('GET', '/raft/status', () => this.status());
  }

  /** HTTP entry point: Raft, health, then the router API (served here or forwarded to the leader). */
  async handle(api: JsonRouter, req: http.IncomingMessage, res: http.ServerResponse, raftApi: JsonRouter): Promise<void> {
    const path = new URL(req.url ?? '/', 'http://local').pathname;
    if (path.startsWith('/raft/')) {
      if (await raftApi.handle(req, res)) return;
      return sendJson(res, 404, { error: 'NOT_FOUND' });
    }
    if (path === '/healthz') return sendJson(res, 200, { ok: true, ready: this.canServe(), role: this.raft.role, term: this.raft.term, leaderId: this.raft.leaderId });
    if (this.canServe()) {
      if (await api.handle(req, res)) return;
      return sendJson(res, 404, { error: 'NOT_FOUND', message: `${req.method} ${req.url}` });
    }
    if (!authorized(req.headers.authorization)) return sendJson(res, 401, { error: 'UNAUTHORIZED', message: 'missing or wrong cluster token (NGD_CLUSTER_TOKEN)' });
    const leader = this.leaderUrl();
    if (!leader || req.headers['x-ngd-forwarded']) {
      return sendJson(res, 503, { error: 'NO_LEADER', message: `router ${this.id} is ${this.raft.role} in term ${this.raft.term}; no leader is serving yet`, leaderId: this.raft.leaderId });
    }
    await forward(leader, req, res);
  }
}

function sendJson(res: http.ServerResponse, status: number, body: unknown) {
  const s = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(s) });
  res.end(s);
}

/** Proxy one API call to the leader (one hop: the leader never forwards again). */
async function forward(leader: string, req: http.IncomingMessage, res: http.ServerResponse) {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  const headers: Record<string, string> = { 'x-ngd-forwarded': '1' };
  for (const h of ['authorization', 'content-type']) {
    const v = req.headers[h];
    if (typeof v === 'string') headers[h] = v;
  }
  try {
    const r = await fetch(leader + (req.url ?? '/'), {
      method: req.method,
      headers,
      body: chunks.length && req.method !== 'GET' && req.method !== 'HEAD' ? Buffer.concat(chunks) : undefined,
      signal: AbortSignal.timeout(60_000),
    });
    const body = Buffer.from(await r.arrayBuffer());
    res.writeHead(r.status, { 'content-type': r.headers.get('content-type') ?? 'application/json', 'content-length': body.length });
    res.end(body);
  } catch (err) {
    sendJson(res, 503, { error: 'UNREACHABLE', message: `leader ${leader}: ${(err as Error).message}` });
  }
}

export { NotLeaderError };
