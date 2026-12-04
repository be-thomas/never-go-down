import type http from 'node:http';
import { WebSocketServer } from 'ws';
import {
  authorized,
  badRequest,
  callJson,
  JsonRouter,
  notFound,
  parseHeartbeat,
  RpcError,
  requireFields,
  type AgentClient,
  type AgentInventory,
  type Assignment,
  type DrainRequest,
  type DrainResult,
  type EventLog,
  type FenceRequest,
  type HeartbeatResponse,
  type NodeRef,
  type PauseRequest,
  type PauseResult,
  type PromoteRequest,
  type PromoteResult,
  type ProvisionRequest,
  type ResumeRequest,
  type ResumeResult,
  type RouterClient,
  type TelemetryHeartbeat,
} from '@ngd/shared';
import { NotLeaderError } from './raft.ts';
import type { Router } from './router.ts';

/**
 * Router control API. Router is passed as a getter so a restarted instance can be swapped in.
 * `after` runs after every handler, before the answer is sent (router HA: wait until the state the
 * answer reflects is replicated to a majority of routers).
 *
 * A router that stops leading mid-request answers 503 NOT_LEADER (not 500): callers that list several
 * routers move on to the next one on a 503.
 */
export function routerRoutes(get: () => Router, opts: { after?: () => Promise<void> } = {}): JsonRouter {
  const r = new JsonRouter();
  const on = r.on.bind(r);
  const after = opts.after;
  r.on = (method, path, handler) =>
    on(method, path, async (ctx) => {
      try {
        const out = await handler(ctx);
        if (after) await after();
        return out;
      } catch (err) {
        if (err instanceof NotLeaderError) throw new RpcError(503, 'NOT_LEADER', err.message);
        throw err;
      }
    });
  return r
    .on('POST', '/workloads', ({ body }) => get().deploy(body))
    .on('GET', '/workloads', () => get().snapshot().workloads)
    .on('GET', '/workloads/:id', ({ params }) => {
      const w = get().snapshot().workloads.find((x) => x.spec.id === params.id);
      if (!w) throw notFound(`workload ${params.id}`);
      return w;
    })
    .on('PATCH', '/workloads/:id', ({ params, body }) => get().update(params.id!, (body ?? {}) as { redundancy?: number; maxDelayMs?: number }))
    .on('POST', '/workloads/:id/handoff', async ({ params, body }) => {
      const { nodeId } = requireFields<{ nodeId: string }>(body, { nodeId: 'string' });
      await get().requestHandoff(params.id!, nodeId);
      return { ok: true };
    })
    .on('POST', '/workloads/:id/evict', async ({ params, body }) => {
      const b = requireFields<{ standbyNodeId: string; fromNodeId: string; epoch: number }>(body, { standbyNodeId: 'string', fromNodeId: 'string', epoch: 'number' });
      await get().evictStandby({ ...b, workloadId: params.id! });
      return { ok: true };
    })
    .on('POST', '/workloads/:id/pause', ({ params }) => get().pause(params.id!))
    .on('POST', '/workloads/:id/release', ({ params }) => get().release(params.id!))
    .on('POST', '/workloads/:id/resume', ({ params, body }) => {
      const on = (body as { on?: unknown } | undefined)?.on;
      if (on !== undefined && typeof on !== 'string') throw badRequest('on must be a node id');
      return get().resume(params.id!, { on });
    })
    .on('POST', '/workloads/:id/move', ({ params, body }) => {
      const { to } = requireFields<{ to: string }>(body, { to: 'string' });
      return get().move(params.id!, { to });
    })
    .on('POST', '/nodes/heartbeat', ({ body }) => get().heartbeat(parseHeartbeat(body)))
    .on('POST', '/nodes/mesh-key', ({ body }) => {
      const b = requireFields<{ nodeId: string; publicKey: string }>(body, { nodeId: 'string', publicKey: 'string' });
      if (!/^[a-z0-9-]{1,63}$/.test(b.nodeId)) throw badRequest('bad nodeId');
      if (!/^[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$/.test(b.publicKey)) throw badRequest('publicKey must be a WireGuard public key');
      return get().publishMeshKey(b.nodeId, b.publicKey);
    })
    .on('GET', '/nodes/mesh-keys', () => get().meshKeys())
    .on('GET', '/nodes', () => get().snapshot().nodes)
    .on('GET', '/cluster', () => get().snapshot())
    .on('GET', '/healthz', () => ({ ok: true, ready: get().isReady }));
}

/** Streams structured events over WebSocket at ws://host/events. */
export function attachEventStream(server: http.Server, events: EventLog, path = '/events'): WebSocketServer {
  // Same cluster token as the JSON API (header, or ?token= for browsers that cannot set headers).
  const wss = new WebSocketServer({ server, path, verifyClient: ({ req }: { req: http.IncomingMessage }) => authorized(req.headers.authorization ?? (new URL(req.url ?? '/', 'http://x').searchParams.get('token') ? `Bearer ${new URL(req.url ?? '/', 'http://x').searchParams.get('token')}` : undefined)) });
  wss.on('connection', (ws) => {
    for (const e of events.recent().slice(-200)) ws.send(JSON.stringify(e));
    const off = events.subscribe((e) => ws.readyState === ws.OPEN && ws.send(JSON.stringify(e)));
    ws.on('close', off);
  });
  return wss;
}

export class HttpAgentClient implements AgentClient {
  private timeoutMs: number;
  constructor(timeoutMs = 5000) {
    this.timeoutMs = timeoutMs;
  }
  inventory(n: NodeRef) {
    return callJson<AgentInventory>(n.address, 'GET', '/agent/inventory', undefined, this.timeoutMs);
  }
  async provision(n: NodeRef, req: ProvisionRequest) {
    await callJson(n.address, 'POST', '/agent/provision', req, this.timeoutMs);
  }
  promote(n: NodeRef, req: PromoteRequest) {
    return callJson<PromoteResult>(n.address, 'POST', '/agent/promote', req, this.timeoutMs);
  }
  drain(n: NodeRef, req: DrainRequest) {
    return callJson<DrainResult>(n.address, 'POST', '/agent/drain', req, this.timeoutMs);
  }
  async fence(n: NodeRef, req: FenceRequest) {
    await callJson(n.address, 'POST', '/agent/fence', req, this.timeoutMs);
  }
  async assign(n: NodeRef, assignments: Assignment[]) {
    await callJson(n.address, 'POST', '/agent/assign', { assignments }, this.timeoutMs);
  }
  pause(n: NodeRef, req: PauseRequest) {
    return callJson<PauseResult>(n.address, 'POST', '/agent/pause', req, this.timeoutMs * 6);
  }
  resume(n: NodeRef, req: ResumeRequest) {
    return callJson<ResumeResult>(n.address, 'POST', '/agent/resume', req, this.timeoutMs * 6);
  }
}

/**
 * Agent -> router. Takes one router URL or several (comma-separated, router HA): calls go to the
 * last router that answered, and move on to the next one when a router is unreachable, has no
 * leader, or is not serving (503). Followers forward to the leader, so any live router works.
 */
export class HttpRouterClient implements RouterClient {
  private bases: string[];
  private cur = 0;
  private timeoutMs: number;

  constructor(base: string | string[], timeoutMs = 5000) {
    this.bases = (Array.isArray(base) ? base : base.split(',')).map((b) => b.trim()).filter(Boolean);
    if (!this.bases.length) throw new Error('HttpRouterClient: no router URL');
    this.timeoutMs = timeoutMs;
  }
  get base(): string {
    return this.bases[this.cur]!;
  }
  private async call<T>(method: string, path: string, body: unknown, timeoutMs: number): Promise<T> {
    let last: unknown;
    for (let i = 0; i < this.bases.length; i++) {
      const at = (this.cur + i) % this.bases.length;
      try {
        const out = await callJson<T>(this.bases[at]!, method, path, body, timeoutMs);
        this.cur = at;
        return out;
      } catch (err) {
        last = err;
        if (!(err instanceof RpcError) || err.status !== 503) throw err;
      }
    }
    throw last;
  }
  heartbeat(hb: TelemetryHeartbeat) {
    return this.call<HeartbeatResponse>('POST', '/nodes/heartbeat', hb, this.timeoutMs);
  }
  async evictStandby(req: { workloadId: string; standbyNodeId: string; fromNodeId: string; epoch: number }) {
    await this.call('POST', `/workloads/${encodeURIComponent(req.workloadId)}/evict`, req, this.timeoutMs);
  }
  async requestHandoff(workloadId: string, fromNodeId: string) {
    await this.call('POST', `/workloads/${encodeURIComponent(workloadId)}/handoff`, { nodeId: fromNodeId }, this.timeoutMs * 4);
  }
}
