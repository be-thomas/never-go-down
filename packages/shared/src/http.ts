// Minimal JSON-over-HTTP server/client used by router, agent and gateway.
import { createHash, timingSafeEqual } from 'node:crypto';
import http from 'node:http';
import { RpcError } from './rpc.ts';

/**
 * Cluster token (NGD_CLUSTER_TOKEN): when set, every ngd control API (router, agent, gateway)
 * requires `Authorization: Bearer <token>` and every ngd client sends it. Only `/healthz` stays
 * open. Without it the APIs are open, which is only acceptable on an isolated dev network:
 * `POST /workloads` runs an arbitrary command as root.
 */
export const clusterToken = (): string | undefined => process.env.NGD_CLUSTER_TOKEN || undefined;
export const authHeaders = (): Record<string, string> => {
  const t = clusterToken();
  return t ? { authorization: `Bearer ${t}` } : {};
};
const digest = (s: string) => createHash('sha256').update(s).digest();
/** Constant-time check of an `Authorization` header against the cluster token (true when none is set). */
export function authorized(header: string | undefined, token = clusterToken()): boolean {
  if (!token) return true;
  const m = /^Bearer (.+)$/.exec(header ?? '');
  return !!m && timingSafeEqual(digest(m[1]!), digest(token));
}

export type Handler = (ctx: { params: Record<string, string>; body: unknown; query: URLSearchParams }) => Promise<unknown> | unknown;

interface Route {
  method: string;
  parts: string[];
  handler: Handler;
}

export class JsonRouter {
  private routes: Route[] = [];

  on(method: string, path: string, handler: Handler): this {
    this.routes.push({ method, parts: path.split('/').filter(Boolean), handler });
    return this;
  }

  private match(method: string, pathname: string): { route: Route; params: Record<string, string> } | null {
    const segs = pathname.split('/').filter(Boolean);
    for (const route of this.routes) {
      if (route.method !== method || route.parts.length !== segs.length) continue;
      const params: Record<string, string> = {};
      let ok = true;
      for (let i = 0; i < segs.length; i++) {
        const p = route.parts[i]!;
        if (p.startsWith(':')) params[p.slice(1)] = decodeURIComponent(segs[i]!);
        else if (p !== segs[i]) {
          ok = false;
          break;
        }
      }
      if (ok) return { route, params };
    }
    return null;
  }

  /** Returns true if the request was handled. */
  async handle(req: http.IncomingMessage, res: http.ServerResponse): Promise<boolean> {
    const url = new URL(req.url ?? '/', 'http://local');
    const m = this.match(req.method ?? 'GET', url.pathname);
    if (!m) return false;
    if (url.pathname !== '/healthz' && !authorized(req.headers.authorization)) {
      send(res, 401, { error: 'UNAUTHORIZED', message: 'missing or wrong cluster token (NGD_CLUSTER_TOKEN)' });
      return true;
    }
    try {
      const body = await readJson(req);
      const out = await m.route.handler({ params: m.params, body, query: url.searchParams });
      send(res, 200, out ?? { ok: true });
    } catch (err) {
      if (err instanceof RpcError) send(res, err.status, { error: err.code, message: err.message });
      else send(res, 500, { error: 'INTERNAL', message: (err as Error).message });
    }
    return true;
  }

  listen(port: number, host = '127.0.0.1', fallback?: http.RequestListener): Promise<http.Server> {
    const server = http.createServer(async (req, res) => {
      if (await this.handle(req, res)) return;
      if (fallback) return fallback(req, res);
      send(res, 404, { error: 'NOT_FOUND', message: `${req.method} ${req.url}` });
    });
    return new Promise((resolve) => server.listen(port, host, () => resolve(server)));
  }
}

function send(res: http.ServerResponse, status: number, body: unknown) {
  const s = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(s) });
  res.end(s);
}

async function readJson(req: http.IncomingMessage): Promise<unknown> {
  if (req.method === 'GET' || req.method === 'HEAD') return undefined;
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const c of req) {
    size += (c as Buffer).length;
    if (size > 32 * 1024 * 1024) throw new RpcError(413, 'TOO_LARGE', 'body too large');
    chunks.push(c as Buffer);
  }
  if (!size) return undefined;
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new RpcError(400, 'BAD_JSON', 'invalid JSON body');
  }
}

/** JSON fetch with timeout; maps non-2xx and network errors to RpcError. */
export async function callJson<T>(base: string, method: string, path: string, body?: unknown, timeoutMs = 5000): Promise<T> {
  let res: Response;
  try {
    res = await fetch(base.replace(/\/$/, '') + path, {
      method,
      headers: { ...authHeaders(), ...(body === undefined ? {} : { 'content-type': 'application/json' }) },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    throw new RpcError(503, 'UNREACHABLE', `${method} ${base}${path}: ${(err as Error).message}`);
  }
  const text = await res.text();
  const data = text ? JSON.parse(text) : undefined;
  if (!res.ok) throw new RpcError(res.status, data?.error ?? 'HTTP_ERROR', data?.message ?? `HTTP ${res.status}`);
  return data as T;
}
