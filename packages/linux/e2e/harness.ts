// Shared driver for the real-cluster e2e suites (docker-compose.cluster.yml). Runs on the
// developer machine but only drives `docker` and HTTP: every privileged action (nft, tc, kill)
// happens inside the containers.
import { execFileSync } from 'node:child_process';

/** Every router (router HA). `api()` uses the first one that answers; followers forward to the leader. */
export const ROUTERS = (process.env.NGD_E2E_ROUTERS ?? process.env.NGD_E2E_ROUTER ?? 'http://127.0.0.1:17300,http://127.0.0.1:17301,http://127.0.0.1:17302').split(',');
export const ROUTER = ROUTERS[0]!;
/** Router containers, in the same order as ROUTERS. */
export const ROUTER_SVCS = ['control', 'control-2', 'control-3'] as const;
export const EDGE_STATS = process.env.NGD_E2E_EDGE_STATS ?? 'http://127.0.0.1:17001/stats';
export const PROJECT = 'ngd-cluster';
export const NODES = ['node-1', 'node-2', 'node-3'] as const;
export const EDGE_IP = '172.31.0.100';
export const ROUTER_IP = '172.31.0.5';
export const ROUTER_IPS = ['172.31.0.5', '172.31.0.6', '172.31.0.7'];

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export const log = (event: string, fields: Record<string, unknown> = {}) => console.log(JSON.stringify({ event, ...fields }));
export const docker = (...args: string[]) => execFileSync('docker', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
export const container = (svc: string) => `${PROJECT}-${svc}-1`;
export const sh = (svc: string, script: string) => docker('exec', container(svc), 'sh', '-c', script);
/**
 * Power loss of node containers: pull the cable (every link of the container's own netns down),
 * then SIGKILL everything. A bare `docker kill` is not power loss: the node's named namespaces
 * live in the container's /run/netns, so the kernel dismantles them after the kill, and during
 * that teardown (tens to hundreds of ms) a namespace whose nftables hold/fence is already gone
 * can still forward a stateless RST for a dead socket (reproduced in isolation: 5 of 8 kills).
 * A powered-off host sends nothing; on a real host (scripts/install.sh) the namespaces are pinned
 * in the host's /run/netns and outlive any ngd crash, and killing the processes alone leaked 0 of 8.
 */
export function powerOff(...svcs: string[]) {
  const down = 'for i in $(ls /sys/class/net); do [ "$i" = lo ] || ip link set dev "$i" down; done';
  for (const s of svcs) docker('exec', container(s), 'sh', '-c', down);
  docker('kill', '-s', 'KILL', ...svcs.map(container));
}
export const psql =(sql: string) => docker('exec', container('postgres'), 'psql', '-U', 'ngd', '-At', '-F', '|', '-c', sql);

export async function api<T>(method: string, path: string, body?: unknown, timeoutMs = 120_000): Promise<T> {
  let last: Error | undefined;
  for (const base of ROUTERS) {
    let res: Response;
    try {
      res = await fetch(base + path, { method, headers: { authorization: `Bearer ${process.env.NGD_E2E_TOKEN ?? 'ngd-dev-cluster-token-not-a-secret'}`, ...(body ? { 'content-type': 'application/json' } : {}) }, body: body ? JSON.stringify(body) : undefined, signal: AbortSignal.timeout(timeoutMs) });
    } catch (err) {
      last = err as Error; // this router is down: try the next one
      continue;
    }
    const text = await res.text();
    if (res.status === 503) {
      last = new Error(`${method} ${path}: 503 ${text}`); // no leader reachable from this router
      continue;
    }
    if (!res.ok) throw new Error(`${method} ${path}: ${res.status} ${text}`);
    return (text ? JSON.parse(text) : undefined) as T;
  }
  throw last ?? new Error(`${method} ${path}: no router answered`);
}

/** The router container currently leading (asks each router's /healthz). */
export async function routerLeader(): Promise<string | null> {
  for (let i = 0; i < ROUTERS.length; i++) {
    try {
      const h = (await (await fetch(ROUTERS[i] + '/healthz', { signal: AbortSignal.timeout(2000) })).json()) as { role: string; ready: boolean };
      if (h.role === 'leader' && h.ready) return ROUTER_SVCS[i]!;
    } catch {
      /* down */
    }
  }
  return null;
}

export async function waitFor<T>(what: string, fn: () => Promise<T | false> | T | false, timeoutMs = 60_000, everyMs = 250): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown;
  for (;;) {
    try {
      const v = await fn();
      if (v !== false) return v;
    } catch (err) {
      last = err;
    }
    if (Date.now() > deadline) throw new Error(`timeout waiting for ${what}${last ? `: ${(last as Error).message}` : ''}`);
    await sleep(everyMs);
  }
}

export interface WView {
  spec: { id: string; redundancy: number };
  epoch: number;
  activeNodeId: string | null;
  phase: string;
  vip: string;
  replicas: Array<{ nodeId: string; state: string; syncSeq: number | null; epoch: number }>;
}
export interface Cluster {
  nodes: Array<{ id: string; status: string }>;
  workloads: WView[];
}
export const cluster = () => api<Cluster>('GET', '/cluster', undefined, 10_000);

export async function workloads(ids: string[]): Promise<Map<string, WView>> {
  const c = await cluster();
  return new Map(c.workloads.filter((w) => ids.includes(w.spec.id)).map((w) => [w.spec.id, w]));
}

/** RUNNING with an ACTIVE replica on `node` (or anywhere but `notOn`). */
export const activeOn = (w: WView | undefined, pred: (node: string) => boolean) =>
  !!w && w.phase === 'RUNNING' && !!w.activeNodeId && pred(w.activeNodeId) && w.replicas.some((r) => r.nodeId === w.activeNodeId && r.state === 'ACTIVE');

/** At least `n` in-sync standbys. */
export const protectedBy = (w: WView | undefined, n = 1) => !!w && w.replicas.filter((r) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null).length >= n;

export async function allLive(n = NODES.length) {
  await waitFor(`${n} live nodes`, async () => (await cluster()).nodes.filter((x) => x.status === 'ALIVE').length >= n, 120_000);
}

/** Per-connection counters kept by a counting server (the edge, or a workload server). */
export interface ConnStats {
  connections: number;
  lines: number;
  lastSeq: number;
  dupes: number;
  gaps: number;
  resets: number;
  closes: number;
  lastAt: number;
  peers: string[];
}
export async function edgeStats(): Promise<Record<string, ConnStats>> {
  const res = await fetch(EDGE_STATS, { signal: AbortSignal.timeout(5000) });
  return (await res.json()) as Record<string, ConnStats>;
}
/** Counters of a server running as an ngd workload, read from the internet side (an inbound HTTP request). */
export function workloadServerStats(vip: string): Record<string, ConnStats> {
  return JSON.parse(docker('exec', container('edge'), 'node', '-e', `fetch("http://${vip}:7001/stats",{signal:AbortSignal.timeout(20000)}).then(r=>r.text()).then(console.log)`)) as Record<string, ConnStats>;
}

/**
 * Samples every lane's acknowledged sequence number every 250ms and records, per lane, the
 * longest window in which it made no progress (the user-visible stall of that connection).
 */
export class StallMeter {
  private last = new Map<string, { seq: number; at: number }>();
  private worst = new Map<string, number>();
  private timer: NodeJS.Timeout | undefined;
  private names: string[];
  constructor(names: string[]) {
    this.names = names;
  }
  start() {
    this.last.clear();
    this.worst.clear();
    const sample = async () => {
      const now = Date.now();
      let s: Record<string, ConnStats> = {};
      try {
        s = await edgeStats();
      } catch {
        /* edge briefly busy: the next sample covers it */
      }
      for (const n of this.names) {
        const seq = s[n]?.lastSeq;
        if (seq === undefined) continue;
        const prev = this.last.get(n);
        if (!prev || seq > prev.seq) this.last.set(n, { seq, at: now });
        else this.worst.set(n, Math.max(this.worst.get(n) ?? 0, now - prev.at));
      }
    };
    this.timer = setInterval(() => void sample(), 250);
    void sample();
  }
  stop(): Record<string, number> {
    clearInterval(this.timer);
    return Object.fromEntries(this.names.map((n) => [n, this.worst.get(n) ?? 0]));
  }
}
