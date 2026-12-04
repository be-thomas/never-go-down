// Node provisioning (Linux only): ngd-gw-ns + uplink veth, fail-closed nftables tables, egress
// mode, WireGuard mesh, conntrackd (FTFW per peer). Idempotent; used by provision-bin.ts and
// node-bin.ts.
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createServer, type Server } from 'node:http';
import { join } from 'node:path';
import { authHeaders } from '@ngd/shared';
import type { Exec } from './exec.ts';
import { GW_NS, nodeAddrs } from './names.ts';
import { ensureGatewayNs, ensureWireguard, ensureWireguardKey, parseEgress, startConntrackd } from './topology.ts';

export interface NodeEnv {
  nodeId: string;
  index: number;
  peers: Array<{ nodeId: string; index: number; endpoint: string }>;
  keysDir: string;
  runDir: string;
  egress: string | undefined;
  /** NGD_VIP_NEXTHOP: provider router for VIP-addressed traffic between nodes (routed egress). */
  vipNexthop?: string;
  /** NGD_ROUTER: where WireGuard public keys are published and looked up (hosts share no disk); comma-separated with router HA. */
  routerUrl?: string;
}

export function nodeEnvFromProcess(env: NodeJS.ProcessEnv = process.env): NodeEnv {
  const need = (k: string, d?: string) => {
    const v = env[k] ?? d;
    if (v === undefined) throw new Error(`missing env ${k}`);
    return v;
  };
  return {
    nodeId: need('NGD_NODE'),
    index: Number(need('NGD_INDEX')),
    keysDir: need('NGD_KEYS', '/shared/wg'),
    runDir: need('NGD_RUN', '/run/ngd'),
    egress: env.NGD_EGRESS,
    vipNexthop: env.NGD_VIP_NEXTHOP || undefined,
    routerUrl: env.NGD_ROUTER || undefined,
    peers: need('NGD_PEERS', '')
      .split(',')
      .filter(Boolean)
      .map((s) => {
        const m = /^([a-z0-9-]+)=(\d+)@([0-9.]+)$/.exec(s.trim());
        if (!m) throw new Error(`bad NGD_PEERS entry ${s}`);
        return { nodeId: m[1]!, index: Number(m[2]), endpoint: m[3]! };
      }),
  };
}

export type ProvisionLog = (event: string, fields?: Record<string, unknown>) => void;

export async function provisionNode(x: Exec, e: NodeEnv, log: ProvisionLog): Promise<{ confs: string[]; provisionedMs: number; privateKey: string; publicKey: string; meshPeers: MeshPeerKey[]; published: boolean }> {
  mkdirSync(e.keysDir, { recursive: true });
  mkdirSync(e.runDir, { recursive: true });
  // Stable node identity across container recreation (otherwise a peer can read a stale public
  // key published by the previous container). Dev: per-node file in the key volume; prod: the
  // node's own disk, with public keys distributed through the router's node registry.
  mkdirSync(join(e.keysDir, 'private'), { recursive: true, mode: 0o700 });
  const privPath = join(e.keysDir, 'private', `${e.nodeId}.key`);
  let key: { privateKey: string; publicKey: string };
  if (existsSync(privPath)) {
    const privateKey = readFileSync(privPath, 'utf8').trim();
    key = { privateKey, publicKey: (await x.run('wg', ['pubkey'], { input: privateKey + '\n' })).trim() };
  } else {
    key = await ensureWireguardKey(x);
    writeFileSync(privPath, key.privateKey + '\n', { mode: 0o600 });
  }
  writeFileSync(join(e.keysDir, `${e.nodeId}.pub`), key.publicKey + '\n');

  const t0 = Date.now();
  await ensureGatewayNs(x, { nodeId: e.nodeId, index: e.index, egress: parseEgress(e.egress), vipNexthop: e.vipNexthop });
  log('provision.gateway_ns', { ns: GW_NS, egress: e.egress ?? 'masquerade', ms: Date.now() - t0 });

  // Peer public keys: from the router (each node publishes its own there), else from keysDir
  // (a shared volume in the dev cluster, or the cache of an earlier start). The router copy wins:
  // a reinstalled peer has a new key.
  const meshPeers: MeshPeerKey[] = [];
  const deadline = Date.now() + PEER_KEY_WAIT_MS;
  let published = !e.routerUrl;
  let lastLog = 0;
  for (;;) {
    if (!published) published = await publishMeshKey(e.routerUrl!, e.nodeId, key.publicKey);
    const fromRouter = e.routerUrl ? await fetchMeshKeys(e.routerUrl) : null;
    const missing: string[] = [];
    meshPeers.length = 0;
    for (const p of e.peers) {
      const pk = fromRouter?.[p.nodeId] ?? readKeyFile(e.keysDir, p.nodeId);
      if (!pk) missing.push(p.nodeId);
      else {
        if (fromRouter?.[p.nodeId]) writeFileSync(join(e.keysDir, `${p.nodeId}.pub`), pk + '\n');
        meshPeers.push({ ...p, publicKey: pk });
      }
    }
    // Only missing peer keys block start-up. Publishing our own key is retried in the background
    // (watchMeshKeys): a router that is down, or older than this node, must not keep a node with
    // every peer key cached from coming up.
    if (missing.length === 0) break;
    if (Date.now() > deadline) throw new Error(`peer ${missing.join(', ')} never published its WireGuard key`);
    if (Date.now() - lastLog > 15_000) {
      lastLog = Date.now();
      log('provision.waiting_for_peers', { missing, published, router: e.routerUrl ?? null });
    }
    await new Promise((r) => setTimeout(r, 500));
  }
  await ensureWireguard(x, { index: e.index, privateKey: key.privateKey, peers: meshPeers });
  log('provision.wireguard', { address: nodeAddrs(e.index).wg, peers: meshPeers.map((p) => p.nodeId) });

  const confs = await startConntrackd(x, { index: e.index, peers: e.peers, runDir: e.runDir });
  log('provision.conntrackd', { mode: 'FTFW', instances: confs.length });
  const provisionedMs = Date.now() - t0;
  writeFileSync(join(e.runDir, 'ready.json'), JSON.stringify({ nodeId: e.nodeId, index: e.index, confs, provisionedMs }));
  return { confs, provisionedMs, privateKey: key.privateKey, publicKey: key.publicKey, meshPeers, published };
}

export type MeshPeerKey = NodeEnv['peers'][number] & { publicKey: string };
const PEER_KEY_WAIT_MS = 600_000;

function readKeyFile(dir: string, nodeId: string): string | null {
  const f = join(dir, `${nodeId}.pub`);
  return existsSync(f) ? readFileSync(f, 'utf8').trim() || null : null;
}

/** NGD_ROUTER may list several routers (router HA): try each until one answers. */
const routerUrls = (spec: string) => spec.split(',').map((u) => u.trim().replace(/\/$/, '')).filter(Boolean);

async function publishMeshKey(routerUrl: string, nodeId: string, publicKey: string): Promise<boolean> {
  for (const url of routerUrls(routerUrl)) {
    try {
      const r = await fetch(`${url}/nodes/mesh-key`, { method: 'POST', headers: { ...authHeaders(), 'content-type': 'application/json' }, body: JSON.stringify({ nodeId, publicKey }), signal: AbortSignal.timeout(3000) });
      if (r.ok) return true;
    } catch {
      /* next router */
    }
  }
  return false;
}

async function fetchMeshKeys(routerUrl: string): Promise<Record<string, string> | null> {
  for (const url of routerUrls(routerUrl)) {
    try {
      const r = await fetch(`${url}/nodes/mesh-keys`, { headers: authHeaders(), signal: AbortSignal.timeout(3000) });
      if (r.ok) return (await r.json()) as Record<string, string>;
    } catch {
      /* next router */
    }
  }
  return null;
}

/**
 * After start-up: publish this node's key until the router has it (and again if its DB was lost), and
 * follow peers' keys (a reinstalled peer comes back with a new one): re-applied with `wg setconf`.
 */
export function watchMeshKeys(x: Exec, e: NodeEnv, mesh: { privateKey: string; publicKey: string; meshPeers: MeshPeerKey[]; published?: boolean }, log: ProvisionLog, everyMs = 10_000): () => void {
  if (!e.routerUrl) return () => {};
  let peers = mesh.meshPeers;
  let published = mesh.published ?? false;
  let busy = false;
  const t = setInterval(async () => {
    if (busy) return;
    busy = true;
    try {
      if (!published) {
        published = await publishMeshKey(e.routerUrl!, e.nodeId, mesh.publicKey);
        if (published) log('mesh.key_published', { late: true });
      }
      const keys = await fetchMeshKeys(e.routerUrl!);
      if (!keys) return;
      if (published && keys[e.nodeId] !== mesh.publicKey) published = await publishMeshKey(e.routerUrl!, e.nodeId, mesh.publicKey);
      const changed = peers.filter((p) => keys[p.nodeId] && keys[p.nodeId] !== p.publicKey).map((p) => p.nodeId);
      if (changed.length === 0) return;
      const next = peers.map((p) => ({ ...p, publicKey: keys[p.nodeId] ?? p.publicKey }));
      await ensureWireguard(x, { index: e.index, privateKey: mesh.privateKey, peers: next });
      for (const p of next) writeFileSync(join(e.keysDir, `${p.nodeId}.pub`), p.publicKey + '\n');
      peers = next;
      log('mesh.peer_key_changed', { peers: changed });
    } catch (err) {
      log('mesh.key_watch_failed', { error: (err as Error).message });
    } finally {
      busy = false;
    }
  }, everyMs);
  t.unref();
  return () => clearInterval(t);
}

/** Read-only probe on the mesh address (conntrackd caches, kernel flows, WireGuard handshakes). */
export function serveProbe(x: Exec, e: NodeEnv, confs: string[], log: ProvisionLog): Server {
  const server = createServer(async (req, res) => {
    try {
      if (req.url === '/conntrack/external') {
        const out: Record<string, string> = {};
        for (const c of confs) out[c] = await x.run('conntrackd', ['-C', c, '-e'], { netns: GW_NS, allowFail: true });
        res.end(JSON.stringify(out));
      } else if (req.url === '/conntrack/kernel') {
        res.end(JSON.stringify({ out: await x.run('conntrack', ['-L', '-s', '10.99.0.0/16'], { netns: GW_NS, allowFail: true }) }));
      } else if (req.url === '/wg') {
        res.end(JSON.stringify({ out: await x.run('wg', ['show', 'wg0', 'latest-handshakes']) }));
      } else {
        res.statusCode = 404;
        res.end('{}');
      }
    } catch (err) {
      res.statusCode = 500;
      res.end(JSON.stringify({ error: (err as Error).message }));
    }
  });
  server.listen(7070, nodeAddrs(e.index).wg, () => log('provision.probe_listening', { addr: `${nodeAddrs(e.index).wg}:7070` }));
  return server;
}
