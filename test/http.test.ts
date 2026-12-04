import { test } from 'node:test';
import assert from 'node:assert/strict';
import http, { type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { Agent, agentRoutes, HttpPeerClient, MockCheckpointDriver, MockNetworkDriver } from '@ngd/agent';
import { Gateway, gatewayRoutes, HttpGatewayClient, MockFirewallDriver } from '@ngd/gateway';
import { attachEventStream, HttpAgentClient, HttpRouterClient, Router, routerRoutes, RouterStore } from '@ngd/router';
import { callJson, EventLog, MemoryObjectStore, realClock, ReplicaState, type ClusterSnapshot, type WorkloadRecord } from '@ngd/shared';

const url = (s: Server) => `http://127.0.0.1:${(s.address() as AddressInfo).port}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(fn: () => Promise<boolean> | boolean, ms = 8000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await fn()) return;
    await sleep(50);
  }
  throw new Error('condition not met in time');
}

test('over real HTTP: deploy, stream pages, hard-kill the active, fenced failover, pause + resume elsewhere', { timeout: 30_000 }, async () => {
  const events = new EventLog(realClock);
  const objects = new MemoryObjectStore();
  const servers: Server[] = [];
  const gw = new Gateway(realClock, events, new MockFirewallDriver());
  const gwServer = await gatewayRoutes(gw).listen(0);
  servers.push(gwServer);

  const router = new Router({
    clock: realClock,
    events,
    store: new RouterStore(':memory:'),
    agents: new HttpAgentClient(1000),
    gateway: new HttpGatewayClient(url(gwServer)),
    objectStore: objects,
    config: { heartbeatTimeoutMs: 1200, watchdogIntervalMs: 100, heartbeatIntervalMs: 200 },
  });
  const rServer = await routerRoutes(() => router).listen(0);
  attachEventStream(rServer, events);
  servers.push(rServer);
  await router.start();

  const wsEvents: string[] = [];
  const ws = new WebSocket(url(rServer).replace('http', 'ws') + '/events');
  ws.on('message', (m) => wsEvents.push(JSON.parse(String(m)).event));
  await new Promise((r) => ws.once('open', r));

  const agents = new Map<string, { agent: Agent; server: Server }>();
  for (const [id, provider, region] of [['h1', 'hetzner', 'nbg1'], ['h2', 'hetzner', 'hel1'], ['o1', 'ovh', 'gra']] as const) {
    const network = new MockNetworkDriver(id, (pkt) => void gw.egress(pkt));
    const checkpoint = new MockCheckpointDriver(realClock, { tickMs: 20, send: (w, x) => network.send(w, x), held: (w) => network.held(w) });
    // Reserve a free port first so the agent knows its own address before it starts.
    const server = await new Promise<Server>((res) => {
      const s = http.createServer();
      s.listen(0, '127.0.0.1', () => res(s));
    });
    const address = url(server);
    server.close();
    let agent!: Agent;
    agent = new Agent({
      nodeId: id, provider, region, address, clock: realClock, events, checkpoint, network,
      router: new HttpRouterClient(url(rServer), 1000),
      peers: new HttpPeerClient((n) => agent.peerAddresses.get(n), 1000),
      gateway: new HttpGatewayClient(url(gwServer), 1000),
      objectStore: objects,
      config: { heartbeatIntervalMs: 200, idleSyncIntervalMs: 50 },
    });
    const s2 = await agentRoutes(agent).listen(Number(new URL(address).port));
    servers.push(s2);
    await agent.start();
    agents.set(id, { agent, server: s2 });
  }

  try {
    await callJson(url(rServer), 'POST', '/workloads', { name: 'http-demo', redundancy: 3 });
    const activeOf = () => [...agents.entries()].filter(([, a]) => a.agent.replicaState('http-demo') === ReplicaState.ACTIVE).map(([id]) => id);
    await until(() => activeOf().length === 1);
    const first = activeOf()[0]!;
    await until(async () => {
      const snap = await callJson<ClusterSnapshot>(url(rServer), 'GET', '/cluster');
      return snap.workloads[0]!.replicas.filter((r) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null).length === 2;
    });

    // Hard kill: stop the agent and its HTTP server (connection refused from now on).
    const victim = agents.get(first)!;
    victim.agent.stop();
    victim.server.close();
    victim.server.closeAllConnections();
    await until(() => activeOf().filter((id) => id !== first).length === 1, 10_000);
    const second = activeOf().find((id) => id !== first)!;
    assert.notEqual(second, first);
    assert.equal(gw.state('http-demo')?.activeNodeId, second);
    assert.equal(gw.state('http-demo')?.epoch, 2);
    assert.ok(!gw.allows('http-demo', first, 1), 'old active fenced at the gateway');
    await until(() => wsEvents.includes('fence.epoch_changed') && wsEvents.includes('heartbeat.timeout'));

    // Pause over HTTP: nothing runs anywhere, the gateway holds the network-lock, the snapshot is durable.
    await until(async () => (await callJson<ClusterSnapshot>(url(rServer), 'GET', '/cluster')).workloads[0]!.replicas.length === 2);
    const paused = await callJson<WorkloadRecord>(url(rServer), 'POST', '/workloads/http-demo/pause', {});
    assert.equal(paused.phase, 'PAUSED');
    assert.ok(paused.snapshot && paused.snapshot.bytes > 0 && /^[0-9a-f]{64}$/.test(paused.snapshot.sha256));
    assert.equal(gw.state('http-demo')?.activeNodeId, null, 'network-lock at the gateway');
    for (const [id, a] of agents) if (id !== first) assert.equal(a.agent.replicaState('http-demo'), null, `${id} released all compute`);
    assert.ok(objects.blobs.has(paused.snapshot!.key));

    // Resume on the other surviving node.
    const target = [...agents.keys()].find((id) => id !== first && id !== second)!;
    const resumed = await callJson<WorkloadRecord>(url(rServer), 'POST', '/workloads/http-demo/resume', { on: target });
    assert.equal(resumed.phase, 'RUNNING');
    assert.equal(resumed.activeNodeId, target);
    assert.equal(agents.get(target)!.agent.replicaState('http-demo'), ReplicaState.ACTIVE);
    assert.equal(gw.state('http-demo')?.activeNodeId, target);
    assert.ok(!objects.blobs.has(paused.snapshot!.key), 'consumed snapshot deleted');
  } finally {
    ws.close();
    router.stop();
    for (const { agent } of agents.values()) agent.stop();
    for (const s of servers) {
      s.closeAllConnections();
      s.close();
    }
  }
});

test('WireGuard mesh keys: nodes publish through the router, keys survive a router restart, a rotated key replaces the old', async () => {
  const dir = (await import('node:fs')).mkdtempSync((await import('node:path')).join((await import('node:os')).tmpdir(), 'ngd-mesh-'));
  const db = `${dir}/router.db`;
  const mk = () => new Router({ clock: realClock, events: new EventLog(realClock), store: new RouterStore(db), agents: new HttpAgentClient(1000), gateway: new HttpGatewayClient('http://127.0.0.1:1'), objectStore: new MemoryObjectStore(), config: {} });
  const k1 = 'A'.repeat(42) + 'E=';
  const k2 = 'B'.repeat(42) + 'Q=';
  let r = mk();
  let s = await routerRoutes(() => r).listen(0);
  try {
    assert.deepEqual(await callJson(url(s), 'POST', '/nodes/mesh-key', { nodeId: 'node-1', publicKey: k1 }), { changed: true });
    assert.deepEqual(await callJson(url(s), 'POST', '/nodes/mesh-key', { nodeId: 'node-1', publicKey: k1 }), { changed: false });
    await assert.rejects(callJson(url(s), 'POST', '/nodes/mesh-key', { nodeId: 'node-2', publicKey: 'not a key' }), /publicKey/);
    await assert.rejects(callJson(url(s), 'POST', '/nodes/mesh-key', { nodeId: '../x', publicKey: k1 }), /nodeId/);
  } finally {
    await new Promise((res) => s.close(res));
  }
  r = mk(); // router restart on the same DB
  s = await routerRoutes(() => r).listen(0);
  try {
    assert.deepEqual(await callJson(url(s), 'GET', '/nodes/mesh-keys'), { 'node-1': k1 });
    await callJson(url(s), 'POST', '/nodes/mesh-key', { nodeId: 'node-1', publicKey: k2 }); // reinstalled node
    assert.deepEqual(await callJson(url(s), 'GET', '/nodes/mesh-keys'), { 'node-1': k2 });
  } finally {
    await new Promise((res) => s.close(res));
  }
});

test('cluster token: every control API call needs it (only /healthz is open), ngd clients send it', async () => {
  const prev = process.env.NGD_CLUSTER_TOKEN;
  process.env.NGD_CLUSTER_TOKEN = 'test-token-0123456789abcdef';
  const events = new EventLog(realClock);
  const router = new Router({ clock: realClock, events, store: new RouterStore(':memory:'), agents: new HttpAgentClient(1000), gateway: new HttpGatewayClient('http://127.0.0.1:1'), objectStore: new MemoryObjectStore(), config: {} });
  const s = await routerRoutes(() => router).listen(0);
  attachEventStream(s, events);
  try {
    const raw = (path: string, headers: Record<string, string> = {}, method = 'GET', body?: unknown) =>
      fetch(url(s) + path, { method, headers: { ...headers, ...(body ? { 'content-type': 'application/json' } : {}) }, body: body ? JSON.stringify(body) : undefined });
    assert.equal((await raw('/workloads')).status, 401);
    assert.equal((await raw('/workloads', { authorization: 'Bearer wrong' })).status, 401);
    assert.equal((await raw('/workloads', {}, 'POST', { id: 'x', name: 'x', command: ['/bin/sh'], redundancy: 1 })).status, 401);
    assert.equal((await raw('/workloads', { authorization: 'Bearer test-token-0123456789abcdef' })).status, 200);
    assert.equal((await raw('/healthz')).status, 200);
    assert.deepEqual(await callJson(url(s), 'GET', '/workloads'), []); // callJson sends the token
    const denied = await new Promise<boolean>((res) => {
      const ws = new WebSocket(url(s).replace('http', 'ws') + '/events');
      ws.on('open', () => { ws.close(); res(false); });
      ws.on('error', () => res(true));
    });
    assert.ok(denied, 'event stream without the token is refused');
    const allowed = await new Promise<boolean>((res) => {
      const ws = new WebSocket(url(s).replace('http', 'ws') + '/events', { headers: { authorization: 'Bearer test-token-0123456789abcdef' } });
      ws.on('open', () => { ws.close(); res(true); });
      ws.on('error', () => res(false));
    });
    assert.ok(allowed, 'event stream with the token is accepted');
  } finally {
    if (prev === undefined) delete process.env.NGD_CLUSTER_TOKEN;
    else process.env.NGD_CLUSTER_TOKEN = prev;
    await new Promise((res) => s.close(res));
  }
});
