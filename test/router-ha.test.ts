// Router high availability over real HTTP: three routers (Raft), a gateway and three agents.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import http, { type Server } from 'node:http';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { Agent, agentRoutes, HttpPeerClient, MockCheckpointDriver, MockNetworkDriver } from '@ngd/agent';
import { Gateway, gatewayRoutes, HttpGatewayClient, MockFirewallDriver } from '@ngd/gateway';
import { HttpAgentClient, HttpRouterClient, Router, RouterHa, routerRoutes, RouterStore } from '@ngd/router';
import { callJson, EventLog, MemoryObjectStore, realClock, ReplicaState, type ClusterSnapshot } from '@ngd/shared';

const url = (s: Server) => `http://127.0.0.1:${(s.address() as AddressInfo).port}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(what: string, fn: () => Promise<boolean> | boolean, ms = 10_000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    try {
      if (await fn()) return;
    } catch {
      /* not yet */
    }
    await sleep(50);
  }
  throw new Error(`timed out: ${what}`);
}
async function freePort(): Promise<number> {
  const s = await new Promise<Server>((res) => {
    const x = http.createServer();
    x.listen(0, '127.0.0.1', () => res(x));
  });
  const p = (s.address() as AddressInfo).port;
  await new Promise((r) => s.close(r));
  return p;
}

interface RouterProc { id: string; port: number; ha: RouterHa; server: Server }

test('router HA: kill the leader router, the cluster keeps working; a minority never acts', { timeout: 90_000 }, async () => {
  const events = new EventLog(realClock);
  const objects = new MemoryObjectStore();
  const dir = mkdtempSync(join(tmpdir(), 'ngd-ha-'));
  const gw = new Gateway(realClock, events, new MockFirewallDriver());
  const gwServer = await gatewayRoutes(gw).listen(0);
  const ids = ['router-1', 'router-2', 'router-3'];
  const ports = new Map<string, number>();
  for (const id of ids) ports.set(id, await freePort());
  const peers = new Map(ids.map((id) => [id, `http://127.0.0.1:${ports.get(id)}`]));
  const routers = new Map<string, RouterProc>();

  const startRouter = async (id: string) => {
    const ha = new RouterHa({
      id,
      peers,
      local: new RouterStore(join(dir, `${id}.db`)),
      clock: realClock,
      events,
      electionMinMs: 400,
      makeRouter: (store, gate) =>
        new Router({
          clock: realClock,
          events,
          store,
          agents: gate(new HttpAgentClient(1000)),
          gateway: gate(new HttpGatewayClient(url(gwServer))),
          objectStore: objects,
          config: { heartbeatTimeoutMs: 1500, watchdogIntervalMs: 100, heartbeatIntervalMs: 200 },
        }),
    });
    const api = routerRoutes(() => ha.router!, { after: () => ha.store.barrier() });
    const raftApi = ha.raftRoutes();
    const server = http.createServer((req, res) => void ha.handle(api, req, res, raftApi));
    await new Promise<void>((r) => server.listen(ports.get(id), '127.0.0.1', r));
    ha.start();
    routers.set(id, { id, port: ports.get(id)!, ha, server });
  };
  const killRouter = (id: string) => {
    const r = routers.get(id)!;
    r.ha.stop();
    r.server.closeAllConnections();
    r.server.close();
    routers.delete(id);
  };
  const leader = () => [...routers.values()].find((r) => r.ha.canServe());
  const anyUrl = () => peers.get([...routers.keys()][0]!)!;

  for (const id of ids) await startRouter(id);

  const agents = new Map<string, { agent: Agent; server: Server }>();
  try {
    await until('a leader serves', () => !!leader());
    for (const id of ['h1', 'h2', 'h3']) {
      const network = new MockNetworkDriver(id, (pkt) => void gw.egress(pkt));
      const checkpoint = new MockCheckpointDriver(realClock, { tickMs: 20, send: (w, x) => network.send(w, x), held: (w) => network.held(w) });
      const port = await freePort();
      const address = `http://127.0.0.1:${port}`;
      let agent!: Agent;
      agent = new Agent({
        nodeId: id, provider: 'hetzner', region: 'nbg1', address, clock: realClock, events, checkpoint, network,
        router: new HttpRouterClient([...peers.values()], 1000),
        peers: new HttpPeerClient((n) => agent.peerAddresses.get(n), 1000),
        gateway: new HttpGatewayClient(url(gwServer), 1000),
        objectStore: objects,
        config: { heartbeatIntervalMs: 200, idleSyncIntervalMs: 50 },
      });
      const server = await agentRoutes(agent).listen(port);
      await agent.start();
      agents.set(id, { agent, server });
    }
    const activeOf = () => [...agents.entries()].filter(([, a]) => a.agent.replicaState('ha-demo') === ReplicaState.ACTIVE).map(([id]) => id);
    const snap = () => callJson<ClusterSnapshot>(anyUrl(), 'GET', '/cluster', undefined, 3000);

    // Deploy through a follower: it forwards to the leader.
    const follower = [...routers.values()].find((r) => !r.ha.canServe())!;
    await callJson(peers.get(follower.id)!, 'POST', '/workloads', { name: 'ha-demo', redundancy: 3 });
    await until('ACTIVE + 2 in-sync standbys', async () => activeOf().length === 1 && (await snap()).workloads[0]!.replicas.filter((r) => r.state === 'PASSIVE_STANDBY' && r.syncSeq !== null).length === 2, 15_000);
    const firstActive = activeOf()[0]!;
    const epochBefore = gw.state('ha-demo')!.epoch;

    // 1. Kill the leader router. Another router takes over with the same state; the workload stays put.
    const old = leader()!;
    const t0 = Date.now();
    killRouter(old.id);
    await until('a new leader serves', () => !!leader() && leader()!.id !== old.id, 10_000);
    const tookMs = Date.now() - t0;
    const s1 = await snap();
    assert.equal(s1.workloads.length, 1, 'the new leader knows the workload');
    assert.equal(s1.workloads[0]!.activeNodeId, firstActive, 'the replicated state names the same ACTIVE');
    await sleep(2500); // longer than the node heartbeat timeout: no spurious failover
    assert.deepEqual(activeOf(), [firstActive], 'the workload never moved because the router changed');
    assert.equal(gw.state('ha-demo')!.epoch, epochBefore, 'no new epoch for a router change alone');
    assert.ok(tookMs < 5000, `router failover took ${tookMs} ms`);

    // 2. Now kill the ACTIVE node: the new leader fails it over, fenced, with a fresh epoch.
    const victim = agents.get(firstActive)!;
    victim.agent.stop();
    victim.server.closeAllConnections();
    victim.server.close();
    agents.delete(firstActive); // a stopped in-process agent still reports its last state
    await until('failover by the new leader', () => activeOf().filter((id) => id !== firstActive).length === 1, 15_000);
    const second = activeOf().find((id) => id !== firstActive)!;
    assert.equal(gw.state('ha-demo')!.activeNodeId, second);
    assert.ok(gw.state('ha-demo')!.epoch > epochBefore, 'a strictly newer epoch');
    assert.ok(!gw.allows('ha-demo', firstActive, epochBefore), 'old ACTIVE fenced');

    // 3. The old leader comes back as a follower and catches up from the log.
    await startRouter(old.id);
    const lead = leader()!;
    await until('old leader caught up', () => routers.get(old.id)!.ha.raft.lastApplied >= lead.ha.raft.commitIndex && !routers.get(old.id)!.ha.canServe(), 10_000);
    const replayed = routers.get(old.id)!.ha.store.local.loadWorkloads();
    assert.equal(replayed[0]?.activeNodeId, second, 'the rejoined router holds the current state');

    // 4. Kill two routers: the survivor is a minority. It must not serve or act, and the workload keeps running.
    const survivor = [...routers.values()].find((r) => r.id !== lead.id)!;
    for (const r of [...routers.values()]) if (r.id !== survivor.id) killRouter(r.id);
    await until('minority stops serving', () => !survivor.ha.canServe(), 5000);
    await sleep(1500);
    assert.equal(survivor.ha.canServe(), false, 'one router out of three never leads');
    await assert.rejects(callJson(peers.get(survivor.id)!, 'GET', '/cluster', undefined, 2000), /no leader is serving/);
    assert.deepEqual(activeOf(), [second], 'the data plane keeps running without a router majority');

    // 5. Bring one back: a majority again, a leader again, same state.
    const back = ids.find((id) => id !== survivor.id)!;
    await startRouter(back);
    await until('leader after quorum is back', () => !!leader(), 10_000);
    assert.equal((await snap()).workloads[0]!.activeNodeId, second);
  } finally {
    for (const { agent, server } of agents.values()) {
      agent.stop();
      server.closeAllConnections();
      server.close();
    }
    for (const id of [...routers.keys()]) killRouter(id);
    gwServer.closeAllConnections();
    gwServer.close();
  }
});
