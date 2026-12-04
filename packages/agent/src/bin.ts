#!/usr/bin/env node
// ngd-agent. Phase 1 ships only the mock driver (unprivileged, simulated process).
// Phase 2/3 add `--driver linux` (ip netns, wg, nft, tc plug, criu) — run that only in a privileged container/VM.
import { HttpGatewayClient } from '@ngd/gateway';
import { HttpRouterClient } from '@ngd/router';
import { callJson, EventLog, FileObjectStore, jsonLinesSink, parseArgs, realClock } from '@ngd/shared';
import { Agent } from './agent.ts';
import { agentRoutes, HttpPeerClient } from './http.ts';
import { MockCheckpointDriver, MockNetworkDriver } from './mock-drivers.ts';

const args = parseArgs(process.argv.slice(2));
if ((args.driver ?? 'mock') !== 'mock') {
  console.error('only --driver mock is available in Phase 1');
  process.exit(2);
}
const id = String(args.id ?? 'node-1');
const port = Number(args.port ?? 7500);
const host = String(args.host ?? '127.0.0.1');
const gatewayUrl = String(args.gateway ?? 'http://127.0.0.1:7400');
const events = new EventLog(realClock);
events.subscribe(jsonLinesSink());

const network = new MockNetworkDriver(id, (pkt) => void callJson(gatewayUrl, 'POST', '/egress', pkt, 2000).catch(() => {}));
const checkpoint = new MockCheckpointDriver(realClock, { nodeId: id, send: (wid, w) => network.send(wid, w), held: (wid) => network.held(wid) });
let agent!: Agent;
agent = new Agent({
  nodeId: id,
  provider: String(args.provider ?? 'local'),
  region: String(args.region ?? 'dev'),
  address: `http://${host}:${port}`,
  clock: realClock,
  events,
  checkpoint,
  network,
  router: new HttpRouterClient(String(args.router ?? 'http://127.0.0.1:7300')),
  peers: new HttpPeerClient((nodeId) => agent.peerAddresses.get(nodeId)),
  gateway: new HttpGatewayClient(gatewayUrl),
  // Paused workloads. Dev default: a directory shared by every agent on this host (use S3/R2 in production).
  objectStore: new FileObjectStore(String(args.snapshots ?? 'ngd-snapshots')),
});
await agentRoutes(agent).listen(port, host);
await agent.start();
process.on('SIGTERM', async () => {
  await agent.shutdown();
  process.exit(0);
});
