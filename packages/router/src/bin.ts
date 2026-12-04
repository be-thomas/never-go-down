#!/usr/bin/env node
// ngd-router: control plane HTTP + WebSocket API.
//   --gateways node-1=http://10.0.0.11:7400,node-2=http://10.0.0.12:7400   SET_EPOCH fan-out (one gateway per node)
//   --gateway  http://127.0.0.1:7400                                        single gateway (Phase 1 / simulator)
//   --floating-ip fabric:http://172.30.0.100:9000 | hetzner:/etc/ngd/hetzner.json
//   --id router-1 --routers router-1=http://10.0.0.5:7300,router-2=http://10.0.0.6:7300,router-3=http://10.0.0.7:7300
//                 router HA: the routers elect a leader by majority vote (Raft) and replicate their
//                 state; run an odd number (3 or 5). Without --routers this is a single router.
//   --adopt-db    upgrade from a single router: this router's existing database becomes the cluster's
//                 state (start every other router with --join)
//   --join        this router starts empty next to routers holding the state: it waits to be caught
//                 up and never campaigns while its log is empty
import http from 'node:http';
import { readFileSync } from 'node:fs';
import { HttpGatewayClient } from '@ngd/gateway';
import { EventLog, FileObjectStore, jsonLinesSink, parseArgs, realClock, type FloatingIpDriver, type GatewayClient } from '@ngd/shared';
import { FabricFloatingIpDriver, HetznerFloatingIpDriver, type HetznerOptions } from './floating-ip.ts';
import { FanoutGatewayClient } from './gateway-fanout.ts';
import { NotLeaderError, parseRouterPeers, RouterHa } from './ha.ts';
import { attachEventStream, HttpAgentClient, routerRoutes } from './http.ts';
import { Router } from './router.ts';
import { RouterStore } from './store.ts';

const args = parseArgs(process.argv.slice(2));
const port = Number(args.port ?? 7300);
const host = String(args.host ?? '127.0.0.1');
const events = new EventLog(realClock);
events.subscribe(jsonLinesSink());

let fanout: FanoutGatewayClient | null = null;
let gateway: GatewayClient;
if (args.gateways) {
  const map = new Map<string, GatewayClient>();
  for (const part of String(args.gateways).split(',').filter(Boolean)) {
    const [id, url] = part.split('=');
    if (!id || !url) throw new Error(`bad --gateways entry ${part}`);
    map.set(id, new HttpGatewayClient(url));
  }
  gateway = fanout = new FanoutGatewayClient(map);
} else {
  gateway = new HttpGatewayClient(String(args.gateway ?? 'http://127.0.0.1:7400'));
}

let floatingIp: FloatingIpDriver | undefined;
if (args['floating-ip']) {
  const spec = String(args['floating-ip']);
  if (spec.startsWith('fabric:')) floatingIp = new FabricFloatingIpDriver(spec.slice('fabric:'.length));
  else if (spec.startsWith('hetzner:')) {
    const cfg = JSON.parse(readFileSync(spec.slice('hetzner:'.length), 'utf8')) as Omit<HetznerOptions, 'token'>;
    floatingIp = new HetznerFloatingIpDriver({ ...cfg, token: process.env.HCLOUD_TOKEN ?? '' });
  } else throw new Error(`unknown --floating-ip ${spec}`);
}

const num = (k: string) => (args[k] !== undefined ? Number(args[k]) : undefined);
const id = String(args.id ?? process.env.NGD_ROUTER_ID ?? 'router-1');
const peers = parseRouterPeers(String(args.routers ?? process.env.NGD_ROUTERS ?? ''));
const agents = new HttpAgentClient();
const objectStore = new FileObjectStore(String(args.snapshots ?? 'ngd-snapshots'));
const ha = new RouterHa({
  id,
  peers,
  local: new RouterStore(String(args.db ?? 'ngd-router.db')),
  clock: realClock,
  events,
  electionMinMs: num('election-timeout'),
  adoptDb: args['adopt-db'] === true || args['adopt-db'] === 'true',
  joining: args.join === true || args.join === 'true',
  makeRouter: (store, gate) =>
    new Router({
      clock: realClock,
      events,
      store,
      agents: gate(agents),
      gateway: gate(gateway),
      floatingIp: floatingIp && gate(floatingIp),
      objectStore,
      config: {
        heartbeatTimeoutMs: num('heartbeat-timeout'),
        rpcTimeoutMs: num('rpc-timeout'),
      },
    }),
});
fanout?.setLiveness(() => ha.router?.liveNodeIds() ?? []);
const leaderRouter = () => {
  if (!ha.router) throw new NotLeaderError(ha.raft.leaderId); // stopped leading after canServe() was checked
  return ha.router;
};
const api = routerRoutes(leaderRouter, { after: () => ha.store.barrier() });
const raftApi = ha.raftRoutes();
const server = http.createServer((req, res) => {
  ha.handle(api, req, res, raftApi).catch((err) => {
    if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'INTERNAL', message: (err as Error).message }));
  });
});
await new Promise<void>((resolve) => server.listen(port, host, resolve));
attachEventStream(server, events);
ha.start();
if (!process.env.NGD_CLUSTER_TOKEN) events.emit('warn', 'router', 'security.unauthenticated_api', { note: 'NGD_CLUSTER_TOKEN is not set: anyone who reaches this port can run commands on every node. Set it on the router and every node.' });
if (peers.size === 2) events.emit('warn', 'router', 'ha.even_router_count', { note: 'two routers tolerate no failure (a majority of 2 is 2); run 3 or 5' });
events.emit('info', 'router', 'router.listening', { id, routers: [...peers.keys()], url: `http://${host}:${port}`, events: `ws://${host}:${port}/events`, gateways: args.gateways ?? args.gateway ?? 'http://127.0.0.1:7400', floatingIp: floatingIp?.name ?? null });
for (const sig of ['SIGINT', 'SIGTERM'] as const) process.on(sig, () => { ha.stop(); server.close(); process.exit(0); });
