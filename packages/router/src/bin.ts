#!/usr/bin/env node
// ngd-router: control plane HTTP + WebSocket API.
//   --gateways node-1=http://10.0.0.11:7400,node-2=http://10.0.0.12:7400   SET_EPOCH fan-out (one gateway per node)
//   --gateway  http://127.0.0.1:7400                                        single gateway (Phase 1 / simulator)
//   --floating-ip fabric:http://172.30.0.100:9000 | hetzner:/etc/ngd/hetzner.json
import { readFileSync } from 'node:fs';
import { HttpGatewayClient } from '@ngd/gateway';
import { EventLog, FileObjectStore, jsonLinesSink, parseArgs, realClock, type FloatingIpDriver, type GatewayClient } from '@ngd/shared';
import { FabricFloatingIpDriver, HetznerFloatingIpDriver, type HetznerOptions } from './floating-ip.ts';
import { FanoutGatewayClient } from './gateway-fanout.ts';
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
const router = new Router({
  clock: realClock,
  events,
  store: new RouterStore(String(args.db ?? 'ngd-router.db')),
  agents: new HttpAgentClient(),
  gateway,
  floatingIp,
  objectStore: new FileObjectStore(String(args.snapshots ?? 'ngd-snapshots')),
  config: {
    heartbeatTimeoutMs: num('heartbeat-timeout'),
    rpcTimeoutMs: num('rpc-timeout'),
  },
});
fanout?.setLiveness(() => router.liveNodeIds());
const server = await routerRoutes(() => router).listen(port, host);
attachEventStream(server, events);
await router.start();
if (!process.env.NGD_CLUSTER_TOKEN) events.emit('warn', 'router', 'security.unauthenticated_api', { note: 'NGD_CLUSTER_TOKEN is not set: anyone who reaches this port can run commands on every node. Set it on the router and every node.' });
events.emit('info', 'router', 'router.listening', { url: `http://${host}:${port}`, events: `ws://${host}:${port}/events`, gateways: args.gateways ?? args.gateway ?? 'http://127.0.0.1:7400', floatingIp: floatingIp?.name ?? null });
