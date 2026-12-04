#!/usr/bin/env node
// ngd-gateway (Phase 1: mock firewall driver; Phase 2 swaps in nftables/WireGuard).
import { EventLog, jsonLinesSink, parseArgs, realClock } from '@ngd/shared';
import { Gateway, MockFirewallDriver } from './gateway.ts';
import { gatewayRoutes } from './http.ts';

const args = parseArgs(process.argv.slice(2));
const port = Number(args.port ?? 7400);
const host = String(args.host ?? '127.0.0.1');
const events = new EventLog(realClock);
events.subscribe(jsonLinesSink());
const gw = new Gateway(realClock, events, new MockFirewallDriver(), (pkt) => events.emit('debug', 'gateway', 'egress.forwarded', { workloadId: pkt.workloadId, nodeId: pkt.nodeId, epoch: pkt.epoch }));
await gatewayRoutes(gw).listen(port, host);
events.emit('info', 'gateway', 'gateway.listening', { url: `http://${host}:${port}` });
