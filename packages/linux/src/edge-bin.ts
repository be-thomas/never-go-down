#!/usr/bin/env node
// Dev/test edge: the provider fabric in front of the nodes (floating-IP API + anti-spoofing).
//   NGD_FABRIC_NODES="node-1=172.30.0.11,node-2=172.30.0.12" node packages/linux/src/edge-bin.ts
import { RealExec } from './exec.ts';
import { startFabric } from './fabric.ts';

const nodes = Object.fromEntries(
  (process.env.NGD_FABRIC_NODES ?? '')
    .split(',')
    .filter(Boolean)
    .map((p) => p.split('=') as [string, string]),
);
await startFabric({ exec: new RealExec(), nodes, port: Number(process.env.NGD_FABRIC_PORT ?? 9000) });
