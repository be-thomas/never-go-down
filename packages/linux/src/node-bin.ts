#!/usr/bin/env node
// ngd-node: one daemon per Linux host. Provisions the host (ngd-gw-ns, nftables, WireGuard,
// conntrackd), then runs this node's ngd-gateway (nftables epoch fencing, SET_EPOCH over HTTP)
// and ngd-agent (CRIU + netns/NFQUEUE drivers).
//
//   NGD_NODE=node-1 NGD_INDEX=1 NGD_PEERS=... NGD_EGRESS=routed \
//   NGD_ROUTER=http://172.30.0.5:7300 NGD_ADDR=172.30.0.11 node packages/linux/src/node-bin.ts
//   (router HA: NGD_ROUTER=http://10.0.0.5:7300,http://10.0.0.6:7300,http://10.0.0.7:7300)
import { Agent, agentRoutes, HttpPeerClient } from '@ngd/agent';
import { Gateway, gatewayRoutes } from '@ngd/gateway';
import { HttpRouterClient } from '@ngd/router';
import { detectPlatform, EventLog, FileObjectStore, jsonLinesSink, realClock, type EventLevel, type GatewayClient } from '@ngd/shared';
import { existsSync, readFileSync } from 'node:fs';
import type { CheckpointDriver } from '@ngd/shared';
import { CriuCheckpointDriver } from './criu-driver.ts';
import { FirecrackerCheckpointDriver } from './firecracker-driver.ts';
import { RealExec } from './exec.ts';
import { NftFirewallDriver } from './firewall-driver.ts';
import { LinuxNetworkDriver } from './network-driver.ts';
import { nodeEnvFromProcess, provisionNode, serveProbe, watchMeshKeys } from './provision.ts';

function readCpuinfo(): string | undefined {
  try {
    return readFileSync('/proc/cpuinfo', 'utf8');
  } catch {
    return undefined;
  }
}

const e = nodeEnvFromProcess();
const addr = process.env.NGD_ADDR ?? '127.0.0.1';
const routerUrl = process.env.NGD_ROUTER ?? 'http://127.0.0.1:7300';
const events = new EventLog(realClock);
events.subscribe(jsonLinesSink(undefined, (process.env.NGD_LOG_LEVEL ?? 'info') as EventLevel));
const log = events.scope(`node:${e.nodeId}`);

try {
  const x = new RealExec();
  const mesh = await provisionNode(x, e, (event, fields) => log.info(event, fields));
  const { confs } = mesh;
  watchMeshKeys(x, e, mesh, (event, fields) => log.info(event, fields));
  serveProbe(x, e, confs, (event, fields) => log.info(event, fields));

  // ngd-gateway for this node: authoritative for what may leave THIS node's ngd-gw-ns.
  const fw = new NftFirewallDriver(e.nodeId, x);
  await fw.init();
  const gateway = new Gateway(realClock, events, fw);
  await gatewayRoutes(gateway).listen(Number(process.env.NGD_GATEWAY_PORT ?? 7400), '0.0.0.0');

  // The agent verifies fences against its own node's gateway (in-process: no network hop).
  const localGateway: GatewayClient = {
    fence: (req) => gateway.fence(req),
    state: async (wid) => gateway.state(wid),
    list: async () => gateway.list(),
  };
  const agentPort = Number(process.env.NGD_AGENT_PORT ?? 7500);
  let agent!: Agent;
  agent = new Agent({
    nodeId: e.nodeId,
    provider: process.env.NGD_PROVIDER ?? 'dev',
    // Architecture + ISA features from /proc/cpuinfo, so checkpoints never land on a CPU lacking an
    // instruction-set extension the process may use. NGD_CPU_CLASS replaces the features with an
    // operator-declared class (exact match), for pools masked to a common baseline.
    platform: detectPlatform(process.arch, readCpuinfo(), process.env.NGD_CPU_CLASS || undefined),
    region: process.env.NGD_REGION ?? 'dev',
    address: `http://${addr}:${agentPort}`,
    clock: realClock,
    events,
    checkpoint: checkpointDriver(x),
    network: new LinuxNetworkDriver({ exec: x, nfqBinary: '/usr/local/bin/ngd-nfq', log: events.scope(`net:${e.nodeId}`), conntrackdConfs: confs }),
    router: new HttpRouterClient(routerUrl),
    peers: new HttpPeerClient((nodeId) => agent.peerAddresses.get(nodeId)),
    gateway: localGateway,
    objectStore: new FileObjectStore(process.env.NGD_SNAPSHOTS ?? '/shared/snapshots'),
    config: {
      heartbeatIntervalMs: Number(process.env.NGD_HEARTBEAT_MS ?? 3000),
      routerLease: process.env.NGD_ROUTER_LEASE === 'unprotected' ? 'unprotected' : 'all',
    },
  });
  await agentRoutes(agent).listen(agentPort, '0.0.0.0');
  await agent.start();
  if (!process.env.NGD_CLUSTER_TOKEN) log.warn('security.unauthenticated_api', { note: 'NGD_CLUSTER_TOKEN is not set: the agent and gateway APIs accept any caller. Set it on the router and every node.' });
  log.info('node.ready', { nodeId: e.nodeId, agent: `http://${addr}:${agentPort}`, router: routerUrl });
  process.on('SIGTERM', async () => {
    await agent.shutdown().catch(() => {});
    process.exit(0);
  });
} catch (err) {
  log.error('node.failed', { error: (err as Error).message, stack: (err as Error).stack });
  process.exit(1);
}

/**
 * NGD_CHECKPOINT = criu | firecracker | auto (default). `auto` uses Firecracker microVMs only on
 * hosts with /dev/kvm and a configured guest kernel + rootfs (NGD_FC_KERNEL, NGD_FC_ROOTFS).
 */
function checkpointDriver(x: RealExec): CheckpointDriver {
  const mode = process.env.NGD_CHECKPOINT ?? 'auto';
  const kernel = process.env.NGD_FC_KERNEL ?? '/var/lib/ngd/vm/vmlinux';
  const rootfs = process.env.NGD_FC_ROOTFS ?? '/var/lib/ngd/vm/rootfs.ext4';
  const fcUsable = existsSync('/dev/kvm') && existsSync(kernel) && existsSync(rootfs);
  if (mode === 'firecracker' || (mode === 'auto' && fcUsable)) {
    return new FirecrackerCheckpointDriver({
      exec: x,
      kernel,
      rootfs,
      vcpus: Number(process.env.NGD_FC_VCPUS ?? 1),
      memMib: Number(process.env.NGD_FC_MEM_MIB ?? 256),
      uffdHandler: process.env.NGD_FC_UFFD_HANDLER || undefined,
      log: events.scope(`firecracker:${e.nodeId}`),
    });
  }
  if (mode !== 'criu' && mode !== 'auto') throw new Error(`unknown NGD_CHECKPOINT ${mode}`);
  return new CriuCheckpointDriver({ exec: x, log: events.scope(`criu:${e.nodeId}`), allowStockCriu: process.env.NGD_ALLOW_STOCK_CRIU === "1" });
}
