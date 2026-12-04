// Provision a node and serve the mesh probe (Phase 2 itest containers):
//   NGD_NODE=node-1 NGD_INDEX=1 NGD_PEERS="node-2=2@172.30.0.12" node packages/linux/src/provision-bin.ts --serve
import { RealExec } from './exec.ts';
import { nodeEnvFromProcess, provisionNode, serveProbe } from './provision.ts';

const e = nodeEnvFromProcess();
const log = (event: string, fields: Record<string, unknown> = {}) => console.log(JSON.stringify({ ts: new Date().toISOString(), level: 'info', component: 'provision', event, nodeId: e.nodeId, ...fields }));

try {
  const x = new RealExec();
  const { confs } = await provisionNode(x, e, log);
  if (process.argv.includes('--serve')) serveProbe(x, e, confs, log);
} catch (err) {
  console.error(JSON.stringify({ level: 'error', component: 'provision', event: 'provision.failed', nodeId: e.nodeId, error: (err as Error).message }));
  process.exit(1);
}
