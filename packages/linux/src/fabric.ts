// Dev/test provider fabric ("edge"): stands in for a cloud provider's network in front of the
// nodes. Routes each workload VIP to the node it is assigned to, and — like provider
// anti-spoofing — drops any packet sourced from a VIP that does not come from that node's NIC.
// Exposes a tiny floating-IP API used by FabricFloatingIpDriver. Linux only (edge container).

import { createServer } from 'node:http';
import type { Exec } from './exec.ts';
import { assertIPv4, assertSafeId, VIP_CIDR } from './names.ts';
import { parseCounters } from './nft.ts';

export function renderFabricTable(): string {
  return [
    'table inet ngd_fabric',
    'delete table inet ngd_fabric',
    'table inet ngd_fabric {',
    '  set owners {',
    '    type ipv4_addr . ether_addr',
    '  }',
    '  chain prerouting {',
    '    type filter hook prerouting priority -300; policy accept;',
    `    ip saddr ${VIP_CIDR} ip saddr . ether saddr @owners counter accept comment "fabric:owner"`,
    `    ip saddr ${VIP_CIDR} counter drop comment "fabric:spoofed"`,
    '  }',
    '}',
    '',
  ].join('\n');
}

export interface FabricOptions {
  exec: Exec;
  /** node id -> underlay IPv4 (on the fabric's network). */
  nodes: Record<string, string>;
  port?: number;
  host?: string;
  log?: (event: string, fields: Record<string, unknown>) => void;
}

export async function startFabric(o: FabricOptions) {
  for (const [id, ip] of Object.entries(o.nodes)) {
    assertSafeId(id);
    assertIPv4(ip);
  }
  await o.exec.run('nft', ['-f', '-'], { input: renderFabricTable() });
  const assigned = new Map<string, { node: string; mac: string }>();
  const log = o.log ?? ((event, fields) => console.log(JSON.stringify({ ts: new Date().toISOString(), component: 'fabric', event, ...fields })));

  const macOf = async (ip: string): Promise<string> => {
    for (let i = 0; i < 3; i++) {
      const out = await o.exec.run('ip', ['neigh', 'show', ip], { allowFail: true });
      const m = /lladdr ([0-9a-f:]{17})/.exec(out);
      if (m) return m[1]!;
      await o.exec.run('ping', ['-c1', '-W1', ip], { allowFail: true });
    }
    throw new Error(`cannot resolve MAC of ${ip}`);
  };

  const assign = async (vip: string, node: string) => {
    assertIPv4(vip);
    const nodeIp = o.nodes[node];
    if (!nodeIp) throw new Error(`unknown node ${node}`);
    const mac = await macOf(nodeIp);
    const prev = assigned.get(vip);
    const script = [
      ...(prev ? [`delete element inet ngd_fabric owners { ${vip} . ${prev.mac} }`] : []),
      `add element inet ngd_fabric owners { ${vip} . ${mac} }`,
      '',
    ].join('\n');
    await o.exec.run('nft', ['-f', '-'], { input: script });
    await o.exec.run('ip', ['route', 'replace', `${vip}/32`, 'via', nodeIp]);
    assigned.set(vip, { node, mac });
    log('fabric.assigned', { vip, node, nodeIp, mac, previous: prev?.node ?? null });
  };

  const server = createServer(async (req, res) => {
    res.setHeader('content-type', 'application/json');
    try {
      if (req.method === 'POST' && req.url === '/v1/assign') {
        let body = '';
        for await (const c of req) body += c;
        const { ip, node } = JSON.parse(body) as { ip: string; node: string };
        await assign(ip, node);
        res.end(JSON.stringify({ ip, node }));
      } else if (req.url === '/v1/assignments') {
        res.end(JSON.stringify(Object.fromEntries(assigned)));
      } else if (req.url === '/v1/counters') {
        const c = parseCounters(await o.exec.run('nft', ['-j', 'list', 'table', 'inet', 'ngd_fabric']));
        res.end(JSON.stringify(Object.fromEntries(c)));
      } else {
        res.statusCode = 404;
        res.end('{}');
      }
    } catch (err) {
      res.statusCode = 400;
      res.end(JSON.stringify({ error: 'FABRIC', message: (err as Error).message }));
    }
  });
  await new Promise<void>((r) => server.listen(o.port ?? 9000, o.host ?? '0.0.0.0', () => r()));
  log('fabric.listening', { port: o.port ?? 9000, nodes: o.nodes });
  return { server, assign, assigned };
}
