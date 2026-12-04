// Host provisioning for one ngd node (idempotent; safe to re-run at agent start).
//
//   root ns:   eth0 (underlay)   wg0 10.98.0.<i>/16 (mesh)   ngd-gw0 10.97.<i>.1/24
//   ngd-gw-ns: ngd-up 10.97.<i>.2/24  + one veth per workload  + ngd_fence / ngd_hold tables
//              + conntrackd (one FTFW instance per peer) + ngd-gateway
//   ngd-wk-<id>: eth0 = <vip>/32, default via 169.254.99.1

import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import type { Exec } from './exec.ts';
import { renderConntrackdConf, renderWireguardConf, type MeshPeer } from './mesh.ts';
import { renderFenceTable, renderHoldTable } from './nft.ts';
import { renderFloatingNat } from './floating-ip.ts';
import { assertIPv4, GW_NS, GW_UPLINK, MESH_CIDR, nodeAddrs, ROOT_UPLINK, VIP_CIDR, VIP_ROUTE_TABLE, VIP_RULE_PREF, WG_IFACE } from './names.ts';

export interface GatewayNsOptions {
  nodeId: string;
  index: number;
  /**
   * How workload VIPs leave the node:
   *  - 'routed'     the provider/fabric routes the VIP itself (dev fabric, BYOIP/anycast) — no NAT;
   *  - floating     provider floating IPs: VIP <-> public IP NAT (same map on every node);
   *  - 'masquerade' NAT to this node's own address (single-node dev only: flows cannot move).
   */
  egress?: 'routed' | 'masquerade' | { floating: Array<{ vip: string; publicIp: string }> };
  /**
   * Routed egress: where VIP-addressed traffic from local workloads goes (workload -> workload on
   * another node). The provider router / fabric that routes VIPs. Default: the host's default gateway.
   */
  vipNexthop?: string;
}

async function exists(x: Exec, args: string[], netns?: string): Promise<boolean> {
  try {
    await x.run('ip', args, { netns });
    return true;
  } catch {
    return false;
  }
}

export async function ensureGatewayNs(x: Exec, o: GatewayNsOptions): Promise<void> {
  const a = nodeAddrs(o.index);
  // A host (or container) restart leaves /run/netns entries whose namespaces are gone: probe each
  // ngd netns and drop the stale ones, so a rebooted node provisions from a clean slate.
  const listed = (await x.run('ip', ['netns', 'list'])).split('\n').map((l) => l.split(' ')[0]!).filter((n) => n.startsWith('ngd-'));
  const live = new Set<string>();
  for (const ns of listed) {
    if (await exists(x, ['-n', ns, 'link', 'show', 'lo'])) live.add(ns);
    else await x.run('ip', ['netns', 'del', ns], { allowFail: true });
  }
  if (!live.has(GW_NS)) await x.run('ip', ['netns', 'add', GW_NS]);
  if (!(await exists(x, ['link', 'show', ROOT_UPLINK]))) {
    await x.run('ip', ['link', 'add', ROOT_UPLINK, 'type', 'veth', 'peer', 'name', GW_UPLINK, 'netns', GW_NS]);
  }
  await x.run('ip', ['addr', 'replace', `${a.rootUplink}/24`, 'dev', ROOT_UPLINK]);
  await x.run('ip', ['link', 'set', ROOT_UPLINK, 'up']);
  await x.run('ip', ['-n', GW_NS, 'link', 'set', 'lo', 'up']);
  await x.run('ip', ['-n', GW_NS, 'addr', 'replace', `${a.gwUplink}/24`, 'dev', GW_UPLINK]);
  await x.run('ip', ['-n', GW_NS, 'link', 'set', GW_UPLINK, 'up']);
  await x.run('ip', ['-n', GW_NS, 'route', 'replace', 'default', 'via', a.rootUplink]);
  await x.run('ip', ['route', 'replace', VIP_CIDR, 'via', a.gwUplink]);

  await x.run('sysctl', ['-qw', 'net.ipv4.ip_forward=1']);
  await x.run('sysctl', ['-qw', 'net.ipv4.ip_forward=1'], { netns: GW_NS });
  // Fail closed from the first moment: no fences, no holds -> every VIP packet is dropped.
  // The fence table references ct, which also hooks conntrack into this netns.
  await x.run('nft', ['-f', '-'], { netns: GW_NS, input: renderFenceTable(o.nodeId, []) });
  await x.run('nft', ['-f', '-'], { netns: GW_NS, input: renderHoldTable([]) });
  // A restored/adopted flow may have missed window updates: accept it rather than marking it INVALID.
  await x.run('sysctl', ['-qw', 'net.netfilter.nf_conntrack_tcp_be_liberal=1'], { netns: GW_NS });
  // Always emit conntrack events here (the default of 2 only attaches the event extension
  // opportunistically, and flows created without it are never announced to conntrackd).
  await x.run('sysctl', ['-qw', 'net.netfilter.nf_conntrack_events=1'], { netns: GW_NS });

  const egress = o.egress ?? 'masquerade';
  // Without this rule, VIP traffic leaving ngd-gw-ns would match the VIP_CIDR route above and be
  // sent straight back in (internal connections to a workload ACTIVE on another node).
  await x.run('ip', ['rule', 'del', 'pref', String(VIP_RULE_PREF)], { allowFail: true });
  if (egress === 'routed') {
    const nh = o.vipNexthop ?? defaultGateway(await x.run('ip', ['-4', 'route', 'show', 'default']));
    if (nh) {
      assertIPv4(nh);
      await x.run('ip', ['route', 'replace', 'default', 'via', nh, 'table', String(VIP_ROUTE_TABLE)]);
      await x.run('ip', ['rule', 'add', 'pref', String(VIP_RULE_PREF), 'iif', ROOT_UPLINK, 'to', VIP_CIDR, 'lookup', String(VIP_ROUTE_TABLE)]);
    }
    await x.run('nft', ['-f', '-'], { input: 'table ip ngd_snat\ndelete table ip ngd_snat\n' });
  } else if (egress === 'masquerade') {
    await x.run('nft', ['-f', '-'], {
      input: [
        'table ip ngd_snat',
        'delete table ip ngd_snat',
        'table ip ngd_snat {',
        '  chain postrouting {',
        '    type nat hook postrouting priority 100; policy accept;',
        `    ip saddr ${VIP_CIDR} oifname != "${WG_IFACE}" ip daddr != ${MESH_CIDR} masquerade`,
        '  }',
        '}',
        '',
      ].join('\n'),
    });
  } else {
    await x.run('nft', ['-f', '-'], { input: renderFloatingNat(egress.floating) });
  }
}

export function defaultGateway(ipRouteShowDefault: string): string | undefined {
  return /default via (\d+\.\d+\.\d+\.\d+)/.exec(ipRouteShowDefault)?.[1];
}

/** WireGuard mesh on wg0. Keys are generated by `ensureWireguardKey`. */
export async function ensureWireguard(x: Exec, o: { index: number; privateKey: string; peers: MeshPeer[] }): Promise<void> {
  const a = nodeAddrs(o.index);
  if (!(await exists(x, ['link', 'show', WG_IFACE]))) await x.run('ip', ['link', 'add', WG_IFACE, 'type', 'wireguard']);
  await x.run('wg', ['setconf', WG_IFACE, '/dev/stdin'], { input: renderWireguardConf({ privateKey: o.privateKey, peers: o.peers }) });
  await x.run('ip', ['addr', 'replace', `${a.wg}/16`, 'dev', WG_IFACE]);
  await x.run('ip', ['link', 'set', WG_IFACE, 'up']);
  for (const p of o.peers) await x.run('ip', ['route', 'replace', nodeAddrs(p.index).uplinkNet, 'dev', WG_IFACE]);
}

export async function ensureWireguardKey(x: Exec): Promise<{ privateKey: string; publicKey: string }> {
  const privateKey = (await x.run('wg', ['genkey'])).trim();
  const publicKey = (await x.run('wg', ['pubkey'], { input: privateKey + '\n' })).trim();
  return { privateKey, publicKey };
}

/** One conntrackd (Mode FTFW) per peer inside ngd-gw-ns. Returns the config paths. */
export async function startConntrackd(x: Exec, o: { index: number; peers: Array<{ nodeId: string; index: number }>; runDir: string }): Promise<string[]> {
  mkdirSync(o.runDir, { recursive: true });
  const confs: string[] = [];
  for (const peer of o.peers) {
    const path = join(o.runDir, `conntrackd-${peer.nodeId}.conf`);
    writeFileSync(path, renderConntrackdConf({ selfIndex: o.index, peer, runDir: o.runDir }));
    await x.run('rm', ['-f', join(o.runDir, `conntrackd-${peer.nodeId}.lock`)]);
    await x.run('conntrackd', ['-C', path, '-d'], { netns: GW_NS });
    // After a node restart: ask the peer to resend its flows (FTFW resync request).
    await x.run('conntrackd', ['-C', path, '-n'], { netns: GW_NS, allowFail: true });
    confs.push(path);
  }
  return confs;
}

/**
 * Promote/resume hook: commit the external cache (flows learned from peers) into this
 * node's kernel conntrack table, so established workload flows keep matching statefully.
 */
export async function commitConntrack(x: Exec, confs: string[]): Promise<void> {
  for (const c of confs) await x.run('conntrackd', ['-C', c, '-c'], { netns: GW_NS, allowFail: true });
}

/** NGD_EGRESS: "routed" | "masquerade" | "floating:10.99.0.2=203.0.113.10,10.99.0.3=203.0.113.11" */
export function parseEgress(v: string | undefined): GatewayNsOptions['egress'] {
  if (!v || v === 'masquerade') return 'masquerade';
  if (v === 'routed') return 'routed';
  if (v.startsWith('floating:')) {
    return {
      floating: v
        .slice('floating:'.length)
        .split(',')
        .filter(Boolean)
        .map((p) => {
          const [vip, publicIp] = p.split('=');
          if (!vip || !publicIp) throw new Error(`bad floating map entry ${p}`);
          return { vip, publicIp };
        }),
    };
  }
  throw new Error(`unknown NGD_EGRESS ${v}`);
}
