import { createHash } from 'node:crypto';

/** Host-side layout shared by the agent, the gateway and the provisioning script. */
export const GW_NS = 'ngd-gw-ns';
/** veth between the host root ns and ngd-gw-ns. */
export const ROOT_UPLINK = 'ngd-gw0';
export const GW_UPLINK = 'ngd-up';
/** WireGuard mesh between nodes (host root ns). */
export const WG_IFACE = 'wg0';
export const WG_PORT = 51820;
export const MESH_CIDR = '10.98.0.0/16';
export const VIP_CIDR = '10.99.0.0/16';
/** Policy-routing table (root ns) for VIP-bound traffic leaving ngd-gw-ns: to the provider, never back in. */
export const VIP_ROUTE_TABLE = 199;
export const VIP_RULE_PREF = 199;
/** Link-local next hop every workload netns uses (one address on every gw-side veth). */
export const WK_GATEWAY_IP = '169.254.99.1';

export const nft = {
  /** Owned by ngd-gateway: epoch fencing (SET_EPOCH). */
  fenceTable: 'ngd_fence',
  /** Owned by the agent: epoch marks, NFQUEUE holding, network-lock. */
  holdTable: 'ngd_hold',
};

function h(id: string, n: number): string {
  return createHash('sha256').update(id).digest('hex').slice(0, n);
}

/** Workload network namespace. */
export function wkNs(workloadId: string): string {
  return `ngd-wk-${workloadId}`;
}

/** gw-side veth name (IFNAMSIZ = 15, so ids are hashed). The netns side is always `eth0`. */
export function wkVeth(workloadId: string): string {
  return `nk${h(workloadId, 10)}`;
}

/** Preferred NFQUEUE number for a workload; the agent linearly probes on local collisions. */
export function preferredQueue(workloadId: string): number {
  return 1000 + (parseInt(h(workloadId, 8), 16) % 60000);
}

/** Per-node addressing: root wg0 10.98.0.<i>, gw-ns uplink 10.97.<i>.2 (unique, routed over the mesh). */
export function nodeAddrs(index: number) {
  if (!Number.isInteger(index) || index < 1 || index > 254) throw new Error(`node index must be 1..254, got ${index}`);
  return {
    wg: `10.98.0.${index}`,
    rootUplink: `10.97.${index}.1`,
    gwUplink: `10.97.${index}.2`,
    uplinkNet: `10.97.${index}.0/24`,
  };
}

export function assertSafeId(id: string): void {
  if (!/^[a-z0-9][a-z0-9-]{0,62}$/.test(id)) throw new Error(`unsafe workload/node id for Linux names: ${JSON.stringify(id)}`);
}

export function assertIPv4(ip: string): void {
  const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(ip);
  if (!m || m.slice(1).some((o) => Number(o) > 255)) throw new Error(`not an IPv4 address: ${JSON.stringify(ip)}`);
}
