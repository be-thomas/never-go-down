// Node-side half of provider floating IPs (the API drivers live in @ngd/router).
import { assertIPv4, ROOT_UPLINK, VIP_CIDR } from './names.ts';

/**
 * Node-side NAT for provider floating IPs (root ns): VIP egress leaves as its public IP and
 * the public IP is translated back to the VIP. Installed identically on every node; only the
 * node the provider currently routes the public IP to ever sees its traffic.
 */
export function renderFloatingNat(map: Array<{ vip: string; publicIp: string }>, wgIface = 'wg0'): string {
  for (const m of map) {
    assertIPv4(m.vip);
    assertIPv4(m.publicIp);
  }
  const dnat = map.map((m) => `${m.publicIp} : ${m.vip}`).join(', ');
  const snat = map.map((m) => `${m.vip} : ${m.publicIp}`).join(', ');
  return [
    'table ip ngd_snat',
    'delete table ip ngd_snat',
    'table ip ngd_snat {',
    '  chain prerouting {',
    '    type nat hook prerouting priority -100; policy accept;',
    // Only traffic arriving from the provider: a local workload dialing another workload's public
    // IP must leave through the provider (which routes it to wherever that workload is ACTIVE).
    ...(map.length ? [`    iifname != "${ROOT_UPLINK}" dnat to ip daddr map { ${dnat} }`] : []),
    '  }',
    '  chain postrouting {',
    '    type nat hook postrouting priority 100; policy accept;',
    ...(map.length ? [`    ip saddr ${VIP_CIDR} oifname != "${wgIface}" snat to ip saddr map { ${snat} }`] : []),
    '  }',
    '}',
    '',
  ].join('\n');
}
