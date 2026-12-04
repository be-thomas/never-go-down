// Pure nftables renderers (unit-tested on macOS) for the two tables inside ngd-gw-ns.
//
// Packet path for workload egress, all inside ngd-gw-ns:
//
//   prerouting  -150  ngd_hold.stamp     iifname <wk veth> ip saddr <vip>  meta mark set <local epoch>
//   forward        0  ngd_hold.forward   unlocked: queue num <q> (NFQUEUE holder, no bypass = fail closed)
//                                         locked:   counter drop in both directions (network-lock, no RSTs)
//   forward       10  ngd_fence.forward  SET_EPOCH fence: admit only (allowed_node == self && mark == epoch),
//                                         everything else for the VIP / VIP range -> counter drop
//
// `accept` in one base chain does not skip later base chains on the same hook (`drop` is final).
// The fence deliberately runs AFTER the hold: a packet released from NFQUEUE (NF_ACCEPT resumes at
// the next hook entry) is checked against the fence current at release time, so a zombie that
// releases late is still dropped by its own gateway. Anything dropped there is still in the
// checkpointed TCP send queue, and the new ACTIVE retransmits it.
//
// Workload <-> workload traffic between nodes (internal connections) crosses ngd-gw-ns twice: the
// sender's (local veth -> uplink) and the receiver's (uplink -> local veth). The fence and hold
// rules only judge the LOCAL side of a packet (egress: from a local veth; ingress: to a local
// veth), so a reply from a VIP that is ACTIVE on another node is not mistaken for a zombie here.
// A VIP routed in and straight back out of the uplink (not ACTIVE here) is dropped: no loops.

import { assertIPv4, GW_UPLINK, nft, VIP_CIDR } from './names.ts';

export interface FenceEntry {
  workloadId: string;
  vip: string;
  epoch: number;
  /** null = network-lock. */
  activeNodeId: string | null;
}

export interface HoldEntry {
  workloadId: string;
  vip: string;
  veth: string;
  queue: number;
  /** Network-lock: drop both directions. */
  locked: boolean;
  /** Epoch this replica was promoted/resumed at (stamped as the packet mark). */
  epoch: number;
}

function q(s: string): string {
  if (!/^[A-Za-z0-9:._@-]{1,120}$/.test(s)) throw new Error(`unsafe nft token: ${JSON.stringify(s)}`);
  return s;
}

function checkEpoch(e: number): void {
  if (!Number.isInteger(e) || e < 0 || e > 0xffffffff) throw new Error(`epoch out of range for a 32-bit mark: ${e}`);
}

/** `nft -f` script that atomically replaces a whole table (create-if-missing, delete, re-add in one transaction). */
export function atomicReplace(table: string, body: string[]): string {
  return [`table inet ${table}`, `delete table inet ${table}`, `table inet ${table} {`, ...body, `}`, ''].join('\n');
}

export function renderFenceTable(selfNodeId: string, fences: FenceEntry[]): string {
  const egress: string[] = [];
  const ingress: string[] = [];
  for (const f of [...fences].sort((a, b) => a.workloadId.localeCompare(b.workloadId))) {
    assertIPv4(f.vip);
    checkEpoch(f.epoch);
    const id = q(f.workloadId);
    if (f.activeNodeId === selfNodeId) {
      egress.push(`    ip saddr ${f.vip} meta mark ${f.epoch} counter return comment "ngd:${id}:admit:e${f.epoch}"`);
      egress.push(`    ip saddr ${f.vip} counter drop comment "ngd:${id}:stale"`);
      ingress.push(`    ip daddr ${f.vip} return`);
    } else {
      const why = f.activeNodeId === null ? 'locked' : 'fenced';
      egress.push(`    ip saddr ${f.vip} counter drop comment "ngd:${id}:${why}"`);
      ingress.push(`    ip daddr ${f.vip} counter drop comment "ngd:${id}:${why}-in"`);
    }
  }
  return atomicReplace(nft.fenceTable, [
    `  chain forward {`,
    `    type filter hook forward priority 10; policy accept;`,
    // Referencing ct keeps conntrack hooked into ngd-gw-ns (it is per-netns and on demand), which
    // conntrackd replicates; with nf_conntrack_tcp_be_liberal=1 this counter should stay ~0.
    `    ct state invalid counter comment "ngd:ct-invalid"`,
    `    iifname "${GW_UPLINK}" oifname "${GW_UPLINK}" counter drop comment "ngd:hairpin"`,
    `    iifname != "${GW_UPLINK}" ip saddr ${VIP_CIDR} jump egress`,
    `    oifname != "${GW_UPLINK}" ip daddr ${VIP_CIDR} jump ingress`,
    `  }`,
    `  chain egress {`,
    ...egress,
    `    counter drop comment "ngd:unfenced"`,
    `  }`,
    `  chain ingress {`,
    ...ingress,
    `    counter drop comment "ngd:unfenced-in"`,
    `  }`,
  ]);
}

export function renderHoldTable(entries: HoldEntry[]): string {
  const mark: string[] = [];
  const fwd: string[] = [];
  for (const e of [...entries].sort((a, b) => a.workloadId.localeCompare(b.workloadId))) {
    assertIPv4(e.vip);
    checkEpoch(e.epoch);
    const id = q(e.workloadId);
    const veth = q(e.veth);
    if (!Number.isInteger(e.queue) || e.queue < 0 || e.queue > 65535) throw new Error(`bad queue ${e.queue}`);
    if (e.locked) {
      fwd.push(`    iifname "${veth}" counter drop comment "ngd:${id}:lock-out"`);
      fwd.push(`    oifname "${veth}" counter drop comment "ngd:${id}:lock-in"`);
    } else {
      mark.push(`    iifname "${veth}" ip saddr ${e.vip} meta mark set ${e.epoch}`);
      fwd.push(`    iifname "${veth}" ip saddr ${e.vip} counter queue num ${e.queue} comment "ngd:${id}:hold"`);
      fwd.push(`    iifname "${veth}" counter drop comment "ngd:${id}:spoof"`);
    }
  }
  return atomicReplace(nft.holdTable, [
    `  chain stamp {`,
    `    type filter hook prerouting priority -150; policy accept;`,
    ...mark,
    `  }`,
    `  chain forward {`,
    `    type filter hook forward priority 0; policy accept;`,
    ...fwd,
    `    iifname != "${GW_UPLINK}" ip saddr ${VIP_CIDR} counter drop comment "ngd:unknown"`,
    `  }`,
  ]);
}

/** Counters keyed by rule comment, from `nft -j list table inet <t>`. */
export function parseCounters(json: string): Map<string, { packets: number; bytes: number }> {
  const out = new Map<string, { packets: number; bytes: number }>();
  const doc = JSON.parse(json) as { nftables?: Array<Record<string, unknown>> };
  for (const item of doc.nftables ?? []) {
    const rule = item.rule as { comment?: string; expr?: Array<Record<string, unknown>> } | undefined;
    if (!rule?.comment) continue;
    for (const ex of rule.expr ?? []) {
      const c = ex.counter as { packets: number; bytes: number } | undefined;
      if (c) out.set(rule.comment, { packets: c.packets, bytes: c.bytes });
    }
  }
  return out;
}
