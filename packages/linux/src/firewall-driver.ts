import type { FenceRule, FirewallDriver } from '@ngd/shared';
import type { Exec } from './exec.ts';
import { parseCounters, renderFenceTable, type FenceEntry } from './nft.ts';
import { GW_NS, nft } from './names.ts';

/**
 * Per-node ngd-gateway firewall: mirrors every SET_EPOCH into the `ngd_fence` table inside
 * ngd-gw-ns. Only egress from (allowed_node == this node && meta mark == epoch) passes;
 * everything else for the VIP is `counter drop`. Each apply is one atomic nft transaction,
 * and the fence only counts as installed once `nft -f` has returned.
 */
export class NftFirewallDriver implements FirewallDriver {
  readonly name = 'nftables';
  private fences = new Map<string, FenceEntry>();
  private chain: Promise<void> = Promise.resolve();
  private selfNodeId: string;
  private exec: Exec;
  private netns: string;

  constructor(selfNodeId: string, exec: Exec, netns: string = GW_NS) {
    this.selfNodeId = selfNodeId;
    this.exec = exec;
    this.netns = netns;
  }

  /** Install the (empty, fail-closed) table at boot. */
  init(): Promise<void> {
    return this.write(this.fences);
  }

  applyFence(rule: FenceRule): Promise<void> {
    const run = this.chain.then(async () => {
      const next = new Map(this.fences);
      next.set(rule.workloadId, { workloadId: rule.workloadId, vip: rule.vip, epoch: rule.epoch, activeNodeId: rule.activeNodeId });
      await this.write(next);
      this.fences = next; // only after the kernel accepted the transaction
      // Another node is the admitted ACTIVE: stop terminating the VIP here, so local clients and
      // late inbound packets go out to the provider (which routes the VIP to that node).
      if (rule.activeNodeId !== null && rule.activeNodeId !== this.selfNodeId) {
        await this.exec.run('ip', ['route', 'del', `${rule.vip}/32`], { netns: this.netns, allowFail: true });
      }
    });
    this.chain = run.catch(() => {});
    return run;
  }

  current(): FenceEntry[] {
    return [...this.fences.values()];
  }

  /** Packet counters keyed by rule comment (`ngd:<wid>:stale`, `ngd:<wid>:locked`, ...). */
  async counters(): Promise<Map<string, { packets: number; bytes: number }>> {
    return parseCounters(await this.exec.run('nft', ['-j', 'list', 'table', 'inet', nft.fenceTable], { netns: this.netns }));
  }

  private async write(fences: Map<string, FenceEntry>) {
    await this.exec.run('nft', ['-f', '-'], { netns: this.netns, input: renderFenceTable(this.selfNodeId, [...fences.values()]) });
  }
}
