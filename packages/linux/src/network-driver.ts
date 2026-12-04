import type { CapabilityReport, EgressBarrier, Logger, NetworkDriver } from '@ngd/shared';
import type { Exec } from './exec.ts';
import { NfqueueHolder, wakesCheckpoint, type SpawnFn } from './nfqueue.ts';
import { commitConntrack } from './topology.ts';
import { renderHoldTable, type HoldEntry } from './nft.ts';
import { assertIPv4, assertSafeId, GW_NS, preferredQueue, WK_GATEWAY_IP, wkNs, wkVeth } from './names.ts';

interface Wk {
  vip: string;
  ns: string;
  veth: string;
  queue: number;
  locked: boolean;
  epoch: number;
  holder: NfqueueHolder | null;
  generation: number;
  sinceBarrier: number;
  onEgress?: () => void;
}

export interface LinuxNetworkOptions {
  exec: Exec;
  /** Path to the compiled ngd-nfq helper. */
  nfqBinary?: string;
  spawn?: SpawnFn;
  log?: Logger;
  /** conntrackd instance configs (one per peer): committed on promote/resume (`conntrackd -c`). */
  conntrackdConfs?: string[];
}

/**
 * Real NetworkDriver: one netns per workload (`ngd-wk-<id>`, VIP /32 on eth0) attached by a
 * veth to ngd-gw-ns, where every egress packet is stamped with the local epoch mark and
 * held in a per-workload NFQUEUE until the agent releases it after `ackCheckpoint(T1)`.
 */
export class LinuxNetworkDriver implements NetworkDriver {
  readonly name = 'linux-netns-nfqueue';
  private wks = new Map<string, Wk>();
  private exec: Exec;
  private opts: LinuxNetworkOptions;
  private nftChain: Promise<void> = Promise.resolve();

  constructor(opts: LinuxNetworkOptions) {
    this.exec = opts.exec;
    this.opts = opts;
  }

  async check(): Promise<CapabilityReport> {
    const details: Record<string, unknown> = {};
    let ok = true;
    const probe = async (k: string, cmd: string, args: string[], netns?: string) => {
      try {
        details[k] = (await this.exec.run(cmd, args, { netns })).trim().split('\n')[0] || 'ok';
      } catch (err) {
        ok = false;
        details[k] = `FAILED: ${(err as Error).message}`;
      }
    };
    await probe('iproute2', 'ip', ['-V']);
    await probe('nftables', 'nft', ['--version']);
    await probe('gatewayNs', 'ip', ['link', 'show', 'lo'], GW_NS);
    await probe('nfqHelper', 'test', ['-x', this.opts.nfqBinary ?? '/usr/local/bin/ngd-nfq']);
    return { ok, driver: this.name, details };
  }

  async createNamespace(workloadId: string, vip: string): Promise<void> {
    assertSafeId(workloadId);
    assertIPv4(vip);
    if (this.wks.has(workloadId)) return;
    const ns = wkNs(workloadId);
    const veth = wkVeth(workloadId);
    const wk: Wk = { vip, ns, veth, queue: this.allocQueue(workloadId), locked: true, epoch: 0, holder: null, generation: 0, sinceBarrier: 0 };
    this.wks.set(workloadId, wk);
    try {
      const x = this.exec;
      // Leftovers from a crashed agent must not leak into the new namespace.
      await x.run('ip', ['netns', 'del', ns], { allowFail: true });
      await x.run('ip', ['-n', GW_NS, 'link', 'del', veth], { allowFail: true });
      await x.run('ip', ['netns', 'add', ns]);
      await x.run('ip', ['link', 'add', veth, 'netns', GW_NS, 'type', 'veth', 'peer', 'name', 'eth0', 'netns', ns]);
      // Workload side: VIP /32, link-local next hop. The process sees a stable address forever.
      await x.run('ip', ['-n', ns, 'link', 'set', 'lo', 'up']);
      await x.run('ip', ['-n', ns, 'addr', 'add', `${vip}/32`, 'dev', 'eth0']);
      await x.run('ip', ['-n', ns, 'link', 'set', 'eth0', 'up']);
      await x.run('ip', ['-n', ns, 'route', 'add', WK_GATEWAY_IP, 'dev', 'eth0', 'scope', 'link']);
      await x.run('ip', ['-n', ns, 'route', 'add', 'default', 'via', WK_GATEWAY_IP, 'dev', 'eth0']);
      // Gateway side.
      await x.run('ip', ['-n', GW_NS, 'addr', 'add', `${WK_GATEWAY_IP}/32`, 'dev', veth]);
      await x.run('ip', ['-n', GW_NS, 'link', 'set', veth, 'up']);
      // No `<vip>/32 dev <veth>` route yet: a standby (or a not-yet-admitted replica) must not
      // attract traffic for the VIP. The route is installed on unlock (this node is the admitted
      // ACTIVE) and withdrawn by the gateway when a fence admits another node.
      // Starts LOCKED (drop both directions) before anything can run inside.
      await this.syncNft();
      await this.startHolder(workloadId, wk);
    } catch (err) {
      await this.destroy(workloadId).catch(() => {});
      throw err;
    }
  }

  watchEgress(workloadId: string, fn: () => void): void {
    const wk = this.wks.get(workloadId);
    if (wk) wk.onEgress = fn;
  }

  async lock(workloadId: string): Promise<void> {
    const wk = this.wks.get(workloadId);
    if (!wk || wk.locked) return;
    wk.locked = true;
    // Already-queued packets stay held: they may still be released once a checkpoint
    // containing them is acknowledged (and are re-checked against the fence on release).
    await this.syncNft();
  }

  async unlock(workloadId: string, epoch: number): Promise<void> {
    const wk = this.wks.get(workloadId);
    if (!wk) throw new Error(`netns ${workloadId} missing`);
    if (!wk.holder?.alive) await this.startHolder(workloadId, wk);
    // New holder of this workload on this node (promote/resume): adopt the flows the previous
    // ACTIVE's gateway replicated to us, so they keep matching statefully from packet one.
    if (epoch !== wk.epoch && this.opts.conntrackdConfs?.length) {
      const t0 = performance.now();
      await commitConntrack(this.exec, this.opts.conntrackdConfs);
      this.opts.log?.info('network.conntrack_committed', { workloadId, epoch, instances: this.opts.conntrackdConfs.length, ms: Math.round(performance.now() - t0) });
    }
    wk.epoch = epoch;
    wk.locked = false;
    await this.syncNft();
    // Local + inbound traffic for the VIP now terminates here (other nodes reach it via the provider).
    await this.exec.run('ip', ['-n', GW_NS, 'route', 'replace', `${wk.vip}/32`, 'dev', wk.veth]);
  }

  barrier(workloadId: string): EgressBarrier {
    const wk = this.wks.get(workloadId);
    if (!wk?.holder) return 0;
    wk.sinceBarrier = 0;
    return wk.holder.barrier();
  }

  release(workloadId: string, barrier: EgressBarrier): void {
    this.wks.get(workloadId)?.holder?.acceptBatch(barrier);
  }

  held(workloadId: string): number {
    return this.wks.get(workloadId)?.holder?.held ?? 0;
  }

  /** Drop everything held (used when a checkpoint can never be acknowledged, e.g. demotion). */
  dropHeld(workloadId: string): number {
    return this.wks.get(workloadId)?.holder?.dropAll() ?? 0;
  }

  queueOf(workloadId: string): number | null {
    return this.wks.get(workloadId)?.queue ?? null;
  }

  async destroy(workloadId: string): Promise<void> {
    const wk = this.wks.get(workloadId);
    if (!wk) return;
    this.wks.delete(workloadId);
    wk.holder?.close();
    await this.syncNft();
    await this.exec.run('ip', ['netns', 'del', wk.ns], { allowFail: true });
    await this.exec.run('ip', ['-n', GW_NS, 'link', 'del', wk.veth], { allowFail: true });
  }

  private async startHolder(workloadId: string, wk: Wk) {
    wk.generation++;
    const holder = await NfqueueHolder.open(
      wk.queue,
      {
        netns: GW_NS,
        binary: this.opts.nfqBinary,
        spawn: this.opts.spawn,
        onPacket: (_id, info) => {
          // Activity gate. Bare ACKs are held but do not start a checkpoint by themselves.
          if (!wakesCheckpoint(info)) return;
          if (++wk.sinceBarrier === 1) wk.onEgress?.();
        },
        onExit: (code, error) => {
          this.opts.log?.error('network.holder_exited', { workloadId, queue: wk.queue, code, error });
        },
      },
      wk.generation,
    );
    wk.holder?.close();
    wk.holder = holder;
  }

  private allocQueue(workloadId: string): number {
    const used = new Set([...this.wks.values()].map((w) => w.queue));
    let q = preferredQueue(workloadId);
    while (used.has(q)) q = q >= 65535 ? 1000 : q + 1;
    return q;
  }

  /** Serialize atomic table replacements (each `nft -f` is one kernel transaction). */
  private syncNft(): Promise<void> {
    const run = this.nftChain.then(() => {
      const entries: HoldEntry[] = [...this.wks].map(([workloadId, w]) => ({ workloadId, vip: w.vip, veth: w.veth, queue: w.queue, locked: w.locked, epoch: w.epoch }));
      return this.exec.run('nft', ['-f', '-'], { netns: GW_NS, input: renderHoldTable(entries) }).then(() => {});
    });
    this.nftChain = run.catch(() => {});
    return run;
  }
}
