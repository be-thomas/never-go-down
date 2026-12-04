import { unreachable } from './rpc.ts';

/**
 * In-process network fabric for the simulator and tests. Endpoints are named
 * ("router", "gateway", node ids). Supports crashed endpoints and symmetric
 * link partitions. A partition that appears while a call is in flight drops
 * the response, like a real network.
 */
export class SimNetwork {
  private downSet = new Set<string>();
  private cut = new Set<string>();

  private key(a: string, b: string) {
    return a < b ? `${a}|${b}` : `${b}|${a}`;
  }

  reachable(from: string, to: string): boolean {
    return !this.downSet.has(from) && !this.downSet.has(to) && !this.cut.has(this.key(from, to));
  }

  private holes = new Map<string, (ms: number) => Promise<void>>();
  private holeMs = 0;

  /**
   * Black-hole an endpoint (a host that died without a reset: SYNs go unanswered). Calls to or
   * from it wait `ms` on the given timer (the caller's RPC timeout), then fail as unreachable.
   */
  blackhole(id: string, ms: number, sleep: (ms: number) => Promise<void>) {
    this.holeMs = ms;
    this.holes.set(id, sleep);
  }
  unhole(id: string) {
    this.holes.delete(id);
  }

  async call<T>(from: string, to: string, fn: () => Promise<T> | T): Promise<T> {
    const hole = this.holes.get(to) ?? this.holes.get(from);
    if (hole) {
      await hole(this.holeMs);
      throw unreachable(from, to);
    }
    if (!this.reachable(from, to)) throw unreachable(from, to);
    await Promise.resolve();
    const out = await fn();
    if (!this.reachable(from, to)) throw unreachable(to, from);
    return out;
  }

  /** One-way datagram (egress packets). Returns false if dropped. */
  send(from: string, to: string, fn: () => void): boolean {
    if (!this.reachable(from, to)) return false;
    fn();
    return true;
  }

  setDown(id: string, down: boolean) {
    if (down) this.downSet.add(id);
    else this.downSet.delete(id);
  }
  isDown(id: string) {
    return this.downSet.has(id);
  }
  partition(a: string, b: string) {
    this.cut.add(this.key(a, b));
  }
  heal(a: string, b: string) {
    this.cut.delete(this.key(a, b));
  }
  isPartitioned(a: string, b: string) {
    return this.cut.has(this.key(a, b));
  }
  healAll() {
    this.cut.clear();
  }
}
