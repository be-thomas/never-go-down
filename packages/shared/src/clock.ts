// Injectable clock so every timing-dependent component (heartbeats, watchdog,
// sync loops, simulated processes) can run deterministically under test.

export type TimerId = { readonly __timer: unique symbol } | number | object;

export interface Clock {
  now(): number;
  setTimeout(fn: () => void, ms: number): TimerId;
  setInterval(fn: () => void, ms: number): TimerId;
  clear(id: TimerId | undefined): void;
}

export const realClock: Clock = {
  now: () => Date.now(),
  setTimeout: (fn, ms) => {
    const t = setTimeout(fn, ms);
    t.unref?.();
    return t as unknown as TimerId;
  },
  setInterval: (fn, ms) => {
    const t = setInterval(fn, ms);
    t.unref?.();
    return t as unknown as TimerId;
  },
  clear: (id) => {
    if (id !== undefined) clearTimeout(id as unknown as NodeJS.Timeout);
  },
};

interface FakeTimer {
  id: number;
  at: number;
  every: number | null;
  fn: () => void;
}

/** Let all pending promise chains (in-process RPCs) settle. */
export async function flushAsync(rounds = 3): Promise<void> {
  for (let i = 0; i < rounds; i++) await new Promise<void>((r) => setImmediate(r));
}

/** Deterministic virtual clock. `advance()` fires timers in time order and lets async work settle between them. */
export class FakeClock implements Clock {
  private t: number;
  private seq = 0;
  private timers = new Map<number, FakeTimer>();

  constructor(start = 1_700_000_000_000) {
    this.t = start;
  }

  now(): number {
    return this.t;
  }

  setTimeout(fn: () => void, ms: number): TimerId {
    const id = ++this.seq;
    this.timers.set(id, { id, at: this.t + Math.max(0, ms), every: null, fn });
    return id;
  }

  setInterval(fn: () => void, ms: number): TimerId {
    const id = ++this.seq;
    const every = Math.max(1, ms);
    this.timers.set(id, { id, at: this.t + every, every, fn });
    return id;
  }

  clear(id: TimerId | undefined): void {
    if (typeof id === 'number') this.timers.delete(id);
  }

  async advance(ms: number): Promise<void> {
    const target = this.t + ms;
    await flushAsync();
    for (;;) {
      let next: FakeTimer | undefined;
      for (const timer of this.timers.values()) {
        if (timer.at <= target && (!next || timer.at < next.at || (timer.at === next.at && timer.id < next.id))) next = timer;
      }
      if (!next) break;
      this.t = Math.max(this.t, next.at);
      if (next.every === null) this.timers.delete(next.id);
      else next.at += next.every;
      try {
        next.fn();
      } catch (err) {
        // Timer callbacks must not take the virtual clock down; surface loudly.
        console.error('[FakeClock] timer threw', err);
      }
      await flushAsync();
    }
    this.t = target;
    await flushAsync();
  }
}
