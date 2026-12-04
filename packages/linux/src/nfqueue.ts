import { spawn as nodeSpawn, type ChildProcess } from 'node:child_process';
import { createInterface } from 'node:readline';
import { inNetns } from './exec.ts';

export type SpawnFn = (cmd: string, args: string[]) => ChildProcess;

export interface HolderOptions {
  /** Run the helper inside this netns (ngd-gw-ns). */
  netns?: string;
  /** Path of the compiled native/ngd-nfq.c helper. */
  binary?: string;
  spawn?: SpawnFn;
  /** Every queued packet (after the holder has recorded it). `len`: TCP payload bytes, -1 = not TCP/unknown. */
  onPacket?: (id: number, info: { len: number; flags: number }) => void;
  /** Helper died: the kernel has dropped every held packet. */
  onExit?: (code: number | null, error: string | null) => void;
  readyTimeoutMs?: number;
}

const GEN = 2 ** 32;

const TCP_FIN = 0x01;
const TCP_SYN = 0x02;
const TCP_RST = 0x04;

/**
 * Does this held packet need a checkpoint of its own? A bare TCP ACK only acknowledges data
 * already received; it stays held and leaves with the next checkpoint (which contains that data).
 */
export function wakesCheckpoint(info: { len: number; flags: number }): boolean {
  return info.len !== 0 || (info.flags & (TCP_FIN | TCP_SYN | TCP_RST)) !== 0;
}

/**
 * Userspace NFQUEUE holder for one workload: `queue` binds the queue, `acceptBatch` releases
 * every packet up to a barrier, `dropAll` discards them. Packet ids are monotonic per queue
 * instance, so a barrier is just "the highest id seen", qualified by the helper generation —
 * a barrier taken before a helper restart can never release packets queued after it.
 */
export class NfqueueHolder {
  readonly queueNum: number;
  private child: ChildProcess;
  private gen: number;
  private lastId = 0;
  private acceptedUpTo = 0;
  private pending: number[] = [];
  private head = 0;
  private closed = false;
  private exitError: string | null = null;
  readonly ready: Promise<void>;
  readonly stats = { queued: 0, accepted: 0, dropped: 0 };

  private constructor(queueNum: number, gen: number, opts: HolderOptions) {
    this.queueNum = queueNum;
    this.gen = gen;
    const [cmd, args] = inNetns(opts.netns, opts.binary ?? 'ngd-nfq', [String(queueNum)]);
    this.child = (opts.spawn ?? ((c, a) => nodeSpawn(c, a, { stdio: ['pipe', 'pipe', 'inherit'] })))(cmd, args);
    let readyResolve!: () => void;
    let readyReject!: (e: Error) => void;
    this.ready = new Promise<void>((res, rej) => {
      readyResolve = res;
      readyReject = rej;
    });
    this.ready.catch(() => {});
    const timer = setTimeout(() => readyReject(new Error(`ngd-nfq queue ${queueNum}: not ready after ${opts.readyTimeoutMs ?? 5000}ms`)), opts.readyTimeoutMs ?? 5000);

    const rl = createInterface({ input: this.child.stdout! });
    rl.on('line', (line) => {
      const kind = line[0];
      if (kind === 'P') {
        const parts = line.split(' ');
        const id = Number(parts[1]);
        if (!Number.isFinite(id) || id <= this.acceptedUpTo) return;
        this.lastId = id;
        this.pending.push(id);
        this.stats.queued++;
        opts.onPacket?.(id, { len: parts[3] === undefined ? -1 : Number(parts[3]), flags: parts[4] === undefined ? 0 : Number(parts[4]) });
      } else if (kind === 'R') {
        clearTimeout(timer);
        readyResolve();
      } else if (kind === 'E') {
        this.exitError = line.slice(2);
        clearTimeout(timer);
        readyReject(new Error(`ngd-nfq queue ${queueNum}: ${this.exitError}`));
      }
    });
    this.child.on('error', (err) => {
      this.exitError = err.message;
      clearTimeout(timer);
      readyReject(err);
    });
    this.child.on('exit', (code) => {
      clearTimeout(timer);
      readyReject(new Error(`ngd-nfq queue ${queueNum} exited (${code})`));
      const lost = this.held;
      this.stats.dropped += lost;
      this.pending = [];
      this.head = 0;
      const wasClosed = this.closed;
      this.closed = true;
      if (!wasClosed) opts.onExit?.(code, this.exitError);
    });
    this.child.stdin?.on('error', () => {});
  }

  /** Bind NFQUEUE `queueNum` (the `queue` operation). Resolves once the kernel queue is bound. */
  static async open(queueNum: number, opts: HolderOptions = {}, generation = 1): Promise<NfqueueHolder> {
    const h = new NfqueueHolder(queueNum, generation, opts);
    try {
      await h.ready;
    } catch (err) {
      h.close();
      throw err;
    }
    return h;
  }

  get alive(): boolean {
    return !this.closed;
  }

  get generation(): number {
    return this.gen;
  }

  /** Packets queued and not yet released or dropped. */
  get held(): number {
    return this.pending.length - this.head;
  }

  /** Highest packet seen so far, as a generation-qualified barrier. Take it while the process is frozen. */
  barrier(): number {
    return this.gen * GEN + this.lastId;
  }

  /** NF_ACCEPT every queued packet with id <= barrier (one batch verdict). Barriers from another generation are ignored. */
  acceptBatch(barrier: number): number {
    if (this.closed || Math.floor(barrier / GEN) !== this.gen) return 0;
    const id = barrier % GEN;
    if (id <= this.acceptedUpTo) return 0;
    let n = 0;
    while (this.head < this.pending.length && this.pending[this.head]! <= id) {
      this.head++;
      n++;
    }
    this.compact();
    this.acceptedUpTo = id;
    this.send(`A ${id}\n`);
    this.stats.accepted += n;
    return n;
  }

  /** NF_DROP everything currently queued. TCP retransmits; nothing un-checkpointed escapes. */
  dropAll(): number {
    if (this.closed) return 0;
    const n = this.held;
    this.acceptedUpTo = this.lastId;
    this.pending = [];
    this.head = 0;
    this.send('D\n');
    this.stats.dropped += n;
    return n;
  }

  /** Exit the helper; the kernel drops whatever is still queued. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.send('Q\n');
    this.child.stdin?.end();
    const t = setTimeout(() => this.child.kill('SIGKILL'), 1000);
    t.unref();
    this.child.once('exit', () => clearTimeout(t));
  }

  private send(cmd: string) {
    if (this.child.stdin?.writable) this.child.stdin.write(cmd);
  }

  private compact() {
    if (this.head > 4096 && this.head * 2 > this.pending.length) {
      this.pending = this.pending.slice(this.head);
      this.head = 0;
    }
  }
}
