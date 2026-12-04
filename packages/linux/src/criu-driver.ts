import { spawn as nodeSpawn } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, openSync, readFileSync, readSync, closeSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { RpcError, type CapabilityReport, type CheckpointDelta, type CheckpointDriver, type DumpOptions, type Logger, type WorkloadSpec } from '@ngd/shared';
import { pidExited, type Exec } from './exec.ts';
import { applyDelta, BaseMismatchError, deltaCodec, encodeDelta, FS_IMAGE, ImageCorruptError, imageSeq, invalidateImage, markImage, verifyImage } from './image-delta.ts';
import { assertSafeId, wkNs } from './names.ts';
import { preflight, realProc, type ProcReader } from './preflight.ts';

export interface CriuDriverOptions {
  exec: Exec;
  /** Kill a `criu dump` still running after this long (default 30s); the checkpoint fails and is retried. */
  dumpTimeoutMs?: number;
  /** Checkpoint images (tmpfs). Spec: /dev/shm/ngd/<id>/... */
  imageRoot?: string;
  /** Per-workload writable working directory (the process cwd; must exist on every node). */
  workRoot?: string;
  ngdExec?: string;
  proc?: ProcReader;
  log?: Logger;
  /** Escape hatch for runtimes that genuinely need io_uring (then they are not checkpointable). */
  allowIoUring?: boolean;
  /** Test seam for process-exit detection. */
  pidExited?: (pid: number) => boolean;
  /** Test seam: SIGKILL one process (default `process.kill(pid, 'SIGKILL')`). */
  killPid?: (pid: number) => void;
  /** Accept a CRIU build without ngd's soccr fix (TCP checkpoints can then stall; see build-criu.sh). */
  allowStockCriu?: boolean;
}

/** String only the CRIU build with ngd's soccr fix contains (criu-soccr-acked-sndq-head.patch). */
export const SOCCR_FIX_MARK = 'acknowledged bytes at its head';

interface Wk {
  spec: WorkloadSpec | null;
  pid: number | null;
  /** Seq of `latest`. */
  seq: number;
  /** Directory of the newest complete image this node holds (dump output or applied deltas). */
  latest: string | null;
  /** Tail of this workload's image operations (dumps never overlap: they share image dirs). */
  chain: Promise<unknown>;
  sched: { run: number; wait: number; slices: number; at: number } | null;
  latencyMs: number | null;
}

const CRIU_COMMON = ['--tcp-established', '--network-lock', 'skip', '--manage-cgroups=ignore'];
const FS_HOOK = 'ngd-fs-hook.sh';

/**
 * CRIU action script: at `post-dump` the process tree is dumped but still frozen, so a tar of the
 * working directory taken here is consistent with the memory image (same instant). Names are
 * sorted so consecutive tars line up and the page diff only ships what changed.
 */
export function fsHookScript(cwd: string, out: string): string {
  return `#!/bin/sh\n[ "$CRTOOLS_SCRIPT_ACTION" = post-dump ] || exit 0\nexec tar --sort=name --numeric-owner -C '${cwd}' -cf '${out}' .\n`;
}

/**
 * CheckpointDriver backed by CRIU. Every checkpoint is a complete `criu dump` image (restorable
 * on its own), written to tmpfs; standbys receive only the 4 KiB pages that changed since the
 * previous checkpoint (image-delta.ts). The workload runs under `ngd-exec` (own PID namespace,
 * no io_uring) inside its `ngd-wk-<id>` netns. CRIU is entered with `nsenter --net` only, so the
 * process shares criu's mount namespace and nothing but the PID namespace is dumped.
 */
export class CriuCheckpointDriver implements CheckpointDriver {
  readonly name = 'criu';
  private wks = new Map<string, Wk>();
  private opts: CriuDriverOptions;
  private exec: Exec;
  private softDirty = false;
  private loopLagMs = 0;
  private window = { dumps: 0, dumpMs: 0, totalMs: 0, bytes: 0, rawBytes: 0, changedPages: 0, totalPages: 0, full: 0, maxMs: 0, maxLagMs: 0, applies: 0, applyMs: 0, maxApplyMs: 0 };

  constructor(opts: CriuDriverOptions) {
    this.opts = opts;
    this.exec = opts.exec;
    // Node-level probe: scheduler lag of this daemon (stalled host / CPU starvation).
    let last = performance.now();
    const t = setInterval(() => {
      const now = performance.now();
      this.loopLagMs = Math.max(0, now - last - 500);
      if (this.loopLagMs > this.window.maxLagMs) this.window.maxLagMs = this.loopLagMs;
      last = now;
    }, 500);
    t.unref();
    // Structured sync-size/latency summary (bytes and ms), every 10s while checkpoints happen.
    const s = setInterval(() => {
      const w = this.window;
      if (!w.dumps && !w.applies) return;
      this.opts.log?.info('criu.sync_stats', {
        windowMs: 10_000,
        dumps: w.dumps,
        avgDumpMs: Math.round(w.dumpMs / (w.dumps || 1)),
        avgCheckpointMs: Math.round(w.totalMs / (w.dumps || 1)),
        maxCheckpointMs: Math.round(w.maxMs),
        avgDeltaBytes: Math.round(w.bytes / (w.dumps || 1)),
        avgRawBytes: Math.round(w.rawBytes / (w.dumps || 1)),
        avgChangedPages: Math.round(w.changedPages / (w.dumps || 1)),
        imagePages: Math.round(w.totalPages / (w.dumps || 1)),
        fullDeltas: w.full,
        // Standby side (applying deltas pushed by ACTIVE replicas elsewhere).
        applies: w.applies,
        avgApplyMs: Math.round(w.applyMs / (w.applies || 1)),
        maxApplyMs: Math.round(w.maxApplyMs),
        // Longest the daemon's event loop was blocked (heartbeats/acks wait behind it).
        maxLoopLagMs: Math.round(w.maxLagMs),
      });
      this.window = { dumps: 0, dumpMs: 0, totalMs: 0, bytes: 0, rawBytes: 0, changedPages: 0, totalPages: 0, full: 0, maxMs: 0, maxLagMs: 0, applies: 0, applyMs: 0, maxApplyMs: 0 };
    }, 10_000);
    s.unref();
  }

  private get imageRoot() {
    return this.opts.imageRoot ?? '/dev/shm/ngd';
  }
  private get workRoot() {
    return this.opts.workRoot ?? '/var/lib/ngd/wk';
  }
  private cwd(wid: string) {
    return join(this.workRoot, wid, 'cwd');
  }
  private standbyDir(wid: string) {
    return join(this.imageRoot, wid, 'standby');
  }
  private wk(wid: string): Wk {
    let w = this.wks.get(wid);
    if (!w) this.wks.set(wid, (w = { spec: null, pid: null, seq: 0, latest: null, chain: Promise.resolve(), sched: null, latencyMs: null }));
    return w;
  }

  private criu(wid: string, args: string[], timeoutMs?: number) {
    return this.exec.run('nsenter', [`--net=/run/netns/${wkNs(wid)}`, 'criu', ...args], timeoutMs ? { timeoutMs } : undefined);
  }

  async check(): Promise<CapabilityReport> {
    const details: Record<string, unknown> = { codec: deltaCodec };
    let ok = true;
    try {
      details.criu = (await this.exec.run('criu', ['--version'])).trim().split('\n')[0];
      details.check = (await this.exec.run('criu', ['check'])).trim().split('\n').at(-1);
    } catch (err) {
      ok = false;
      details.criu = `FAILED: ${(err as Error).message}`;
    }
    // ngd's soccr fix (packages/linux/native/build-criu.sh): without it, TCP checkpoints fail
    // whenever a peer ACKed into the middle of the first send buffer, routinely after a restore.
    try {
      await this.exec.run('sh', ['-c', `grep -q '${SOCCR_FIX_MARK}' "$(command -v criu)"`]);
      details.soccrFix = true;
    } catch {
      details.soccrFix = false;
      if (!this.opts.allowStockCriu) {
        ok = false;
        details.soccrFixHint = 'install CRIU with packages/linux/native/build-criu.sh (or set NGD_ALLOW_STOCK_CRIU=1 for workloads without TCP connections)';
      }
    }
    try {
      await this.exec.run('criu', ['check', '--feature', 'mem_dirty_track']);
      this.softDirty = true;
    } catch {
      this.softDirty = false; // e.g. arm64: full dumps + userspace page diff, idle dumps never skipped
    }
    details.softDirty = this.softDirty;
    try {
      await this.exec.run('test', ['-x', this.opts.ngdExec ?? '/usr/local/bin/ngd-exec']);
    } catch {
      ok = false;
      details.ngdExec = 'missing';
    }
    return { ok, driver: this.name, details };
  }

  async prepareStandby(spec: WorkloadSpec): Promise<void> {
    assertSafeId(spec.id);
    this.wk(spec.id).spec = spec;
    mkdirSync(join(this.workRoot, spec.id, 'cwd'), { recursive: true });
    mkdirSync(join(this.imageRoot, spec.id), { recursive: true });
  }

  hasImage(workloadId: string): boolean {
    return imageSeq(this.standbyDir(workloadId)) !== null;
  }

  async coldStart(spec: WorkloadSpec): Promise<void> {
    await this.prepareStandby(spec);
    const w = this.wk(spec.id);
    if (w.pid) throw new Error(`${spec.id} already running (pid ${w.pid})`);
    if (!spec.command.length) throw new Error(`${spec.id}: empty command`);
    const wd = join(this.workRoot, spec.id);
    const pidfile = join(wd, 'pid');
    rmSync(pidfile, { force: true });
    const launcher = [this.opts.ngdExec ?? '/usr/local/bin/ngd-exec', '--pidfile', pidfile, ...(this.opts.allowIoUring ? ['--allow-io-uring'] : []), '--', ...spec.command];
    const child = nodeSpawn('nsenter', [`--net=/run/netns/${wkNs(spec.id)}`, ...launcher], {
      cwd: join(wd, 'cwd'),
      // stdio must be re-openable on any node after restore: /dev/null (logs belong in the workload's own sinks).
      stdio: 'ignore',
      detached: true,
      env: { PATH: process.env.PATH ?? '/usr/local/bin:/usr/bin:/bin', HOME: join(wd, 'cwd'), UV_USE_IO_URING: '0', ...spec.env },
    });
    child.unref();
    const deadline = Date.now() + 5000;
    while (!existsSync(pidfile)) {
      if (child.exitCode !== null) throw new Error(`${spec.id}: launcher exited with ${child.exitCode}`);
      if (Date.now() > deadline) throw new Error(`${spec.id}: no pid after 5s`);
      await new Promise((r) => setTimeout(r, 10));
    }
    w.pid = Number(readFileSync(pidfile, 'utf8'));
    w.seq = 0;
    w.latest = null;
    this.opts.log?.info('criu.cold_started', { workloadId: spec.id, pid: w.pid, command: spec.command });
  }

  exited(workloadId: string): boolean {
    const pid = this.wks.get(workloadId)?.pid;
    return !!pid && (this.opts.pidExited ?? pidExited)(pid);
  }

  /** Reject the process tree if it holds something CRIU cannot move. */
  private assertCheckpointable(wid: string, pid: number) {
    const bad = preflight(pid, this.opts.proc ?? realProc());
    if (bad.length) {
      const msg = bad.map((b) => `pid ${b.pid}: ${b.fd} — ${b.why}`).join('; ');
      this.opts.log?.error('criu.preflight_failed', { workloadId: wid, violations: bad });
      throw new RpcError(422, 'NOT_CHECKPOINTABLE', `${wid}: ${msg}`);
    }
  }

  /** Run `fn` after every earlier image operation of this workload (a pause/drain waits for an in-flight checkpoint). */
  private serial<T>(workloadId: string, fn: () => Promise<T>): Promise<T> {
    const w = this.wk(workloadId);
    const run = w.chain.then(fn, fn);
    w.chain = run.catch(() => {});
    return run;
  }

  private dump(workloadId: string, final: boolean, opts: DumpOptions = {}): Promise<CheckpointDelta> {
    return this.serial(workloadId, () => this.dumpNow(workloadId, final, opts));
  }

  private async dumpNow(workloadId: string, final: boolean, opts: DumpOptions): Promise<CheckpointDelta> {
    const w = this.wk(workloadId);
    if (!w.pid) throw new Error(`${workloadId} is not running on this node`);
    const pid = w.pid;
    this.assertCheckpointable(workloadId, pid);
    const seq = w.seq + 1;
    const dir = join(this.imageRoot, workloadId, `img-${seq}`);
    rmSync(dir, { recursive: true, force: true });
    mkdirSync(dir, { recursive: true });
    // Output-commit barrier, taken right before the snapshot: every packet at or before it was
    // emitted before the freeze, so its cause (and any data it ACKs) is inside this image.
    // Packets emitted between here and the freeze simply wait for the next checkpoint.
    opts.onFrozen?.();
    // The working directory travels with every checkpoint (captured while frozen, see fsHookScript).
    // The hook lives beside the cwd, not in the image dir: /dev/shm is usually mounted noexec.
    const hook = join(this.workRoot, workloadId, FS_HOOK);
    mkdirSync(dirname(hook), { recursive: true });
    writeFileSync(hook, fsHookScript(this.cwd(workloadId), join(dir, FS_IMAGE)));
    chmodSync(hook, 0o755);
    const t0 = performance.now();
    try {
      // A dump that hangs would hold this workload's output forever: kill it (CRIU's ptrace
      // seizure ends with it, the process resumes) and let the next checkpoint try again.
      await this.criu(workloadId, ['dump', '-t', String(pid), '-D', dir, ...CRIU_COMMON, ...(final ? [] : ['--leave-running']), '--action-script', hook, '-o', 'dump.log'], this.opts.dumpTimeoutMs ?? 30_000);
    } catch (err) {
      const log = existsSync(join(dir, 'dump.log')) ? readFileSync(join(dir, 'dump.log'), 'utf8') : '';
      const lines = log.split('\n').filter(Boolean);
      const errors = (lines.some((l) => l.includes('Error')) ? lines.filter((l) => l.includes('Error')) : lines).slice(-5).join(' | ');
      if (/killed after/.test((err as Error).message)) this.opts.log?.error('criu.dump_timeout', { workloadId, ms: this.opts.dumpTimeoutMs ?? 30_000, lastLines: lines.slice(-12) });
      rmSync(dir, { recursive: true, force: true });
      throw new Error(`criu dump of ${workloadId} failed: ${errors || (err as Error).message}`);
    }
    const dumpMs = performance.now() - t0;
    if (final) w.pid = null;
    else if (this.softDirty) {
      try {
        writeFileSync(`/proc/${pid}/clear_refs`, '4'); // reset soft-dirty bits for dirtyPages()
      } catch {
        /* process exited */
      }
    }
    markImage(dir, seq);
    const full = !!opts.full || !w.latest;
    const enc = await encodeDelta({ dir, seq, prevDir: full ? null : w.latest, base: full ? null : w.seq });
    if (w.latest && w.latest !== dir) rmSync(w.latest, { recursive: true, force: true });
    w.latest = dir;
    w.seq = seq;
    const durationMs = Math.round(performance.now() - t0);
    const win = this.window;
    win.dumps++;
    win.dumpMs += dumpMs;
    win.totalMs += durationMs;
    win.maxMs = Math.max(win.maxMs, durationMs);
    win.bytes += enc.bytes;
    win.rawBytes += enc.rawBytes;
    win.changedPages += enc.changedPages;
    win.totalPages += enc.totalPages;
    if (enc.full) win.full++;
    this.opts.log?.debug('criu.dumped', { workloadId, seq, final, dumpMs: Math.round(dumpMs), durationMs, bytes: enc.bytes, rawBytes: enc.rawBytes, changedPages: enc.changedPages, totalPages: enc.totalPages, full: enc.full });
    return { workloadId, seq, bytes: enc.bytes, durationMs, final, data: enc.data };
  }

  preDump(workloadId: string, opts?: DumpOptions): Promise<CheckpointDelta> {
    return this.dump(workloadId, false, opts);
  }

  finalDump(workloadId: string, opts?: DumpOptions): Promise<CheckpointDelta> {
    return this.dump(workloadId, true, opts);
  }

  /** Self-contained version of the newest image (a standby that missed a delta re-syncs with it). */
  fullDelta(workloadId: string): Promise<CheckpointDelta> {
    return this.serial(workloadId, async () => {
      const w = this.wk(workloadId);
      if (!w.latest) throw new Error(`no image of ${workloadId}`);
      const t0 = performance.now();
      const enc = await encodeDelta({ dir: w.latest, seq: w.seq });
      return { workloadId, seq: w.seq, bytes: enc.bytes, durationMs: Math.round(performance.now() - t0), final: false, data: enc.data };
    });
  }

  async applyDelta(delta: CheckpointDelta): Promise<void> {
    const dir = this.standbyDir(delta.workloadId);
    const t0 = performance.now();
    try {
      const { seq } = await applyDelta(dir, delta.data);
      const ms = performance.now() - t0;
      this.window.applies++;
      this.window.applyMs += ms;
      if (ms > this.window.maxApplyMs) this.window.maxApplyMs = ms;
      const w = this.wk(delta.workloadId);
      if (!w.pid) {
        w.seq = seq;
        w.latest = dir;
      }
    } catch (err) {
      if (err instanceof BaseMismatchError) throw new RpcError(409, 'BASE_MISMATCH', err.message);
      if (err instanceof ImageCorruptError) throw new RpcError(422, 'IMAGE_CORRUPT', err.message);
      throw err;
    }
  }

  async restore(workloadId: string): Promise<{ resumedFromSeq: number }> {
    const w = this.wk(workloadId);
    const dir = this.standbyDir(workloadId);
    const seq = imageSeq(dir);
    if (seq === null) throw new Error(`no complete image of ${workloadId}`);
    if (w.pid) throw new Error(`${workloadId} already running`);
    // The image may have sat in RAM for a long time since it was acked: re-check every file.
    try {
      verifyImage(dir);
    } catch (err) {
      invalidateImage(dir); // never offered again; the router picks another standby
      throw new RpcError(422, 'IMAGE_CORRUPT', (err as Error).message);
    }
    // Disk state of that checkpoint first: CRIU reopens files by path and checks their size.
    // Whatever this node's copy of the directory held (a stale ACTIVE's later writes) is discarded.
    const cwd = this.cwd(workloadId);
    if (existsSync(join(dir, FS_IMAGE))) {
      rmSync(cwd, { recursive: true, force: true });
      mkdirSync(cwd, { recursive: true });
      await this.exec.run('tar', ['--numeric-owner', '-xpf', join(dir, FS_IMAGE), '-C', cwd]);
    } else if (w.spec) mkdirSync(cwd, { recursive: true });
    const pidfile = join(this.imageRoot, workloadId, 'restored.pid');
    rmSync(pidfile, { force: true });
    const t0 = performance.now();
    try {
      await this.criu(workloadId, ['restore', '-D', dir, ...CRIU_COMMON, '--restore-detached', '--pidfile', pidfile, '-o', 'restore.log']);
    } catch (err) {
      const log = existsSync(join(dir, 'restore.log')) ? readFileSync(join(dir, 'restore.log'), 'utf8') : '';
      const errors = log.split('\n').filter((l) => l.includes('Error')).slice(-5).join(' | ');
      throw new Error(`criu restore of ${workloadId} failed: ${errors || (err as Error).message}`);
    }
    w.pid = Number(readFileSync(pidfile, 'utf8'));
    w.seq = seq;
    w.latest = dir;
    w.sched = null;
    this.opts.log?.info('criu.restored', { workloadId, pid: w.pid, seq, restoreMs: Math.round(performance.now() - t0) });
    return { resumedFromSeq: seq };
  }

  async kill(workloadId: string): Promise<void> {
    const w = this.wks.get(workloadId);
    this.wks.delete(workloadId);
    const killPid =
      this.opts.killPid ??
      ((p: number) => {
        try {
          process.kill(p, 'SIGKILL');
        } catch {
          /* already gone */
        }
      });
    // The tracked PID is the restored/started root (PID-namespace init: the kernel kills its whole
    // tree). Every process of the workload also lives in its network namespace (started and restored
    // through `nsenter --net`), so sweep that too: a copy whose PID tracking was lost (seen once in
    // the matrix: a zombie's stale copies outlived its self-fence) cannot survive a kill.
    const netnsPids = async () =>
      (await this.exec.run('ip', ['netns', 'pids', wkNs(workloadId)], { allowFail: true }))
        .split(/\s+/)
        .map(Number)
        .filter((p) => Number.isInteger(p) && p > 1 && p !== process.pid);
    const swept = new Set<number>();
    if (w?.pid) {
      killPid(w.pid);
      swept.add(w.pid);
    }
    for (let i = 0; i < 20; i++) {
      const left = (await netnsPids()).filter((p) => !(this.opts.pidExited ?? pidExited)(p));
      if (left.length === 0) break;
      for (const p of left) {
        // A tracked workload's children (a shell's `sleep`) are routine; a process in a namespace nobody tracks is not.
        if (!swept.has(p) && w?.pid !== p) this.opts.log?.[w ? 'info' : 'warn']('criu.kill_untracked', { workloadId, pid: p, trackedPid: w?.pid ?? null });
        swept.add(p);
        killPid(p);
      }
      await new Promise((r) => setTimeout(r, 50));
      if (i === 19) this.opts.log?.error('criu.kill_incomplete', { workloadId, left });
    }
    rmSync(join(this.imageRoot, workloadId), { recursive: true, force: true });
  }

  /** Soft-dirty pages since the last dump (x86_64); null where the kernel cannot tell (arm64). */
  dirtyPages(workloadId: string): number | null {
    const w = this.wks.get(workloadId);
    if (!this.softDirty || !w?.pid) return null;
    try {
      return countSoftDirty(w.pid);
    } catch {
      return null;
    }
  }

  /** Average run-queue wait per timeslice of the workload's main thread (ms), from schedstat. */
  probeLatency(workloadId: string): number | null {
    const w = this.wks.get(workloadId);
    if (!w?.pid) return null;
    try {
      const [run, wait, slices] = readFileSync(`/proc/${w.pid}/schedstat`, 'utf8').trim().split(/\s+/).map(Number) as [number, number, number];
      const prev = w.sched;
      w.sched = { run, wait, slices, at: Date.now() };
      if (prev && slices > prev.slices) w.latencyMs = (wait - prev.wait) / (slices - prev.slices) / 1e6;
      return w.latencyMs === null ? null : Math.round(w.latencyMs * 100) / 100;
    } catch {
      return null;
    }
  }

  nodeLatency(): number {
    return Math.round(this.loopLagMs);
  }

  pidOf(workloadId: string): number | null {
    return this.wks.get(workloadId)?.pid ?? null;
  }
}

/** Count soft-dirty (bit 55) pages in the writable private mappings of `pid`. */
function countSoftDirty(pid: number): number {
  const maps = readFileSync(`/proc/${pid}/maps`, 'utf8').split('\n');
  const fd = openSync(`/proc/${pid}/pagemap`, 'r');
  let n = 0;
  try {
    const buf = Buffer.alloc(8 * 4096);
    for (const line of maps) {
      const m = /^([0-9a-f]+)-([0-9a-f]+) (.)(.)..p?/.exec(line);
      if (!m || m[4] !== 'w') continue;
      let page = parseInt(m[1]!, 16) / 4096;
      const end = parseInt(m[2]!, 16) / 4096;
      while (page < end) {
        const cnt = Math.min(4096, end - page);
        const got = readSync(fd, buf, 0, cnt * 8, page * 8);
        for (let i = 0; i + 8 <= got; i += 8) if (buf.readUInt32LE(i + 4) & (1 << 23)) n++;
        page += cnt;
      }
    }
  } finally {
    closeSync(fd);
  }
  return n;
}
