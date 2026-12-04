// Optional Firecracker microVM CheckpointDriver (Phase 4), for hosts with /dev/kvm.
//
// The workload runs as the init process of a microVM whose tap device sits in the workload's own
// `ngd-wk-<id>` netns, bridged to the veth the LinuxNetworkDriver created. The VIP lives in the
// *guest* kernel, so every TCP connection is part of the VM snapshot: no CRIU, no
// `--tcp-established`, no process-tree restrictions (io_uring, GPUs-in-userspace, … are fine).
//
//   checkpoint = PATCH /vm Paused → (egress barrier: the guest is truly frozen) →
//                PUT /snapshot/create {Full} → PATCH /vm Resumed
//   transport  = image-delta.ts: only the 4 KiB pages of vm.mem that changed are shipped
//   restore    = new firecracker in the netns → PUT /snapshot/load {mem_backend: File | Uffd}
//
// Guest writable state must live in guest memory (read-only rootfs + tmpfs overlay, see
// packages/linux/vm/ngd-init), so the rootfs image is identical and immutable on every node —
// the same "same root filesystem everywhere" rule as the CRIU driver.

import { spawn as nodeSpawn } from 'node:child_process';
import { existsSync, mkdirSync, rmSync } from 'node:fs';
import { request } from 'node:http';
import { join } from 'node:path';
import { RpcError, type CapabilityReport, type CheckpointDelta, type CheckpointDriver, type DumpOptions, type Logger, type WorkloadSpec } from '@ngd/shared';
import { pidExited, type Exec } from './exec.ts';
import { applyDelta, BaseMismatchError, deltaCodec, encodeDelta, imageSeq, markImage } from './image-delta.ts';
import { assertSafeId, WK_GATEWAY_IP, wkNs } from './names.ts';

/** The subset of the Firecracker HTTP API (over its unix socket) the driver uses. */
export interface FirecrackerApi {
  get(path: string): Promise<unknown>;
  put(path: string, body: unknown): Promise<void>;
  patch(path: string, body: unknown): Promise<void>;
}

export interface FirecrackerDriverOptions {
  exec: Exec;
  /** Guest kernel (vmlinux) and the shared read-only root filesystem. */
  kernel: string;
  rootfs: string;
  firecracker?: string;
  /** Optional userfaultfd page-fault handler (`<handler> <uffd socket> <mem file>`): lazy restore. */
  uffdHandler?: string;
  vcpus?: number;
  memMib?: number;
  imageRoot?: string;
  runRoot?: string;
  kvmPath?: string;
  log?: Logger;
  /** Test seams. */
  api?: (socket: string) => FirecrackerApi;
  spawn?: (cmd: string, args: string[]) => { pid: number };
  killPid?: (pid: number) => void;
  exists?: (path: string) => boolean;
  pidExited?: (pid: number) => boolean;
}

interface Vm {
  spec: WorkloadSpec | null;
  pid: number | null;
  handlerPid: number | null;
  socket: string | null;
  seq: number;
  latest: string | null;
  chain: Promise<unknown>;
}

const TAP = 'tap0';
const BRIDGE = 'br0';

/** HTTP/1.1 over the firecracker API unix socket. */
export function unixSocketApi(socket: string): FirecrackerApi {
  const call = (method: string, path: string, body?: unknown) =>
    new Promise<unknown>((resolve, reject) => {
      const data = body === undefined ? undefined : JSON.stringify(body);
      const req = request({ socketPath: socket, path, method, headers: data ? { 'content-type': 'application/json', 'content-length': Buffer.byteLength(data) } : {} }, (res) => {
        let text = '';
        res.setEncoding('utf8');
        res.on('data', (c) => (text += c));
        res.on('end', () => {
          if ((res.statusCode ?? 500) >= 300) reject(new Error(`firecracker ${method} ${path}: ${res.statusCode} ${text}`));
          else resolve(text ? JSON.parse(text) : undefined);
        });
      });
      req.on('error', reject);
      req.setTimeout(30_000, () => req.destroy(new Error(`firecracker ${method} ${path}: timeout`)));
      req.end(data);
    });
  return { get: (p) => call('GET', p), put: async (p, b) => void (await call('PUT', p, b)), patch: async (p, b) => void (await call('PATCH', p, b)) };
}

/** Kernel command line: static guest IP (the VIP), gateway in ngd-gw-ns, the workload as init's child. */
export function bootArgs(vip: string, command: string[]): string {
  const cmd = Buffer.from(command.map(shellQuote).join(' ')).toString('base64');
  return `console=ttyS0 reboot=k panic=1 pci=off quiet ip=${vip}::${WK_GATEWAY_IP}:255.255.255.255::eth0:off init=/sbin/ngd-init ngd.cmd=${cmd}`;
}

function shellQuote(s: string): string {
  return /^[A-Za-z0-9_./=:@%+-]+$/.test(s) ? s : `'${s.replace(/'/g, `'\\''`)}'`;
}

/** Stable locally-administered MAC per workload (a restored guest keeps its MAC anyway). */
export function guestMac(workloadId: string): string {
  let h = 2166136261;
  for (const c of workloadId) h = Math.imul(h ^ c.charCodeAt(0), 16777619) >>> 0;
  const b = [0x06, 0x00, (h >>> 24) & 255, (h >>> 16) & 255, (h >>> 8) & 255, h & 255];
  return b.map((x) => x.toString(16).padStart(2, '0')).join(':');
}

export class FirecrackerCheckpointDriver implements CheckpointDriver {
  readonly name = 'firecracker';
  private vms = new Map<string, Vm>();
  private opts: FirecrackerDriverOptions;
  private loopLagMs = 0;

  constructor(opts: FirecrackerDriverOptions) {
    this.opts = opts;
    let last = performance.now();
    const t = setInterval(() => {
      const now = performance.now();
      this.loopLagMs = Math.max(0, now - last - 500);
      last = now;
    }, 500);
    t.unref();
  }

  private get imageRoot() {
    return this.opts.imageRoot ?? '/dev/shm/ngd';
  }
  private get runRoot() {
    return this.opts.runRoot ?? '/run/ngd/fc';
  }
  private standbyDir(wid: string) {
    return join(this.imageRoot, wid, 'standby');
  }
  private exists(p: string) {
    return (this.opts.exists ?? existsSync)(p);
  }
  private api(socket: string) {
    return (this.opts.api ?? unixSocketApi)(socket);
  }
  private vm(wid: string): Vm {
    let v = this.vms.get(wid);
    if (!v) this.vms.set(wid, (v = { spec: null, pid: null, handlerPid: null, socket: null, seq: 0, latest: null, chain: Promise.resolve() }));
    return v;
  }
  private serial<T>(wid: string, fn: () => Promise<T>): Promise<T> {
    const v = this.vm(wid);
    const run = v.chain.then(fn, fn);
    v.chain = run.catch(() => {});
    return run;
  }

  async check(): Promise<CapabilityReport> {
    const details: Record<string, unknown> = { codec: deltaCodec, memBackend: this.opts.uffdHandler ? 'Uffd' : 'File' };
    let ok = true;
    const kvm = this.opts.kvmPath ?? '/dev/kvm';
    if (!this.exists(kvm)) {
      ok = false;
      details.kvm = `${kvm} missing (no hardware virtualization: use the criu driver)`;
    } else details.kvm = kvm;
    try {
      details.firecracker = (await this.opts.exec.run(this.opts.firecracker ?? 'firecracker', ['--version'])).trim().split('\n')[0];
    } catch (err) {
      ok = false;
      details.firecracker = `FAILED: ${(err as Error).message}`;
    }
    for (const [k, p] of [['kernel', this.opts.kernel], ['rootfs', this.opts.rootfs]] as const) {
      if (!this.exists(p)) {
        ok = false;
        details[k] = `${p} missing`;
      } else details[k] = p;
    }
    return { ok, driver: this.name, details };
  }

  async prepareStandby(spec: WorkloadSpec): Promise<void> {
    assertSafeId(spec.id);
    this.vm(spec.id).spec = spec;
    mkdirSync(join(this.imageRoot, spec.id), { recursive: true });
  }

  hasImage(workloadId: string): boolean {
    return imageSeq(this.standbyDir(workloadId)) !== null;
  }

  /**
   * Bridge a tap into the workload netns and hand the VIP to the guest: the netns keeps only L2
   * plumbing, so the gw-ns side ARPs the VIP straight to the guest NIC. Returns the VIP.
   */
  private async plumb(wid: string): Promise<string | null> {
    const x = this.opts.exec;
    const ns = wkNs(wid);
    const addrs = await x.run('ip', ['-4', '-o', 'addr', 'show', 'dev', 'eth0'], { netns: ns });
    const vip = /inet (\d+\.\d+\.\d+\.\d+)\/32/.exec(addrs)?.[1] ?? null;
    await x.run('ip', ['link', 'add', BRIDGE, 'type', 'bridge'], { netns: ns, allowFail: true });
    await x.run('ip', ['tuntap', 'add', TAP, 'mode', 'tap'], { netns: ns, allowFail: true });
    await x.run('ip', ['link', 'set', 'eth0', 'master', BRIDGE], { netns: ns });
    await x.run('ip', ['link', 'set', TAP, 'master', BRIDGE], { netns: ns });
    for (const dev of [BRIDGE, TAP, 'eth0']) await x.run('ip', ['link', 'set', dev, 'up'], { netns: ns });
    await x.run('ip', ['addr', 'flush', 'dev', 'eth0'], { netns: ns });
    return vip;
  }

  /** Start an empty firecracker VMM inside the workload netns and wait for its API socket. */
  private async launch(wid: string): Promise<{ socket: string; api: FirecrackerApi }> {
    const v = this.vm(wid);
    const dir = join(this.runRoot, wid);
    mkdirSync(dir, { recursive: true });
    const socket = join(dir, 'api.sock');
    rmSync(socket, { force: true });
    const args = [`--net=/run/netns/${wkNs(wid)}`, this.opts.firecracker ?? 'firecracker', '--api-sock', socket, '--id', wid];
    const spawn = this.opts.spawn ?? ((c: string, a: string[]) => {
      const ch = nodeSpawn(c, a, { stdio: 'ignore', detached: true });
      ch.unref();
      return { pid: ch.pid ?? 0 };
    });
    v.pid = spawn('nsenter', args).pid;
    v.socket = socket;
    const api = this.api(socket);
    const deadline = Date.now() + 5000;
    for (;;) {
      try {
        await api.get('/');
        return { socket, api };
      } catch (err) {
        if (Date.now() > deadline) throw new Error(`firecracker for ${wid} did not come up: ${(err as Error).message}`);
        await new Promise((r) => setTimeout(r, 20));
      }
    }
  }

  async coldStart(spec: WorkloadSpec): Promise<void> {
    assertSafeId(spec.id);
    const v = this.vm(spec.id);
    if (v.pid) throw new Error(`${spec.id} already running`);
    v.spec = spec;
    const vip = await this.plumb(spec.id);
    if (!vip) throw new Error(`${spec.id}: no VIP on eth0 of ${wkNs(spec.id)}`);
    const { api } = await this.launch(spec.id);
    await api.put('/machine-config', { vcpu_count: this.opts.vcpus ?? 1, mem_size_mib: this.opts.memMib ?? 256, smt: false });
    await api.put('/boot-source', { kernel_image_path: this.opts.kernel, boot_args: bootArgs(vip, spec.command) });
    await api.put('/drives/rootfs', { drive_id: 'rootfs', path_on_host: this.opts.rootfs, is_root_device: true, is_read_only: true });
    await api.put(`/network-interfaces/eth0`, { iface_id: 'eth0', host_dev_name: TAP, guest_mac: guestMac(spec.id) });
    await api.put('/actions', { action_type: 'InstanceStart' });
    this.opts.log?.info('firecracker.cold_started', { workloadId: spec.id, pid: v.pid, vip, vcpus: this.opts.vcpus ?? 1, memMib: this.opts.memMib ?? 256 });
  }

  private dump(wid: string, final: boolean, opts: DumpOptions = {}): Promise<CheckpointDelta> {
    return this.serial(wid, async () => {
      const v = this.vm(wid);
      if (!v.pid || !v.socket) throw new Error(`${wid} is not running on this node`);
      const api = this.api(v.socket);
      const seq = v.seq + 1;
      const dir = join(this.imageRoot, wid, `img-${seq}`);
      rmSync(dir, { recursive: true, force: true });
      mkdirSync(dir, { recursive: true });
      const t0 = performance.now();
      await api.patch('/vm', { state: 'Paused' });
      // The vCPUs are stopped: nothing the guest emits after this point is missing from the image.
      opts.onFrozen?.();
      try {
        await api.put('/snapshot/create', { snapshot_type: 'Full', snapshot_path: join(dir, 'vm.state'), mem_file_path: join(dir, 'vm.mem') });
      } catch (err) {
        if (!final) await api.patch('/vm', { state: 'Resumed' }).catch(() => {});
        rmSync(dir, { recursive: true, force: true });
        throw err;
      }
      const dumpMs = performance.now() - t0;
      if (final) this.stopVmm(v);
      else await api.patch('/vm', { state: 'Resumed' });
      markImage(dir, seq);
      const full = !!opts.full || !v.latest;
      const enc = await encodeDelta({ dir, seq, prevDir: full ? null : v.latest, base: full ? null : v.seq });
      if (v.latest && v.latest !== dir) rmSync(v.latest, { recursive: true, force: true });
      v.latest = dir;
      v.seq = seq;
      const durationMs = Math.round(performance.now() - t0);
      this.opts.log?.debug('firecracker.snapshot', { workloadId: wid, seq, final, pausedMs: Math.round(dumpMs), durationMs, bytes: enc.bytes, changedPages: enc.changedPages, totalPages: enc.totalPages, full: enc.full });
      return { workloadId: wid, seq, bytes: enc.bytes, durationMs, final, data: enc.data };
    });
  }

  preDump(workloadId: string, opts?: DumpOptions): Promise<CheckpointDelta> {
    return this.dump(workloadId, false, opts);
  }

  finalDump(workloadId: string, opts?: DumpOptions): Promise<CheckpointDelta> {
    return this.dump(workloadId, true, opts);
  }

  fullDelta(workloadId: string): Promise<CheckpointDelta> {
    return this.serial(workloadId, async () => {
      const v = this.vm(workloadId);
      if (!v.latest) throw new Error(`no image of ${workloadId}`);
      const t0 = performance.now();
      const enc = await encodeDelta({ dir: v.latest, seq: v.seq });
      return { workloadId, seq: v.seq, bytes: enc.bytes, durationMs: Math.round(performance.now() - t0), final: false, data: enc.data };
    });
  }

  async applyDelta(delta: CheckpointDelta): Promise<void> {
    try {
      const { seq } = await applyDelta(this.standbyDir(delta.workloadId), delta.data);
      const v = this.vm(delta.workloadId);
      if (!v.pid) {
        v.seq = seq;
        v.latest = this.standbyDir(delta.workloadId);
      }
    } catch (err) {
      if (err instanceof BaseMismatchError) throw new RpcError(409, 'BASE_MISMATCH', err.message);
      throw err;
    }
  }

  async restore(workloadId: string): Promise<{ resumedFromSeq: number }> {
    const v = this.vm(workloadId);
    if (v.pid) throw new Error(`${workloadId} already running`);
    // Restore from a private copy: the standby dir keeps receiving deltas only while standby, but
    // the guest memory file must never change under a running VM.
    const src = this.standbyDir(workloadId);
    const seq = imageSeq(src);
    if (seq === null) throw new Error(`no complete image of ${workloadId}`);
    const dir = join(this.imageRoot, workloadId, `img-${seq}`);
    if (dir !== src) {
      rmSync(dir, { recursive: true, force: true });
      await this.opts.exec.run('cp', ['-a', '--reflink=auto', src, dir]);
    }
    const t0 = performance.now();
    await this.plumb(workloadId);
    const { api } = await this.launch(workloadId);
    let memBackend: { backend_type: 'File' | 'Uffd'; backend_path: string } = { backend_type: 'File', backend_path: join(dir, 'vm.mem') };
    if (this.opts.uffdHandler) {
      const uffd = join(this.runRoot, workloadId, 'uffd.sock');
      rmSync(uffd, { force: true });
      const spawn = this.opts.spawn ?? ((c: string, a: string[]) => {
        const ch = nodeSpawn(c, a, { stdio: 'ignore', detached: true });
        ch.unref();
        return { pid: ch.pid ?? 0 };
      });
      v.handlerPid = spawn(this.opts.uffdHandler, [uffd, join(dir, 'vm.mem')]).pid;
      memBackend = { backend_type: 'Uffd', backend_path: uffd };
    }
    try {
      await api.put('/snapshot/load', { snapshot_path: join(dir, 'vm.state'), mem_backend: memBackend, resume_vm: true });
    } catch (err) {
      this.stopVmm(v);
      throw new Error(`firecracker restore of ${workloadId} failed: ${(err as Error).message}`);
    }
    v.seq = seq;
    v.latest = dir;
    this.opts.log?.info('firecracker.restored', { workloadId, pid: v.pid, seq, memBackend: memBackend.backend_type, restoreMs: Math.round(performance.now() - t0) });
    return { resumedFromSeq: seq };
  }

  private stopVmm(v: Vm) {
    const kill = this.opts.killPid ?? ((pid: number) => process.kill(pid, 'SIGKILL'));
    for (const pid of [v.pid, v.handlerPid]) {
      if (!pid) continue;
      try {
        kill(pid);
      } catch {
        /* already gone */
      }
    }
    v.pid = null;
    v.handlerPid = null;
    v.socket = null;
  }

  async kill(workloadId: string): Promise<void> {
    const v = this.vms.get(workloadId);
    if (v) this.stopVmm(v);
    this.vms.delete(workloadId);
    rmSync(join(this.imageRoot, workloadId), { recursive: true, force: true });
    rmSync(join(this.runRoot, workloadId), { recursive: true, force: true });
  }

  /** Firecracker exposes no dirty-page count without a diff snapshot: always checkpoint. */
  dirtyPages(): number | null {
    return null;
  }

  probeLatency(): number | null {
    return null;
  }

  nodeLatency(): number {
    return Math.round(this.loopLagMs);
  }

  /** The guest's one command finished (ngd-init then reboots, which ends the VMM process). */
  exited(workloadId: string): boolean {
    const pid = this.vms.get(workloadId)?.pid;
    return !!pid && (this.opts.pidExited ?? pidExited)(pid);
  }

  pidOf(workloadId: string): number | null {
    return this.vms.get(workloadId)?.pid ?? null;
  }
}
