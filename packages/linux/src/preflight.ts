// /proc/<pid>/fd preflight: refuse to checkpoint process trees holding resources CRIU cannot
// dump (or that cannot exist identically on another host). Runs at cold start and before
// every dump, over the whole process tree.

import { readdirSync, readFileSync, readlinkSync } from 'node:fs';
import { join } from 'node:path';

export interface ProcReader {
  fds(pid: number): string[];
  children(pid: number): number[];
}

export const realProc = (root = '/proc'): ProcReader => ({
  fds(pid) {
    const dir = join(root, String(pid), 'fd');
    const out: string[] = [];
    let entries: string[] = [];
    try {
      entries = readdirSync(dir);
    } catch {
      return out;
    }
    for (const e of entries) {
      try {
        out.push(readlinkSync(join(dir, e)));
      } catch {
        /* fd closed meanwhile */
      }
    }
    return out;
  },
  children(pid) {
    const out: number[] = [];
    let tasks: string[] = [];
    try {
      tasks = readdirSync(join(root, String(pid), 'task'));
    } catch {
      return out;
    }
    for (const t of tasks) {
      try {
        for (const c of readFileSync(join(root, String(pid), 'task', t, 'children'), 'utf8').trim().split(/\s+/)) if (c) out.push(Number(c));
      } catch {
        /* task exited */
      }
    }
    return out;
  },
});

const RULES: Array<{ match: RegExp; why: string }> = [
  { match: /^anon_inode:\[io_uring\]$/, why: 'io_uring (CRIU cannot dump it; ngd-exec disables it via seccomp unless --allow-io-uring)' },
  { match: /^\/dev\/nvidia/, why: 'NVIDIA GPU device (GPU state is not checkpointable here)' },
  { match: /^\/dev\/dri\//, why: 'DRM/GPU device' },
  { match: /^\/dev\/kvm$/, why: 'KVM device' },
  { match: /^anon_inode:\[userfaultfd\]$/, why: 'userfaultfd' },
  { match: /^anon_inode:bpf-(map|prog|link)$/, why: 'BPF object' },
  { match: /^anon_inode:\[perf_event\]$/, why: 'perf event' },
];

export interface PreflightViolation {
  pid: number;
  fd: string;
  why: string;
}

/** Walk the process tree rooted at `pid` and report every non-checkpointable fd. */
export function preflight(pid: number, proc: ProcReader = realProc()): PreflightViolation[] {
  const out: PreflightViolation[] = [];
  const seen = new Set<number>();
  const stack = [pid];
  while (stack.length) {
    const p = stack.pop()!;
    if (seen.has(p)) continue;
    seen.add(p);
    for (const fd of proc.fds(p)) {
      const rule = RULES.find((r) => r.match.test(fd));
      if (rule) out.push({ pid: p, fd, why: rule.why });
    }
    stack.push(...proc.children(p));
  }
  return out;
}
