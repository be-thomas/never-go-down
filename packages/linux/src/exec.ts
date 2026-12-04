import { execFile } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

/**
 * Every privileged command goes through this seam. Production and the Docker integration
 * tests use `RealExec` (Linux only); unit tests on macOS use `RecordingExec` and never touch
 * the host kernel.
 */
export interface Exec {
  /** Run `cmd args...`, optionally inside a named netns, optionally feeding `input` on stdin. */
  run(cmd: string, args: string[], opts?: { netns?: string; input?: string; allowFail?: boolean; timeoutMs?: number }): Promise<string>;
}

export class ExecError extends Error {
  readonly cmd: string;
  readonly code: number | string | null;
  readonly stderr: string;
  constructor(cmd: string, code: number | string | null, stderr: string) {
    super(`${cmd} failed (${code}): ${stderr.trim().slice(0, 500)}`);
    this.cmd = cmd;
    this.code = code;
    this.stderr = stderr;
  }
}

export function inNetns(netns: string | undefined, cmd: string, args: string[]): [string, string[]] {
  return netns ? ['ip', ['netns', 'exec', netns, cmd, ...args]] : [cmd, args];
}

export class RealExec implements Exec {
  constructor() {
    if (process.platform !== 'linux') {
      // Hard stop: privileged networking must never run on a developer Mac.
      throw new Error('RealExec is Linux-only; run inside the ngd dev containers (docker-compose.dev.yml) or a Linux VM');
    }
  }
  async run(cmd: string, args: string[], opts: { netns?: string; input?: string; allowFail?: boolean; timeoutMs?: number } = {}): Promise<string> {
    // Node's stdio pipes are socketpairs, which `fopen("/dev/stdin")` rejects (wg setconf, and nft
    // >= 1.0.9 `-f -`: "Not a regular file"). Stage such input in a private temp file instead;
    // it is still one invocation (for nft: one atomic kernel transaction).
    const stdinArg = cmd === 'nft' && args.length === 2 && args[0] === '-f' && args[1] === '-' ? 1 : args.indexOf('/dev/stdin');
    if (stdinArg >= 0 && opts.input !== undefined) {
      const dir = mkdtempSync(join(tmpdir(), 'ngd-in-'));
      const file = join(dir, 'input');
      writeFileSync(file, opts.input, { mode: 0o600 });
      try {
        const staged = [...args];
        staged[stdinArg] = file;
        return await this.run(cmd, staged, { netns: opts.netns, allowFail: opts.allowFail, timeoutMs: opts.timeoutMs });
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    }
    const [c, a] = inNetns(opts.netns, cmd, args);
    return new Promise((resolve, reject) => {
      // timeoutMs: SIGKILL a command that hangs (a stuck tool must never wedge the daemon).
      const child = execFile(c, a, { maxBuffer: 32 << 20, timeout: opts.timeoutMs ?? 0, killSignal: 'SIGKILL' }, (err, stdout, stderr) => {
        const killed = (err as { killed?: boolean } | null)?.killed && opts.timeoutMs ? ` (killed after ${opts.timeoutMs}ms)` : '';
        if (err && !opts.allowFail) reject(new ExecError(`${c} ${a.join(' ')}`, ((err as NodeJS.ErrnoException).code ?? null) as string | null, String(stderr) + killed));
        else resolve(String(stdout));
      });
      if (opts.input !== undefined) child.stdin?.end(opts.input);
    });
  }
}

/** Records commands instead of running them (macOS unit tests). */
export class RecordingExec implements Exec {
  readonly calls: Array<{ netns?: string; cmd: string; args: string[]; input?: string }> = [];
  responses: Array<{ match: RegExp; out: string }> = [];
  /** Commands (matched with their netns prefix, as in lines()) that exit non-zero. */
  failures: RegExp[] = [];
  async run(cmd: string, args: string[], opts: { netns?: string; input?: string; allowFail?: boolean } = {}): Promise<string> {
    this.calls.push({ netns: opts.netns, cmd, args, input: opts.input });
    const line = `${cmd} ${args.join(' ')}`;
    if (this.failures.some((f) => f.test(`${opts.netns ? `[${opts.netns}] ` : ''}${line}`))) {
      if (opts.allowFail) return '';
      throw new Error(`${line} failed (1): simulated`);
    }
    return this.responses.find((r) => r.match.test(line))?.out ?? '';
  }
  lines(): string[] {
    return this.calls.map((c) => `${c.netns ? `[${c.netns}] ` : ''}${c.cmd} ${c.args.join(' ')}`);
  }
}

/** True if `pid` no longer runs (gone, or a zombie waiting to be reaped). */
export function pidExited(pid: number, readStat: (path: string) => string = (path) => readFileSync(path, 'utf8')): boolean {
  let stat: string;
  try {
    stat = readStat(`/proc/${pid}/stat`);
  } catch {
    return true;
  }
  // "<pid> (<comm>) <state> ..." — comm may contain spaces/parens, so split at the LAST ')'.
  const state = stat.slice(stat.lastIndexOf(')') + 2, stat.lastIndexOf(')') + 3);
  return state === 'Z' || state === 'X';
}
