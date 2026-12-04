// Which nodes may restore a checkpoint taken on which other node.
//
// A checkpointed process keeps running the code paths its libraries picked at start-up (glibc
// ifuncs, OpenSSL's capability vector, a JIT's generated code). Restoring it on a CPU without one
// of those instruction-set extensions crashes it with SIGILL on first use, after `criu restore`
// itself succeeded (measured: AMD EPYC Genoa -> Intel Skylake dies in OpenSSL's SHA-NI path; the
// other direction works; see docs/HETZNER-X86.md).
//
// Platform strings:
//   "x64"                     architecture only (older agents, simulator): matches equal strings
//   "x64/<class>"             operator-declared CPU class (NGD_CPU_CLASS, e.g. a masked baseline):
//                             exact match only
//   "x64|avx2,sha_ni,..."     auto-detected ISA features: a node may restore state taken on
//                             another node of the same architecture whose features it has all of
//
// Mixed pools (e.g. one AMD EPYC, one older and one newer Intel Xeon VM): a new process is started
// with the features its pool does not share hidden from the libraries that dispatch on them
// (poolBaseline + cpuMaskEnv), and is bound to that common baseline instead of to its first node.

/** ISA extensions that user-space code dispatches on (x86 /proc/cpuinfo "flags" names). */
const X86_ISA = new Set([
  // (Ring-0-only extensions such as xsaves and wbnoinvd are left out: user code cannot use them.)
  'sse3', 'ssse3', 'sse4_1', 'sse4_2', 'sse4a', 'popcnt', 'abm', 'avx', 'avx2', 'fma', 'f16c',
  'bmi1', 'bmi2', 'adx', 'aes', 'pclmulqdq', 'sha_ni', 'vaes', 'vpclmulqdq', 'gfni', 'movbe',
  'rdrand', 'rdseed', 'xsave', 'xsavec', 'xsaveopt', 'pku', 'erms', 'fsrm', 'clflushopt',
  'clwb', 'avx_vnni', 'avx_vnni_int8', 'avx_ifma', 'avx_ne_convert', 'serialize', 'movdiri',
  'movdir64b', 'rdpid', 'cx16', 'lahf_lm', 'prefetchw',
]);
const isX86Isa = (f: string) => X86_ISA.has(f) || f.startsWith('avx512') || f.startsWith('amx');

/**
 * The platform string of this machine from /proc/cpuinfo text. On arm64 every "Features" entry is
 * an ISA extension; on x86 only user-visible ones count (not bug or mitigation flags, which
 * differ between otherwise identical hosts).
 */
export function detectPlatform(arch: string, cpuinfo: string | undefined, cpuClass?: string): string {
  if (cpuClass) return `${arch}/${cpuClass}`;
  if (!cpuinfo) return arch;
  const line = cpuinfo.split('\n').find((l) => /^(flags|Features)\s*:/.test(l));
  if (!line) return arch;
  const all = line.slice(line.indexOf(':') + 1).trim().split(/\s+/).filter(Boolean);
  const feats = arch === 'x64' ? all.filter(isX86Isa) : all;
  return `${arch}|${[...new Set(feats)].sort().join(',')}`;
}

function parse(p: string): { arch: string; feats?: Set<string> } {
  const i = p.indexOf('|');
  return i < 0 ? { arch: p } : { arch: p.slice(0, i), feats: new Set(p.slice(i + 1).split(',').filter(Boolean)) };
}

/**
 * May a node of platform `node` restore state taken on platform `taken`? Unknown on either side
 * means yes (older agents, simulator defaults).
 */
export function platformCompatible(node: string | undefined, taken: string | undefined): boolean {
  if (!taken || !node || node === taken) return true;
  const n = parse(node);
  const t = parse(taken);
  if (n.arch !== t.arch || !n.feats || !t.feats) return false;
  for (const f of t.feats) if (!n.feats.has(f)) return false;
  return true;
}

/** Features `taken` needs that `node` lacks (for error messages). */
export function missingFeatures(node: string | undefined, taken: string | undefined): string[] {
  const n = parse(node ?? '');
  const t = parse(taken ?? '');
  if (!n.feats || !t.feats) return [];
  return [...t.feats].filter((f) => !n.feats!.has(f));
}

/** Short human form: "x64 (42 ISA features)". */
export function describePlatform(p: string | undefined): string {
  if (!p) return 'unknown';
  const { arch, feats } = parse(p);
  return feats ? `${arch} (${feats.size} ISA features)` : p;
}

/**
 * The features every auto-detected platform of architecture `arch` in `platforms` has (other
 * architectures, operator classes and unknown platforms are ignored). Undefined when there is none.
 */
export function poolBaseline(platforms: Array<string | undefined>, arch: string): string | undefined {
  const parsed = platforms.filter((p): p is string => !!p && p.includes('|')).map(parse).filter((p) => p.arch === arch);
  if (!parsed.length) return undefined;
  let common: Set<string> | undefined;
  for (const p of parsed) {
    if (!p.feats) continue;
    common = common ? new Set([...common].filter((f) => p.feats!.has(f))) : new Set(p.feats);
  }
  return `${arch}|${[...(common ?? [])].sort().join(',')}`;
}

// How each x86 feature is hidden from the libraries that pick code paths on it at start-up:
//   glibc   GLIBC_TUNABLES=glibc.cpu.hwcaps=-NAME (string functions, libm, glibc-hwcaps libraries)
//   ossl    OPENSSL_ia32cap bit (word:bit) of OpenSSL's capability vector (SHA, AES, GHASH, RSA...)
//   npy     NPY_DISABLE_CPU_FEATURES (NumPy >= 1.20 dispatch)
// OpenBLAS (OPENBLAS_CORETYPE) and HotSpot (JAVA_TOOL_OPTIONS) are capped from the AVX level.
const X86_MASKS: Record<string, { glibc?: string; ossl?: [1 | 2, number]; npy?: string[] }> = {
  avx: { glibc: 'AVX', ossl: [1, 60], npy: ['AVX'] },
  avx2: { glibc: 'AVX2', ossl: [2, 5], npy: ['AVX2'] },
  fma: { glibc: 'FMA', ossl: [1, 44], npy: ['FMA3'] },
  f16c: { glibc: 'F16C', npy: ['F16C'] },
  bmi1: { glibc: 'BMI1', ossl: [2, 3] },
  bmi2: { glibc: 'BMI2', ossl: [2, 8] },
  adx: { ossl: [2, 19] },
  rdseed: { ossl: [2, 18] },
  aes: { ossl: [1, 57] },
  pclmulqdq: { ossl: [1, 33] },
  movbe: { glibc: 'MOVBE', ossl: [1, 54] },
  sha_ni: { ossl: [2, 29] },
  gfni: { ossl: [2, 40] },
  vaes: { ossl: [2, 41] },
  vpclmulqdq: { ossl: [2, 42] },
  erms: { glibc: 'ERMS' },
  fsrm: { glibc: 'FSRM' },
  xsavec: { glibc: 'XSAVEC' },
  avx512f: { glibc: 'AVX512F', ossl: [2, 16], npy: ['AVX512F', 'AVX512CD', 'AVX512_SKX', 'AVX512_CLX', 'AVX512_CNL', 'AVX512_ICL', 'AVX512_SPR'] },
  avx512dq: { glibc: 'AVX512DQ', ossl: [2, 17], npy: ['AVX512_SKX'] },
  avx512cd: { glibc: 'AVX512CD', ossl: [2, 28], npy: ['AVX512CD'] },
  avx512bw: { glibc: 'AVX512BW', ossl: [2, 30], npy: ['AVX512_SKX'] },
  avx512vl: { glibc: 'AVX512VL', ossl: [2, 31], npy: ['AVX512_SKX'] },
  avx512ifma: { ossl: [2, 21], npy: ['AVX512_CNL'] },
  avx512vbmi: { ossl: [2, 33], npy: ['AVX512_CNL'] },
  avx512_vbmi2: { ossl: [2, 38], npy: ['AVX512_ICL'] },
  avx512_vnni: { ossl: [2, 43], npy: ['AVX512_CLX'] },
  avx512_bitalg: { ossl: [2, 44], npy: ['AVX512_ICL'] },
  avx512_vpopcntdq: { ossl: [2, 46], npy: ['AVX512_ICL'] },
  avx512_fp16: { glibc: 'AVX512_FP16', npy: ['AVX512_SPR'] },
};

export interface CpuMask {
  /** Environment for the new process (merge GLIBC_TUNABLES with any the workload sets). */
  env: Record<string, string>;
  /** Features this node has beyond the baseline, hidden by `env`. */
  hidden: string[];
  /** Features beyond the baseline no known switch hides (code that runs CPUID itself may use them). */
  unmasked: string[];
}

/**
 * Environment that makes a process started on `node` behave as if it ran on `baseline` (both
 * auto-detected x64 platform strings). Undefined when there is nothing to hide or the platforms
 * are not comparable.
 */
export function cpuMaskEnv(node: string | undefined, baseline: string | undefined): CpuMask | undefined {
  if (!node || !baseline) return undefined;
  const n = parse(node);
  const b = parse(baseline);
  if (n.arch !== 'x64' || b.arch !== 'x64' || !n.feats || !b.feats) return undefined;
  const extra = [...n.feats].filter((f) => !b.feats!.has(f)).sort();
  if (!extra.length) return undefined;
  const glibc: string[] = [];
  const ossl = [0n, 0n];
  const npy = new Set<string>();
  const hidden: string[] = [];
  const unmasked: string[] = [];
  for (const f of extra) {
    const m = X86_MASKS[f];
    if (!m) { unmasked.push(f); continue; }
    hidden.push(f);
    if (m.glibc) glibc.push(`-${m.glibc}`);
    if (m.ossl) ossl[m.ossl[0] - 1] |= 1n << BigInt(m.ossl[1]);
    for (const x of m.npy ?? []) npy.add(x);
  }
  const env: Record<string, string> = {};
  if (glibc.length) env.GLIBC_TUNABLES = `glibc.cpu.hwcaps=${glibc.join(',')}`;
  if (ossl[0] || ossl[1]) env.OPENSSL_ia32cap = `~0x${ossl[0].toString(16)}:~0x${ossl[1].toString(16)}`;
  if (npy.size) env.NPY_DISABLE_CPU_FEATURES = [...npy].join(' ');
  if (n.feats.has('avx512f') && !b.feats.has('avx512f')) {
    const level = b.feats.has('avx2') ? 2 : b.feats.has('avx') ? 1 : 0;
    env.OPENBLAS_CORETYPE = b.feats.has('avx2') && b.feats.has('fma') ? 'Haswell' : b.feats.has('avx') ? 'Sandybridge' : 'Nehalem';
    env.JAVA_TOOL_OPTIONS = `-XX:UseAVX=${level}${b.feats.has('sha_ni') ? '' : ' -XX:-UseSHA'}`;
  } else if (n.feats.has('sha_ni') && !b.feats.has('sha_ni')) {
    env.JAVA_TOOL_OPTIONS = '-XX:-UseSHA';
  }
  return { env, hidden, unmasked };
}

/** The workload's environment over the mask's, with glibc tunables combined instead of replaced. */
export function mergeMaskEnv(own: Record<string, string> | undefined, mask: Record<string, string>): Record<string, string> {
  const out = { ...mask, ...own };
  if (own?.GLIBC_TUNABLES && mask.GLIBC_TUNABLES) out.GLIBC_TUNABLES = `${mask.GLIBC_TUNABLES}:${own.GLIBC_TUNABLES}`;
  return out;
}

/** Architecture part of a platform string ("x64|..." / "x64/class" / "x64" -> "x64"). */
export function platformArch(p: string | undefined): string | undefined {
  return p ? p.split(/[|/]/)[0] : undefined;
}
