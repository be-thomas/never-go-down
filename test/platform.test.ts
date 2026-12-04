import { test } from 'node:test';
import assert from 'node:assert/strict';
import { cpuMaskEnv, describePlatform, detectPlatform, mergeMaskEnv, missingFeatures, platformCompatible, poolBaseline } from '@ngd/shared';

// /proc/cpuinfo flag lines of the two Hetzner Cloud VMs measured in docs/HETZNER-X86.md (cx23 Intel
// Xeon Skylake, cpx22 AMD EPYC Genoa), verbatim.
const SKYLAKE =
  'flags\t\t: fpu vme de pse tsc msr pae mce cx8 apic sep mtrr pge mca cmov pat pse36 clflush mmx fxsr sse sse2 ht syscall nx pdpe1gb rdtscp lm constant_tsc rep_good nopl xtopology cpuid tsc_known_freq pni pclmulqdq ssse3 fma cx16 pcid sse4_1 sse4_2 x2apic movbe popcnt tsc_deadline_timer aes xsave avx f16c rdrand hypervisor lahf_lm abm 3dnowprefetch cpuid_fault pti ssbd ibrs ibpb fsgsbase bmi1 avx2 smep bmi2 erms invpcid avx512f avx512dq rdseed adx smap clwb avx512cd avx512bw avx512vl xsaveopt xsavec xgetbv1 xsaves arat pku ospke md_clear';
const GENOA =
  'flags\t\t: fpu vme de pse tsc msr pae mce cx8 apic sep mtrr pge mca cmov pat pse36 clflush mmx fxsr sse sse2 ht syscall nx mmxext fxsr_opt pdpe1gb rdtscp lm rep_good nopl cpuid extd_apicid tsc_known_freq pni pclmulqdq ssse3 fma cx16 pcid sse4_1 sse4_2 x2apic movbe popcnt aes xsave avx f16c rdrand hypervisor lahf_lm cmp_legacy cr8_legacy abm sse4a misalignsse 3dnowprefetch osvw topoext perfctr_core ssbd ibrs ibpb stibp ibrs_enhanced vmmcall fsgsbase bmi1 avx2 smep bmi2 erms invpcid avx512f avx512dq rdseed adx smap avx512ifma clflushopt clwb avx512cd sha_ni avx512bw avx512vl xsaveopt xsavec xgetbv1 xsaves avx512_bf16 clzero xsaveerptr wbnoinvd arat avx512vbmi umip pku ospke avx512_vbmi2 gfni vaes vpclmulqdq avx512_vnni avx512_bitalg avx512_vpopcntdq la57 rdpid fsrm';

test('platform: ISA features from /proc/cpuinfo, bug and mitigation flags ignored', () => {
  const p = detectPlatform('x64', SKYLAKE);
  assert.match(p, /^x64\|/);
  for (const f of ['avx512f', 'aes', 'avx2', 'pku']) assert.ok(p.split(/[|,]/).includes(f), f);
  for (const f of ['ibrs', 'md_clear', 'hypervisor', 'ssbd', 'arch_capabilities']) assert.ok(!p.includes(f), f);
  assert.equal(detectPlatform('x64', SKYLAKE.replace(' md_clear', '')), p, 'a mitigation flag does not split a pool');
  assert.equal(detectPlatform('arm64', 'Features\t: fp asimd aes sha2 atomics sve'), 'arm64|aes,asimd,atomics,fp,sha2,sve');
  assert.equal(detectPlatform('x64', SKYLAKE, 'v3-baseline'), 'x64/v3-baseline', 'operator class wins');
  assert.equal(detectPlatform('x64', undefined), 'x64');
});

test('platform: Skylake -> Genoa allowed, Genoa -> Skylake refused (as measured)', () => {
  const intel = detectPlatform('x64', SKYLAKE);
  const amd = detectPlatform('x64', GENOA);
  assert.equal(platformCompatible(amd, intel), true, 'Intel-started state restores on AMD');
  assert.equal(platformCompatible(intel, amd), false, 'AMD-started state does not restore on Intel');
  assert.ok(missingFeatures(intel, amd).includes('sha_ni'));
  assert.ok(missingFeatures(intel, amd).includes('vaes'));
  assert.equal(platformCompatible(intel, intel), true);
  assert.equal(platformCompatible('arm64|aes,fp', intel), false, 'never across architectures');
  assert.equal(platformCompatible('x64/v3', 'x64/v3'), true);
  assert.equal(platformCompatible('x64/v3', 'x64/v4'), false);
  assert.equal(platformCompatible(intel, 'x64/v3'), false, 'a declared class only matches itself');
  assert.equal(platformCompatible(undefined, amd), true, 'unknown (older agent): allowed');
  assert.equal(describePlatform(amd), `x64 (${amd.split(',').length} ISA features)`);
});

test('pool baseline of the two Hetzner VMs and the masks that make AMD look like it', () => {
  const intel = detectPlatform('x64', SKYLAKE);
  const amd = detectPlatform('x64', GENOA);
  const base = poolBaseline([intel, amd, 'arm64|asimd', undefined, 'x64/legacy'], 'x64')!;
  assert.equal(base, intel, 'Skylake has nothing Genoa lacks, so it is the baseline');
  assert.ok(platformCompatible(intel, base) && platformCompatible(amd, base));
  assert.equal(cpuMaskEnv(intel, base), undefined, 'nothing to hide on the weakest node');
  const m = cpuMaskEnv(amd, base)!;
  assert.deepEqual(m.unmasked, ['clflushopt', 'rdpid', 'sse4a', 'avx512_bf16'].sort());
  for (const f of ['sha_ni', 'vaes', 'vpclmulqdq', 'gfni', 'fsrm', 'avx512_vnni', 'avx512ifma']) assert.ok(m.hidden.includes(f), f);
  assert.equal(m.env.GLIBC_TUNABLES, 'glibc.cpu.hwcaps=-FSRM');
  // SHA 29, IFMA 21, VBMI 33, GFNI 40, VAES 41, VPCLMULQDQ 42, VNNI 43, BITALG 44, VBMI2 38, VPOPCNTDQ 46
  const bits = [21, 29, 33, 38, 40, 41, 42, 43, 44, 46].reduce((a, b) => a | (1n << BigInt(b)), 0n);
  assert.equal(m.env.OPENSSL_ia32cap, `~0x0:~0x${bits.toString(16)}`);
  assert.equal(m.env.JAVA_TOOL_OPTIONS, '-XX:-UseSHA');
  assert.equal(m.env.OPENBLAS_CORETYPE, undefined, 'both have AVX-512F: OpenBLAS may keep its kernels');
  // Without AVX-512 in the pool every library is capped at AVX2.
  const noAvx512 = cpuMaskEnv('x64|avx,avx2,avx512f,avx512bw,fma,sha_ni', 'x64|avx,avx2,fma')!;
  assert.equal(noAvx512.env.GLIBC_TUNABLES, 'glibc.cpu.hwcaps=-AVX512BW,-AVX512F');
  assert.equal(noAvx512.env.OPENBLAS_CORETYPE, 'Haswell');
  assert.equal(noAvx512.env.JAVA_TOOL_OPTIONS, '-XX:UseAVX=2 -XX:-UseSHA');
  assert.equal(mergeMaskEnv({ GLIBC_TUNABLES: 'glibc.malloc.arena_max=2', X: '1' }, noAvx512.env).GLIBC_TUNABLES, 'glibc.cpu.hwcaps=-AVX512BW,-AVX512F:glibc.malloc.arena_max=2');
});
