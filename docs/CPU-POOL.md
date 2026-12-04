# Mixed-CPU pools: one cluster, Intel and AMD, every node interchangeable

A CRIU checkpoint holds a process's memory exactly as it was, including the choices its libraries
made **once at start-up**: glibc picks AVX-512 `memcpy`, OpenSSL picks SHA-NI / VAES code paths,
NumPy picks AVX-512 kernels. Restore that process on a CPU that lacks one of those instructions
and it runs until the first such instruction, then dies with `SIGILL` (invalid opcode). The
restore itself succeeds, which makes this failure easy to miss.

ngd solves it without bare metal, without OpenVZ, and without hypervisor CPU models: on ordinary
cloud KVM VMs, every workload is **started** with only the CPU features that every node in the
pool shares. A checkpoint can then move to any node.

> Measured on Hetzner Cloud, 2026-12-03, Ubuntu 24.04, CRIU 4.3: Intel Skylake + AMD Genoa +
> AMD Milan + AMD Rome. Raw output: [`docs/data/hetzner-2026-12-03-pool2/`](data/hetzner-2026-12-03-pool2/)
> (AMD-only run: [`docs/data/hetzner-2026-12-03-pool/`](data/hetzner-2026-12-03-pool/)).

## Results at a glance

| | Pool mode (default) | Native mode (`cpu: "native"`) |
|---|---|---|
| Tours around all 4 CPUs (Python + Node.js, 4 rounds each, every start node) | **32 / 32 kept running** | **0 / 32** — every tour died on its first hop to a weaker CPU |
| Results after moving (SHA-256 hash chain checked against a local recomputation) | **bit-identical in all 32** | — |
| Restore time per hop | 20–90 ms | 20–60 ms (then `SIGILL`) |
| Crypto speed (SHA-256, AES-GCM) | lower on CPUs with extras the pool lacks, see below | full speed |
| Where it may move | **any node** | only nodes with every feature of the node it started on |

```mermaid
flowchart LR
  subgraph pool["cpu: pool (default)"]
    direction LR
    I1[Intel Skylake] -->|ok| G1[AMD Genoa] -->|ok| M1[AMD Milan] -->|ok| R1[AMD Rome] -->|ok| I1
  end
  subgraph native["cpu: native"]
    direction LR
    G2[AMD Genoa] -->|"SIGILL (AVX-512, VAES, …)"| M2[AMD Milan]
    R2[AMD Rome] -->|"SIGILL (SHA-NI)"| I2[Intel Skylake]
  end
```

## How it works

```mermaid
sequenceDiagram
  participant N as Every node
  participant R as Router
  participant A as Agent (start node)
  participant P as Workload process
  N->>R: register: architecture + ISA features (/proc/cpuinfo)
  R->>R: baseline = features every registered node of that architecture shares
  R->>A: provision(spec, baseline)
  A->>P: start with masks for "own features − baseline"
  Note over P: libraries pick baseline code paths once, at start-up
  A-->>A: checkpoints (CRIU) carry those choices
  R->>N: failover / move / resume: any node ⊇ baseline
```

1. **Discovery.** Each node reports its architecture and ISA features on registration
   (`packages/shared/src/platform.ts`). Nothing to configure.
2. **Baseline.** The router intersects the features of every registered node of that architecture. A new
   workload is started with that baseline, which is recorded with it.
3. **Masks.** The agent hides what the start node has beyond the baseline, using each runtime's
   own documented switch, set as environment variables of the new process:

   | Variable | Affects | Example (Genoa in a pool with Skylake) |
   |---|---|---|
   | `GLIBC_TUNABLES=glibc.cpu.hwcaps=-…` | glibc string/memory functions, `ld.so` hwcaps library selection | `-AVX512F,-AVX512BW,-ERMS,-FSRM,…` |
   | `OPENSSL_ia32cap=~…:~…` | OpenSSL (Node.js, Python `hashlib`/`ssl`, nginx, …) | clears SHA-NI, VAES, VPCLMULQDQ, AVX-512 bits |
   | `NPY_DISABLE_CPU_FEATURES` | NumPy SIMD dispatch | `AVX512F AVX512_SKX AVX512_ICL …` |
   | `OPENBLAS_CORETYPE` | OpenBLAS kernel choice | `Haswell` |
   | `JAVA_TOOL_OPTIONS=-XX:UseAVX=` | HotSpot JIT | `-XX:UseAVX=2` |

4. **Placement.** Standbys, failover, `move` and `resume` go to any node whose features include
   the workload's baseline. A node that joins later with fewer features lowers the baseline for
   **new** workloads (and cold starts) only; existing workloads keep theirs and the router avoids
   nodes below it.

The per-node masks of this run (from `pool.log`):

| Node | CPU | Features | Hidden from new processes |
|---|---|---|---|
| intel | Intel Xeon Skylake (cx23) | 30 | AVX-512 (F, BW, CD, DQ, VL), ERMS |
| amd-shared | AMD EPYC Genoa (cpx22) | 45 | AVX-512 (12 extensions), VAES, VPCLMULQDQ, GFNI, **SHA-NI**, ERMS, FSRM |
| amd-dedicated | AMD EPYC Milan (ccx13) | 30 | **SHA-NI**, ERMS, FSRM |
| amd-older | AMD EPYC Rome (cpx11) | 27 | **SHA-NI** |
| **pool baseline** | | **23** | AVX2, FMA, AES-NI, PCLMULQDQ, BMI1/2, ADX, … kept |

SHA-NI is hidden on every AMD node because the Intel Skylake node does not have it.

## What it costs

Same VM, same binary, without and with the masks (`openssl speed -evp`, 16 KiB blocks; NumPy
512×512 matmul ×20 and a 4M-element sort ×5):

| Node | SHA-256 | AES-256-GCM | NumPy matmul | NumPy sort |
|---|---|---|---|---|
| Intel Skylake | 337 → 318 MB/s (**−6%**) | 2.90 → 2.91 GB/s (0%) | 2.44 → 2.38 s (0%) | 0.45 → 2.23 s (**5× slower**) |
| AMD Genoa | 1750 → 533 MB/s (**−70%**) | 10.2 → 4.26 GB/s (**−58%**) | 1.62 → 1.73 s (−7%) | 1.48 → 1.28 s (0%) |
| AMD Milan | 1755 → 629 MB/s (**−64%**) | 4.78 → 4.74 GB/s (0%) | 1.11 → 1.04 s (0%) | 1.44 → 1.51 s (−5%) |
| AMD Rome | 1552 → 456 MB/s (**−71%**) | 3.72 → 3.72 GB/s (0%) | 1.79 → 1.99 s (−11%) | 1.52 → 1.52 s (0%) |

```mermaid
xychart-beta
  title "SHA-256 throughput, MB/s (native vs pool)"
  x-axis ["Skylake native", "Skylake pool", "Genoa native", "Genoa pool", "Milan native", "Milan pool", "Rome native", "Rome pool"]
  y-axis "MB/s" 0 --> 1800
  bar [337, 318, 1750, 533, 1755, 629, 1552, 456]
```

Read it as: **the pool runs at the speed of its weakest member, for the instructions that
member lacks.** Everything else (general code, AVX2, AES-NI, memory bandwidth) is unaffected.

- The cost is concentrated in what the weakest CPU lacks. Here that is SHA-NI (−64…−71% SHA-256
  on AMD) and AVX-512 (Genoa's VAES AES-GCM path, NumPy's AVX-512 sort on Skylake).
- In the AMD-only pool ([run 1](data/hetzner-2026-12-03-pool/pool.log)) every node had SHA-NI and
  SHA-256 lost **nothing**; only Genoa's AES-GCM (VAES) dropped 55%.
- **Choose the pool, not just the vendor.** One older node lowers the baseline for everything
  started after it joined. Keeping crypto-heavy services in a pool of SHA-NI CPUs keeps them fast.

## When to use `cpu: "native"`

```json
{ "name": "hasher", "command": ["node", "worker.js"], "redundancy": 2, "cpu": "native" }
```

Native mode starts the process with every feature of its start node. It is fully protected, but
only between nodes that have all of those features, so in a mixed pool it has fewer places to go
(placement says so with `placement.insufficient_nodes`). Use it for a hot crypto or SIMD path in a
pool of identical CPUs, or when that speed matters more than where it can fail over to.

## Limits

- **Same architecture only.** x86_64 ↔ arm64 is never possible with process checkpoints.
- **Runtimes that ignore the switches above** (hand-written assembly that runs `CPUID` itself,
  a JIT without a feature flag) can still select a missing instruction. The test workloads here
  use OpenSSL, glibc, zlib, NumPy/OpenBLAS and V8; for anything else, test a `move` across your
  CPUs before relying on it (`bench/hetzner/pool.ts` does exactly that).
- **The baseline is fixed when a workload starts.** A new, weaker node can only host workloads
  started after it joined (or restarted since).

## Reproduce

```sh
HCLOUD_TOKEN=... REPS=4 node bench/hetzner/pool.ts   # ~75 min, a few cents; VMs deleted at the end
```

It creates the VMs (`NODES=label:type:location,...` to choose; types that are out of stock are
skipped), computes the baseline and masks with ngd's own code, carries a Python and a Node.js
process around every CPU in both modes with CRIU, checks every result against a local
recomputation, and measures the speeds above.
