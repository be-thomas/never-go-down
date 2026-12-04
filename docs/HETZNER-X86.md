# Real x86 hardware: Hetzner Cloud, Intel vs AMD

> **TL;DR**
> - 🧠 A **500 MB** process checkpoints in **8 MB / ~70 ms** with incremental (soft-dirty) dumps,
>   instead of **506 MB / ~0.5 s** for a full dump: **61× less data** per sync. The incremental
>   cost depends on how much memory the process *changed*, not how big it is.
> - 💥 Checkpoint on **AMD EPYC**, restore on **Intel Xeon**: `criu restore` **succeeds**, then the
>   process dies with **SIGILL** in OpenSSL on its first hash. CRIU's own CPU check did not catch it.
>   **ngd now does** (it refuses that move, by ISA feature set).
> - ✅ Intel → AMD works as-is. AMD → Intel works when the process starts with the pool's
>   **common CPU features** only (glibc + OpenSSL masks). Every run was verified by recomputing
>   the process's hash chain: restored processes produce **bit-identical results**.
> - 🐢 That common baseline has a price on the newer CPU: SHA-256 **3.1× slower**, AES-GCM
>   **2.4× slower** on AMD Genoa (still faster than the Intel at AES-GCM).

Measured on 2026-12-03. Every number on this page comes from the raw logs in
[`data/hetzner-2026-12-03/`](data/hetzner-2026-12-03/), produced by
[`bench/hetzner/run.sh`](../bench/hetzner/run.sh) (one command, ~25 minutes, a few cents).

---

## The machines

| | Intel | AMD |
|---|---|---|
| Hetzner type | `cx23` (cost-optimized, shared) | `cpx22` (regular, shared) |
| CPU | Intel Xeon (Skylake, IBRS, no TSX) | AMD EPYC-Genoa |
| vCPU / RAM | 2 / 4 GB | 2 / 4 GB |
| AVX-512 | ✅ F, BW, CD, DQ, VL | ✅ F, BW, CD, DQ, VL **+ VNNI, BF16, VBMI, VBMI2, IFMA, BITALG, VPOPCNTDQ** |
| SHA-NI | ❌ | ✅ |
| VAES / VPCLMULQDQ / GFNI | ❌ | ✅ |
| `/dev/kvm` | ❌ | ❌ |
| Price | €0.0088 / h | €0.0312 / h |

Both: location `nbg1`, Ubuntu 24.04, kernel 6.8.0-151, CRIU 4.3, Node 22, Python 3.12.

```mermaid
flowchart LR
  subgraph I["Intel Xeon Skylake (cx23)"]
    i1["31 ISA features"]
  end
  subgraph A["AMD EPYC Genoa (cpx22)"]
    a1["47 ISA features<br/>= all 31 of Intel's<br/>+ sha_ni, vaes, gfni, vpclmulqdq,<br/>avx512_vnni, avx512_bf16, … (16 more)"]
  end
  I -- "✅ restore OK<br/>(AMD has everything Intel has)" --> A
  A -- "💥 SIGILL<br/>(Intel lacks 16 features)" --> I
```

---

## 1. Full vs incremental checkpoints

The test process allocates *N* MB, then keeps flipping bytes in random 4 KB pages at about
**8 MB/s**: a busy service. Every second it is checkpointed with `criu dump --leave-running`, either
in full or incrementally (`--track-mem --prev-images-dir`, using the kernel's soft-dirty bits).
Five dumps of each kind per row; the table shows medians (min–max).

### Size written per checkpoint

```mermaid
xychart-beta
  title "MB per checkpoint: full dump (bars) vs incremental (line), Node.js on AMD"
  x-axis ["128 MB process", "299 MB process", "550 MB process"]
  y-axis "MB" 0 --> 550
  bar [87.6, 258.4, 509.3]
  line [8.0, 8.3, 8.4]
```

```mermaid
xychart-beta
  title "MB per checkpoint: full dump (bars) vs incremental (line), Python on Intel"
  x-axis ["91 MB process", "261 MB process", "512 MB process"]
  y-axis "MB" 0 --> 550
  bar [84.2, 254.8, 505.8]
  line [7.8, 8.2, 8.2]
```

### Time per checkpoint (process frozen for part of it)

```mermaid
xychart-beta
  title "ms per checkpoint: full (bars) vs incremental (line), Node.js on Intel"
  x-axis ["128 MB", "299 MB", "550 MB"]
  y-axis "ms" 0 --> 700
  bar [140, 290, 682]
  line [61, 70, 102]
```

```mermaid
xychart-beta
  title "ms per checkpoint: full (bars) vs incremental (line), Node.js on AMD"
  x-axis ["128 MB", "299 MB", "550 MB"]
  y-axis "ms" 0 --> 700
  bar [103, 235, 417]
  line [64, 77, 82]
```

### All numbers

| Runtime | Resident | CPU | Full: size | Full: time | Incremental: size | Incremental: time | Data saved |
|---|---:|---|---:|---:|---:|---:|---:|
| Python | 91 MB | Intel | 84.2 MB | 128 ms (111–141) | 7.8 MB | 60 ms (43–83) | **11×** |
| Python | 91 MB | AMD | 84.2 MB | 99 ms (75–106) | 7.9 MB | 55 ms (28–60) | **11×** |
| Python | 261 MB | Intel | 254.8 MB | 270 ms (256–533) | 8.2 MB | 64 ms (57–81) | **31×** |
| Python | 261 MB | AMD | 254.8 MB | 212 ms (186–271) | 8.1 MB | 34 ms (32–67) | **31×** |
| Python | 512 MB | Intel | 505.8 MB | 553 ms (508–693) | 8.2 MB | 65 ms (55–91) | **62×** |
| Python | 512 MB | AMD | 505.8 MB | 430 ms (410–455) | 8.2 MB | 74 ms (41–77) | **62×** |
| Node.js | 128 MB | Intel | 87.6 MB | 140 ms (123–167) | 8.0 MB | 61 ms (57–69) | **11×** |
| Node.js | 128 MB | AMD | 87.6 MB | 103 ms (77–116) | 8.0 MB | 64 ms (44–65) | **11×** |
| Node.js | 299 MB | Intel | 258.4 MB | 290 ms (281–323) | 8.3 MB | 70 ms (62–77) | **31×** |
| Node.js | 299 MB | AMD | 258.4 MB | 235 ms (234–254) | 8.3 MB | 77 ms (69–94) | **31×** |
| Node.js | 550 MB | Intel | 509.4 MB | 682 ms (619–1412) | 8.4 MB | 102 ms (65–123) | **61×** |
| Node.js | 550 MB | AMD | 509.3 MB | 417 ms (387–436) | 8.4 MB | 82 ms (80–86) | **61×** |

**Reading it:**
- Incremental size ≈ the memory the process dirtied since the last checkpoint (8 MB/s × 1 s here),
  **independent of process size**. A mostly idle 2 GB process would ship kilobytes.
- Full-dump time grows linearly (~1.1 ms/MB on Intel, ~0.8 ms/MB on AMD); incremental stays at
  **35–100 ms**.
- Earlier result on the `arm64` dev cluster (no soft-dirty on arm64, so full dumps only): ≈60 ms per
  checkpoint for a small process. That is why the request/response cost in the
  [README](../README.md#known-limits) is ~60 ms per round trip. On x86 the same holding round
  trip is bounded by the incremental dump, not the process size.

> **Status in ngd:** the CRIU driver currently uses soft-dirty counts on x86 only to *skip*
> checkpoints of idle workloads; each checkpoint is still a full dump that is then page-diffed in
> userspace before sending (the wire already carries only changed pages). Switching the driver
> to `--track-mem` incremental dumps is the next step; these numbers are its expected gain on the
> dump side.

### What crosses the wire

Measured between the two VMs (same location, public network, SSH-encrypted copy, 450 ms SSH
handshake subtracted; `net.log`):

| | |
|---|---:|
| Round trip (ping, avg of 20) | **0.61 ms** |
| Throughput (500 MB) | **≈ 330 MB/s** (≈ 2.7 Gbit/s) |
| Ship one incremental checkpoint (8 MB) | **≈ 25 ms** |
| Ship one full 500 MB image | **≈ 1.5 s** |

```mermaid
xychart-beta
  title "One checkpoint of a 500 MB process, dump + transfer (ms)"
  x-axis ["full (Intel)", "full (AMD)", "incremental (Intel)", "incremental (AMD)"]
  y-axis "ms" 0 --> 2200
  bar [2053, 1930, 90, 99]
```

<sub>Dump medians from the table above (Python, 512 MB) + transfer at 330 MB/s.</sub>

So with incremental dumps a busy 500 MB process could be checkpointed **and** shipped about ten
times a second inside one data centre; with full dumps, about once every two seconds.

---

## 2. Can a checkpoint move between Intel and AMD?

Two workloads, each hashing in a tight loop (OpenSSL picks its SHA-NI/AVX code path **once at
start-up** and caches the choice, as most crypto, compression and JIT runtimes do):

- **Python:** 2,000 chained SHA-256 per tick + a zlib CRC over an 8 MB buffer.
- **Node.js:** 2,000 chained `crypto.createHash('sha256')` per tick (V8 JIT + bundled OpenSSL).

Each run: start on CPU *A* → `criu dump` → copy the image → `criu restore` on CPU *B* → check the
counter keeps rising for 4 s and its hash matches a local recomputation of the chain.

Three start modes:

| Mode | What the process is allowed to use |
|---|---|
| **native** | everything the CPU it starts on has |
| **intersect** | only features **both** CPUs have: glibc `hwcaps=-AVX512_VNNI,-AVX512_BF16`, OpenSSL `OPENSSL_ia32cap` without SHA, VAES, VPCLMULQDQ, GFNI, VNNI |
| **baseline** | x86-64-v3-like: additionally no AVX-512 at all |

### Result (3 repetitions of every cross-vendor cell, plus same-CPU controls)

| | Intel → Intel | AMD → AMD | Intel → AMD | AMD → Intel |
|---|:---:|:---:|:---:|:---:|
| Python, native | ✅ | ✅ | ✅ 4/4 | 💥 **SIGILL 4/4** |
| Python, intersect | — | — | ✅ 3/3 | ✅ 3/3 |
| Python, baseline | ✅ | ✅ | ✅ 4/4 | ✅ 4/4 |
| Node.js, native | ✅ | ✅ | ✅ 4/4 | 💥 **SIGILL 4/4** |
| Node.js, intersect | — | — | ✅ 3/3 | ✅ 3/3 |
| Node.js, baseline | ✅ | ✅ | ✅ 4/4 | ✅ 4/4 |

<sub>Counts = runs that kept going / runs. Native and baseline: 1 first pass (`xcpu-matrix.log`) + 3 repeats (`xcpu-repeat.log`); intersect: 3 repeats. Same-CPU controls: 1 run each. Every 💥 also failed with `--cpu-cap=none`. 44 cross-vendor runs in total: 28 with masked features (28/28 ✅), 8 native Intel→AMD (8/8 ✅), 8 native AMD→Intel (8/8 💥).</sub>

What the crash looks like on the Intel host (`dmesg`):

```
traps: python3[7946] trap invalid opcode ip:73d0b7539eab sp:7fff498e8f18 error:0 in libcrypto.so.3[73d0b72b3000+334000]
traps: node[8819]    trap invalid opcode ip:237412b      sp:7ffff6269f58 error:0 in node[e3c000+24c0000]
```

```mermaid
sequenceDiagram
  participant P as Process (on AMD)
  participant C as CRIU
  participant I as Intel host
  P->>P: start: OpenSSL sees SHA-NI → picks the SHA-NI code path
  C->>P: dump (memory, registers, fds)
  C->>I: restore
  Note over C,I: ✅ criu restore exits 0<br/>(--cpu-cap default and none both pass)
  I->>P: resume execution
  P->>I: sha256rnds2 (SHA-NI instruction)
  I--xP: 💥 #UD invalid opcode → SIGILL, process dead
```

Restored processes that survived produced exactly the expected hash chain (for example Python
counter 65 → `adc80e2fb6b1`, Node.js 69 → `27036a6a8e27`, both directions), so they are not just
alive but computing correctly.

### What ngd does about it

Every node reports its architecture and **ISA feature set** (from `/proc/cpuinfo`, ignoring bug
and mitigation flags). A workload is bound to the features of the node its process **started**
on, and its state only goes to nodes that have **all** of them:

```mermaid
flowchart TD
  S["Process started on node X<br/>workload bound to X's features"] --> Q{"Target node Y:<br/>same arch AND<br/>features(Y) ⊇ features(X)?"}
  Q -- yes --> OK["standby placement, failover,<br/>move, resume allowed"]
  Q -- no --> NO["refused:<br/>409 … lacking sha_ni, vaes, …"]
```

- A workload started on Intel can run standbys on AMD, fail over to AMD, and move back to Intel.
- A workload started on AMD stays on AMD-class nodes; `ngd move` to Intel answers
  `409 node i1 is x64 (31 ISA features); ab was started on x64 (47 ISA features), lacking avx512_bf16, avx512_bitalg, avx512_vbmi2, avx512_vnni, avx512_vpopcntdq, avx512ifma, avx512vbmi, clflushopt, fsrm, gfni, rdpid, sha_ni, sse4a, vaes, vpclmulqdq, wbnoinvd (checkpoints do not cross platforms)`.
- For a fully interchangeable mixed pool, start workloads with the pool's common features (the
  *intersect* masks above) and set the same `NGD_CPU_CLASS` on every node: nodes then match by
  that declared class instead.

Covered by `test/platform.test.ts` (with these two CPUs' real flag lines) and
`mixed Intel/AMD x86 pool` in `test/failover.test.ts`.

---

## 3. What the common baseline costs

Same work, three start modes, on each CPU (`openssl speed`, a Python 64 MB copy loop, a Node.js
hash loop). Higher is better.

| Benchmark | CPU | native | intersect | baseline (no AVX-512) |
|---|---|---:|---:|---:|
| SHA-256, 1 KB blocks (OpenSSL) | Intel | 283 MB/s | 267 MB/s | 240 MB/s |
| SHA-256, 1 KB blocks (OpenSSL) | AMD | **1,460 MB/s** | 476 MB/s (**−67%**) | 436 MB/s |
| AES-256-GCM, 16 KB (OpenSSL) | Intel | 2,603 MB/s | 2,620 MB/s | 2,661 MB/s |
| AES-256-GCM, 16 KB (OpenSSL) | AMD | **10,155 MB/s** | 4,247 MB/s (**−58%**) | 4,245 MB/s |
| `bytes()` copy, 64 MB (Python/glibc) | Intel | 933 MB/s | 941 MB/s | 917 MB/s |
| `bytes()` copy, 64 MB (Python/glibc) | AMD | 1,171 MB/s | 1,165 MB/s | 1,330 MB/s |
| `createHash('sha256')` small (Node.js) | Intel | 464 k/s | 469 k/s | 503 k/s |
| `createHash('sha256')` small (Node.js) | AMD | 1,402 k/s | 1,050 k/s (**−25%**) | 1,019 k/s |

```mermaid
xychart-beta
  title "AMD EPYC Genoa, OpenSSL MB/s: native vs pool baseline"
  x-axis ["SHA-256 native", "SHA-256 intersect", "AES-GCM native", "AES-GCM intersect"]
  y-axis "MB/s" 0 --> 10500
  bar [1460, 476, 10155, 4247]
```

**Reading it:** the baseline costs nothing on the older CPU and only hurts **crypto-heavy** code on
the newer one (SHA-NI and VAES gone). Memory copies and general code are unaffected (differences
are shared-vCPU noise). Even masked, the AMD still does AES-GCM 1.6× faster than the Intel. Rule of
thumb: mix vendors in one pool only when the workloads are not crypto-bound, or keep one pool per
CPU class (ngd's default behaviour above).

---

## 4. The microVM path (Firecracker)

Firecracker does **not** use CRIU: it snapshots the whole microVM (guest RAM, vCPU registers,
devices) from outside, and its **CPU templates** present the same CPU model to the guest on every
host. That makes it the stronger fix for CPU portability: the guest never sees SHA-NI on any host,
so nothing has to be masked inside the app.

**Not testable on Hetzner Cloud:** neither VM exposes `/dev/kvm` (no `vmx`/`svm` flag; Hetzner Cloud
does not offer nested virtualization). It needs a Hetzner **dedicated** (Robot) server or any
other bare-metal host. The Firecracker driver in this repo is still tested only against a fake
Firecracker API.

---

## Reproduce

```bash
HCLOUD_TOKEN=... bench/hetzner/run.sh      # creates 2 VMs, runs everything, deletes them
```

| Script | Measures |
|---|---|
| [`bench/hetzner/bench.sh`](../bench/hetzner/bench.sh) | full vs `--track-mem` incremental dumps for one runtime and size |
| [`bench/hetzner/xcpu.sh`](../bench/hetzner/xcpu.sh) | CPU info; start / dump / restore one probe workload in a given mode |
| [`bench/hetzner/speed.sh`](../bench/hetzner/speed.sh) | native vs intersect vs baseline throughput |
| [`bench/hetzner/run.sh`](../bench/hetzner/run.sh) | provisioning, the whole matrix, teardown |

Notes: CRIU cannot dump io_uring, so the VMs run with `kernel.io_uring_disabled=2` (ngd itself
blocks io_uring per workload with seccomp). Shared vCPUs make single runs noisy; medians of five
are shown and the raw values are in the logs.
