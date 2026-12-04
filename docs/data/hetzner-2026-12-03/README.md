# Raw data: Hetzner Cloud x86, 2026-12-03

Source of every number in [../../HETZNER-X86.md](../../HETZNER-X86.md). Produced by the scripts in
[`bench/hetzner/`](../../../bench/hetzner/).

| File | Content |
|---|---|
| `info.log` | CPU model, ISA highlights, `/dev/kvm`, kernel, CRIU version (Intel first, then AMD); `nproc`; memory |
| `cpuinfo-intel.txt`, `cpuinfo-amd.txt` | `/proc/cpuinfo` model name and flag lines, verbatim |
| `bench-intel.log`, `bench-amd.log` | `bench.sh`: `full=[ms KB ms KB …]` five full dumps, `incremental=[…]` five `--track-mem` dumps (KB = apparent size of the image directory) |
| `speed.log` | `speed.sh`: `sha`/`aes` = OpenSSL `speed` in 1000s of bytes/s, `cpy` = MB/s, `nsha` = Node.js hashes/s; native, baseline (no AVX-512, no SHA-NI), intersect (common features only) |
| `xcpu-matrix.log` | first cross-CPU pass: every direction including same-CPU controls; `default:` = `criu restore` with default `--cpu-cap`, `cpucap=none:` retried only on failure; `dmesg` lines of the crash |
| `xcpu-repeat.log` | three more passes of the cross-vendor cells; `cnt=<counter>:<hash prefix>` is checked against a local recomputation of the hash chain |
| `net.log` | VM-to-VM round-trip time and SSH-encrypted throughput in `nbg1` |
