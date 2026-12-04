#!/bin/bash
# On-VM half of bench/hetzner/pool.ts: start, checkpoint and restore a CPU-sensitive workload.
#   pool-vm.sh info                     -> /proc/cpuinfo model and flags
#   pool-vm.sh start <python|node> <envfile>   start with KEY=VALUE lines of <envfile> (may be empty)
#   pool-vm.sh dump <kind>              criu dump (process is killed) -> /root/x/<kind>.tgz
#   pool-vm.sh restore <kind>           restore /root/x/<kind>.tgz, leave it running, report progress
#   pool-vm.sh speed <envfile>          OpenSSL SHA-256 / AES-256-GCM and NumPy speed under <envfile>
# The workloads use the code paths libraries pick once at start-up: OpenSSL (SHA-NI, AES-NI, VAES,
# AVX-512), glibc string functions, zlib, NumPy SIMD (AVX2 / AVX-512).
set -u
X=/root/x; mkdir -p $X
kind=${2:-}; D=$X/$kind
pidof_kind() { for p in $(pgrep -f 'app\.(js|py)'); do [ "$(readlink /proc/$p/cwd)" = "$D" ] && echo $p; done | head -1; }
case $1 in
info)
  grep -m1 'model name' /proc/cpuinfo; grep -m1 '^flags' /proc/cpuinfo ;;
start)
  pkill -9 -f 'app\.(js|py)'; rm -rf $D; mkdir -p $D
  mapfile -t env < <(grep -v '^$' "${3:-/dev/null}")
  if [ $kind = node ]; then
    cat > $D/app.js <<'JS'
const c = require('node:crypto'); const fs = require('node:fs');
let n = 0, h = 'seed';
const key = Buffer.alloc(32, 7), iv = Buffer.alloc(12, 9), msg = Buffer.alloc(65536, 1);
setInterval(() => {
  for (let i = 0; i < 2000; i++) h = c.createHash('sha256').update(h).digest('hex');
  const e = c.createCipheriv('aes-256-gcm', key, iv); const ct = Buffer.concat([e.update(msg), e.final()]); const tag = e.getAuthTag();
  const d = c.createDecipheriv('aes-256-gcm', key, iv); d.setAuthTag(tag);
  if (!Buffer.concat([d.update(ct), d.final()]).equals(msg)) throw new Error('AES-GCM round trip broken');
  n++; fs.writeFileSync('/root/x/node/cnt', `${n} ${h.slice(0, 12)}\n`);
}, 100);
JS
    cd $D && setsid -f env "${env[@]}" node app.js </dev/null >$D/out.log 2>&1
  else
    cat > $D/app.py <<'PY'
import hashlib, time, zlib
import numpy as np
n = 0; h = b'seed'; buf = bytearray(8 << 20)
a = np.arange(1 << 16, dtype=np.float64); b = np.arange(1 << 16, dtype=np.int32)[::-1].copy()
while True:
    for _ in range(2000): h = hashlib.sha256(h).digest()
    buf[n % len(buf)] ^= 1; zlib.crc32(buf)
    assert float(a.dot(a)) == float(sum(float(x) * x for x in range(1 << 16)))  # BLAS / SIMD
    assert int(np.sort(b)[100]) == 100 and int(np.count_nonzero(b > 5)) == (1 << 16) - 6
    n += 1
    open('/root/x/python/cnt', 'w').write(f'{n} {h.hex()[:12]}\n')
    time.sleep(0.1)
PY
    cd $D && setsid -f env "${env[@]}" python3 app.py </dev/null >$D/out.log 2>&1
  fi
  sleep 4; echo "started $(cat $D/cnt 2>/dev/null || echo 'no counter'): $(tail -2 $D/out.log | tr '\n' ' ')"
  ;;
dump)
  pid=$(pidof_kind); [ -n "$pid" ] || { echo "DUMP_FAILED no process"; exit 1; }
  rm -rf $D/img; mkdir -p $D/img
  t0=$(date +%s%N)
  criu dump -t $pid -D $D/img --shell-job -o dump.log || { echo "DUMP_FAILED"; tail -5 $D/img/dump.log; exit 1; }
  ms=$(( ($(date +%s%N)-t0)/1000000 ))
  tar czf $X/$kind.tgz -C $X $kind
  echo "dumped in ${ms}ms at $(cut -d' ' -f1 $D/cnt) image $(du -sk $D/img | cut -f1)KB tgz $(stat -c %s $X/$kind.tgz)B"
  ;;
restore)
  pkill -9 -f 'app\.(js|py)'; rm -rf $D; tar xzf $X/$kind.tgz -C $X
  before=$(cut -d' ' -f1 $D/cnt); dmesg -C 2>/dev/null
  t0=$(date +%s%N)
  if ! criu restore -D $D/img --shell-job -d -o restore.log; then
    echo "RESTORE_FAILED"; grep -E "Error|Warn" $D/img/restore.log | tail -8; exit 0; fi
  ms=$(( ($(date +%s%N)-t0)/1000000 ))
  sleep 4; after=$(cut -d' ' -f1 $D/cnt); pid=$(pidof_kind)
  if [ -n "$pid" ] && [ "$after" -gt "$before" ]; then
    echo "RUNNING restore ${ms}ms counter $before -> $after cnt=$(tr ' ' : < $D/cnt) masks=$(tr '\0' '\n' < /proc/$pid/environ | grep -cE '^(GLIBC_TUNABLES|OPENSSL_ia32cap|NPY_DISABLE_CPU_FEATURES)=')"
  else
    echo "DIED restore ${ms}ms counter $before -> $after $(dmesg | grep -iE 'trap|invalid opcode|segfault' | tail -1 | cut -c1-160) $(tail -1 $D/out.log | cut -c1-120)"
  fi
  ;;
speed)
  mapfile -t env < <(grep -v '^$' "${2:-/dev/null}")
  sha=$(env "${env[@]}" openssl speed -bytes 16384 -seconds 2 -evp sha256 2>/dev/null | awk '/^sha256/{print $NF}')
  aes=$(env "${env[@]}" openssl speed -bytes 16384 -seconds 2 -evp aes-256-gcm 2>/dev/null | awk '/^AES-256-GCM/{print $NF}')
  npy=$(env "${env[@]}" python3 -c '
import numpy as np, time
a = np.random.default_rng(1).random((512, 512)); b = np.random.default_rng(2).integers(0, 1 << 30, 1 << 22)
t = time.perf_counter(); [a @ a for _ in range(20)]; mm = time.perf_counter() - t
t = time.perf_counter(); [np.sort(b) for _ in range(5)]; so = time.perf_counter() - t
print(f"{mm*1000:.0f} {so*1000:.0f}")' 2>/dev/null)
  echo "sha256_16k=$sha aes256gcm_16k=$aes numpy_matmul_ms=${npy% *} numpy_sort_ms=${npy#* }"
  ;;
esac
