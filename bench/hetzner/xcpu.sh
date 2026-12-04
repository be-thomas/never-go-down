#!/bin/bash
# Cross-CPU CRIU restore probe. Workloads hash in a loop (OpenSSL picks SHA-NI/AVX code paths once at
# start-up and caches them), so a restore onto a CPU missing those features shows up as SIGILL.
#   xcpu.sh info
#   xcpu.sh start <node|python> [baseline]   baseline: hide AVX-512 + SHA-NI from glibc/OpenSSL
#   xcpu.sh dump  <kind>                     -> /root/x/<kind>.tgz (process is killed)
#   xcpu.sh restore <kind> [cpucap]          from /root/x/<kind>.tgz, cpucap default|none
set -u
X=/root/x; mkdir -p $X
kind=${2:-}; D=$X/$kind
case $1 in
info)
  echo "cpu=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs)"
  echo "vendor=$(grep -m1 vendor_id /proc/cpuinfo | cut -d: -f2 | xargs)"
  f=$(grep -m1 '^flags' /proc/cpuinfo)
  for k in avx2 avx512f avx512bw avx512vl avx512_vnni avx512_bf16 sha_ni vaes vpclmulqdq gfni xsaves pku amx_tile vmx svm; do
    [[ " $f " == *" $k "* ]] && echo -n "$k " ; done; echo
  echo "kvm=$([ -e /dev/kvm ] && echo yes || echo no) kernel=$(uname -r) criu=$(criu --version | head -1)"
  ;;
start)
  rm -rf $D; mkdir -p $D
  env=()
  if [ "${3:-}" = baseline ]; then
    # x86-64-v3-ish: no AVX-512, no SHA-NI. glibc via tunables, OpenSSL via OPENSSL_ia32cap
    # (~0x...: clear bits; word2 bit 29 = SHA, bits 16/17/30/31 = AVX512F/DQ/BW/VL).
    env=(GLIBC_TUNABLES=glibc.cpu.hwcaps=-AVX512F,-AVX512BW,-AVX512CD,-AVX512DQ,-AVX512VL,-AVX512_VNNI,-AVX512_BF16
         "OPENSSL_ia32cap=~0x0:~0x$(printf '%x' $(( (1<<29)|(1<<16)|(1<<17)|(1<<21)|(1<<28)|(1<<30)|(1<<31) )))")
  fi
  [ "${3:-}" = intersect ] && env=(GLIBC_TUNABLES=glibc.cpu.hwcaps=-AVX512_VNNI,-AVX512_BF16
         OPENSSL_ia32cap=~0x0:~0xf0020000000)
  if [ $kind = node ]; then
    cat > $D/app.js <<'JS'
const { createHash } = require('node:crypto'); const fs = require('node:fs');
let n = 0, h = 'seed';
setInterval(() => { for (let i = 0; i < 2000; i++) h = createHash('sha256').update(h).digest('hex'); n++; fs.writeFileSync('/root/x/node/cnt', `${n} ${h.slice(0, 12)} ${process.pid}\n`); }, 100);
JS
    (cd $D && env "${env[@]}" setsid node app.js </dev/null >$D/out.log 2>&1 &)
  else
    cat > $D/app.py <<'PY'
import hashlib, time, zlib
n = 0; h = b'seed'; buf = bytearray(8 << 20)
while True:
    for _ in range(2000): h = hashlib.sha256(h).digest()
    buf[n % len(buf)] ^= 1; zlib.crc32(buf)          # memcpy/crc paths: glibc + zlib ifuncs
    n += 1
    open('/root/x/python/cnt', 'w').write(f'{n} {h.hex()[:12]}\n')
    time.sleep(0.1)
PY
    (cd $D && env "${env[@]}" setsid python3 app.py </dev/null >$D/out.log 2>&1 &)
  fi
  sleep 3; cat $D/cnt
  ;;
dump)
  pid=$(for p in $(pgrep -f 'app\.(js|py)'); do [ "$(readlink /proc/$p/cwd)" = "$D" ] && echo $p; done | head -1)
  rm -rf $D/img; mkdir -p $D/img
  t0=$(date +%s%N); criu dump -t $pid -D $D/img --shell-job -o dump.log && echo "dumped pid=$pid in $(( ($(date +%s%N)-t0)/1000000 ))ms" || { tail -5 $D/img/dump.log; exit 1; }
  echo "last=$(cat $D/cnt)"
  tar czf $X/$kind.tgz -C $X $kind && ls -la $X/$kind.tgz | awk '{print "tgz", $5}'
  ;;
restore)
  cap=${3:-default}; rm -rf $D; tar xzf $X/$kind.tgz -C $X
  before=$(cut -d' ' -f1 $D/cnt)
  opts=(); [ $cap = none ] && opts=(--cpu-cap=none)
  if ! criu restore -D $D/img --shell-job -d -o restore.log "${opts[@]}"; then
    echo "RESTORE_FAILED cap=$cap"; grep -iE 'error|cpu|xsave|feature' $D/img/restore.log | tail -6; exit 0; fi
  sleep 4; after=$(cut -d' ' -f1 $D/cnt)
  pid=$(for p in $(pgrep -f 'app\.(js|py)'); do [ "$(readlink /proc/$p/cwd)" = "$D" ] && echo $p; done | head -1)
  if [ -n "$pid" ] && [ "$after" -gt "$before" ]; then echo "RUNNING cap=$cap counter $before -> $after cnt=$(cut -d" " -f1,2 $D/cnt | tr " " :)"
  else echo "DIED cap=$cap counter $before -> $after"; dmesg | grep -iE 'trap|invalid opcode|segfault' | tail -3; fi
  pkill -9 -f 'app\.(js|py)' || true
  ;;
esac
