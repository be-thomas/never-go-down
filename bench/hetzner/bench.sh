#!/bin/bash
# Full vs incremental (soft-dirty) CRIU dumps of a live process. Usage: bench.sh <node|python> <MB>
set -u
kind=$1; mb=$2; R=/root/b/$kind-$mb; rm -rf $R; mkdir -p $R
if [ $kind = node ]; then
  cat > $R/app.js <<JS
const mb=$mb, bufs=[]; for(let i=0;i<mb;i++){const b=Buffer.alloc(1<<20); b.fill(i&255); bufs.push(b);}
const state={n:0}; setInterval(()=>{ for(let k=0;k<512;k++){ const b=bufs[(Math.random()*mb)|0]; b[((Math.random()*256)|0)*4096]^=1; } state.n++; }, 250);
JS
  UV_USE_IO_URING=0 setsid node $R/app.js </dev/null >/dev/null 2>&1 & pid=$!
else
  cat > $R/app.py <<PY
import random,time
mb=$mb; bufs=[bytearray([i&255])*(1<<20) for i in range(mb)]
while True:
    for _ in range(512):
        b=bufs[random.randrange(mb)]; o=random.randrange(256)*4096; b[o]^=1
    time.sleep(0.25)
PY
  setsid python3 $R/app.py </dev/null >/dev/null 2>&1 & pid=$!
fi
sleep 6
rss=$(awk '/VmRSS/{print int($2/1024)}' /proc/$pid/status)
ms(){ date +%s%N; }
dump(){ # dir extra...
  d=$1; shift; mkdir -p $d; t0=$(ms); criu dump -t $pid -D $d --leave-running -o d.log "$@" >/dev/null 2>&1 || { echo "FAIL $d"; tail -3 $d/d.log; }; t1=$(ms)
  echo $(( (t1-t0)/1000000 )) $(du -sk --apparent-size $d | cut -f1)
}
# A: full dumps, 1s apart (what the driver does today)
fa=(); for i in 1 2 3 4 5; do fa+=("$(dump $R/full$i)"); rm -rf $R/full$i; sleep 1; done
# B: incremental: first dump tracks memory, then each dump writes only pages dirtied since its parent
dump $R/inc0 --track-mem >/dev/null; ia=()
prev=inc0; for i in 1 2 3 4 5; do sleep 1; ia+=("$(dump $R/inc$i --track-mem --prev-images-dir ../$prev)"); prev=inc$i; done
kill -9 $pid
echo "RESULT kind=$kind mb=$mb rss=$rss full=[${fa[*]}] incremental=[${ia[*]}]"
