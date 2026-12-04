#!/bin/bash
# What the portable baseline costs: same work, native vs masked features.
M="GLIBC_TUNABLES=glibc.cpu.hwcaps=-AVX512F,-AVX512BW,-AVX512CD,-AVX512DQ,-AVX512VL,-AVX512_VNNI,-AVX512_BF16 OPENSSL_ia32cap=~0x0:~0x$(printf '%x' $(( (1<<29)|(1<<16)|(1<<17)|(1<<21)|(1<<28)|(1<<30)|(1<<31) )))"
sha(){ env $1 openssl speed -seconds 2 -bytes 1024 -evp sha256 2>/dev/null | awk '/^sha256/{print $NF}'; }
aes(){ env $1 openssl speed -seconds 2 -bytes 16384 -evp aes-256-gcm 2>/dev/null | awk '/^AES-256-GCM/{print $NF}'; }
cpy(){ env $1 python3 -c '
import time; a=bytearray(64<<20); t=time.perf_counter(); n=0
while time.perf_counter()-t<2: b=bytes(a); n+=1
print(round(n*64/(time.perf_counter()-t)))'; }
nsha(){ env $1 node -e '
const {createHash}=require("crypto");let h="x",n=0,t=performance.now();while(performance.now()-t<2000){for(let i=0;i<1000;i++)h=createHash("sha256").update(h).digest("hex");n+=1000}
console.log(Math.round(n/((performance.now()-t)/1000)))'; }
I="GLIBC_TUNABLES=glibc.cpu.hwcaps=-AVX512_VNNI,-AVX512_BF16 OPENSSL_ia32cap=~0x0:~0xf0020000000"
for t in sha aes cpy nsha; do echo "SPEED $t native=$($t X=1) baseline=$($t "$M") intersect=$($t "$I")"; done
