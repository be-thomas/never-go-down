#!/bin/bash
# Reproduces docs/HETZNER-X86.md: creates one Intel (cx23) and one AMD (cpx22) Hetzner Cloud VM,
# runs every probe, copies the raw logs to ./out, then deletes the VMs and the SSH key.
#
#   HCLOUD_TOKEN=... bench/hetzner/run.sh        (about 25 minutes, a few cents of server time)
#
# The token is read from the environment only; nothing is written to disk except a throwaway
# SSH key in a temp directory.
set -euo pipefail
: "${HCLOUD_TOKEN:?set HCLOUD_TOKEN}"
HERE=$(cd "$(dirname "$0")" && pwd); OUT=${OUT:-$HERE/out}; mkdir -p "$OUT"
LOC=${LOC:-nbg1}; T=$(mktemp -d); trap 'cleanup' EXIT
API=https://api.hetzner.cloud/v1; AUTH="Authorization: Bearer $HCLOUD_TOKEN"
api() { curl -sf -H "$AUTH" -H 'Content-Type: application/json' "$@"; }
SSH=(-i "$T/id" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=10)
declare -A IP ID

cleanup() {
  for h in "${!ID[@]}"; do api -X DELETE "$API/servers/${ID[$h]}" >/dev/null || true; done
  [ -n "${KID:-}" ] && api -X DELETE "$API/ssh_keys/$KID" >/dev/null || true
  rm -rf "$T"
}
on() { local h=$1; shift; ssh "${SSH[@]}" root@"${IP[$h]}" "$@"; }

ssh-keygen -q -t ed25519 -N '' -f "$T/id" -C ngd-bench
KID=$(api -d "{\"name\":\"ngd-bench-$$\",\"public_key\":\"$(cat "$T/id.pub")\"}" $API/ssh_keys | python3 -c 'import json,sys;print(json.load(sys.stdin)["ssh_key"]["id"])')
for spec in intel:cx23 amd:cpx22; do
  h=${spec%%:*}; type=${spec#*:}
  body=$(python3 -c 'import json,sys;print(json.dumps({"name":"ngd-bench-"+sys.argv[1],"server_type":sys.argv[2],"location":sys.argv[3],"image":"ubuntu-24.04","ssh_keys":[int(sys.argv[4])],"user_data":open(sys.argv[5]).read()}))' "$h" "$type" "$LOC" "$KID" "$HERE/cloud-init.yml")
  read -r ID[$h] IP[$h] < <(api -d "$body" $API/servers | python3 -c 'import json,sys;s=json.load(sys.stdin)["server"];print(s["id"],s["public_net"]["ipv4"]["ip"])')
done
for h in intel amd; do
  until on $h test -f /root/ready 2>/dev/null; do sleep 10; done
  scp -q "${SSH[@]}" "$HERE"/{bench,xcpu,speed}.sh root@"${IP[$h]}":/root/
  on $h 'sysctl -qw kernel.io_uring_disabled=2; chmod +x /root/*.sh; /root/xcpu.sh info' > "$OUT/info-$h.log"
done

# 1. Full vs incremental dumps, both vendors at once (separate machines).
for h in intel amd; do
  on $h 'for k in python node; do for m in 80 250 500; do /root/bench.sh $k $m | grep RESULT; done; done' > "$OUT/bench-$h.log" &
done; wait
# 2. What the portable baselines cost.
for h in intel amd; do on $h 'bash /root/speed.sh' > "$OUT/speed-$h.log"; done
# 3. Cross-CPU restore matrix: dump on one vendor, restore on the other.
for rep in 1 2 3; do for kind in python node; do for mode in native baseline intersect; do
  for pair in intel:intel amd:amd intel:amd amd:intel; do
    src=${pair%%:*}; dst=${pair#*:}
    d=$(on $src "/root/xcpu.sh start $kind $mode >/dev/null; /root/xcpu.sh dump $kind")
    [ $src = $dst ] || { scp -q "${SSH[@]}" root@"${IP[$src]}":/root/x/$kind.tgz "$T/x.tgz"; scp -q "${SSH[@]}" "$T/x.tgz" root@"${IP[$dst]}":/root/x/$kind.tgz; }
    r=$(on $dst "/root/xcpu.sh restore $kind default")
    echo "ROW rep=$rep kind=$kind mode=$mode $src->$dst $(echo "$d" | grep -o 'in [0-9]*ms') | $(echo "$r" | head -1)"
  done; done; done; done | tee "$OUT/xcpu-matrix.log"
echo "results in $OUT"
