#!/bin/sh
# ngd single-command installer for Ubuntu 22.04 / 24.04 hosts (Hetzner, OVH, any bare VM).
#
#   curl -sSL https://<your-host>/install.sh | sudo sh -s -- \
#        --source https://<your-host>/ngd.tar.gz --role node \
#        --node-id node-1 --index 1 --addr 10.0.0.11 \
#        --peers node-2=2@10.0.0.12,node-3=3@10.0.0.13 \
#        --router http://10.0.0.5:7300,http://10.0.0.6:7300,http://10.0.0.7:7300 \
#        --cluster-token "$NGD_CLUSTER_TOKEN"
#        [--egress routed|floating:<vip>=<ip>,...] [--vip-nexthop <provider router for VIPs>]
#
#   ... | sudo sh -s -- --source <dir|tar.gz url> --role router \
#        --router-id router-1 \
#        --routers router-1=http://10.0.0.5:7300,router-2=http://10.0.0.6:7300,router-3=http://10.0.0.7:7300 \
#        --gateways node-1=http://10.0.0.11:7400,node-2=http://10.0.0.12:7400 \
#        --cluster-token "$NGD_CLUSTER_TOKEN" \
#        --floating-ip 'hetzner:{"floatingIps":{"10.99.0.2":123},"servers":{"node-1":1001}}'
#
# Router HA: run 3 (or 5) routers with the same --routers list and their own --router-id; they
# elect a leader by majority vote and replicate their state. Give nodes every router in --router.
# One router (no --routers) also works, without HA. Upgrading a single router to HA: re-run it with
# --routers ... --adopt-db --force-config (its state becomes the cluster's), and install the new routers with --join.
#
# Idempotent: re-running upgrades the code and helpers and keeps existing /etc/ngd/*.env unless
# --force-config. --no-systemd skips unit installation/start (containers, image builds, CI).
# --cluster-token (same secret on the router and every node, e.g. `openssl rand -hex 32`) is
# required: every control API checks it.
set -eu

ROLE=node SOURCE= NODE_ID= INDEX= ADDR= PEERS= ROUTER=http://127.0.0.1:7300 EGRESS=routed
VIP_NEXTHOP= GATEWAYS= ROUTER_ID=router-1 ROUTERS= ROUTER_FLAGS= FLOATING_IP= TOKEN= NO_TOKEN=0 SNAPSHOTS=/var/lib/ngd/snapshots SYSTEMD=1 FORCE_CONFIG=0 SKIP_DEPS=0
NODE_VERSION=${NGD_NODE_VERSION:-24.11.1}
PREFIX=/opt/ngd

die() { echo "ngd-install: error: $*" >&2; exit 1; }
say() { echo "ngd-install: $*"; }
usage() { sed -n '2,27p' "$0" 2>/dev/null || true; exit "${1:-0}"; }

while [ $# -gt 0 ]; do
  case "$1" in
    --role) ROLE=$2; shift ;;
    --source) SOURCE=$2; shift ;;
    --node-id) NODE_ID=$2; shift ;;
    --index) INDEX=$2; shift ;;
    --addr) ADDR=$2; shift ;;
    --peers) PEERS=$2; shift ;;
    --router) ROUTER=$2; shift ;;
    --egress) EGRESS=$2; shift ;;
    --vip-nexthop) VIP_NEXTHOP=$2; shift ;;
    --gateways) GATEWAYS=$2; shift ;;
    --router-id) ROUTER_ID=$2; shift ;;
    --routers) ROUTERS=$2; shift ;;
    --adopt-db) ROUTER_FLAGS="$ROUTER_FLAGS --adopt-db" ;;
    --join) ROUTER_FLAGS="$ROUTER_FLAGS --join" ;;
    --floating-ip) FLOATING_IP=$2; shift ;;
    --cluster-token) TOKEN=$2; shift ;;
    --insecure-no-token) NO_TOKEN=1 ;;
    --snapshots) SNAPSHOTS=$2; shift ;;
    --no-systemd) SYSTEMD=0 ;;
    --force-config) FORCE_CONFIG=1 ;;
    --skip-deps) SKIP_DEPS=1 ;;
    -h|--help) usage 0 ;;
    *) die "unknown option $1 (see --help)" ;;
  esac
  shift
done

[ "$(id -u)" = 0 ] || die "run as root (sudo)"
[ -r /etc/os-release ] && . /etc/os-release
[ "${ID:-}" = ubuntu ] || die "Ubuntu required (found ${ID:-unknown})"
case "${VERSION_ID:-}" in 22.04|24.04) ;; *) say "warning: untested Ubuntu ${VERSION_ID:-?}" ;; esac
case "$ROLE" in node|router|all) ;; *) die "--role must be node, router or all" ;; esac
echo "$ROUTER_ID" | grep -Eq '^[a-z0-9-]{1,63}$' || die "--router-id must be lowercase letters, digits and dashes"
if [ -n "$ROUTERS" ]; then
  case ",$ROUTERS," in *",$ROUTER_ID=http"*) ;; *) die "--routers must include this router (--router-id $ROUTER_ID=http://...)" ;; esac
fi
[ -n "$SOURCE" ] || die "--source <dir | .tar.gz URL> is required"
if [ -n "$TOKEN" ]; then
  echo "$TOKEN" | grep -Eq '^[A-Za-z0-9._~+/=-]{24,}$' || die "--cluster-token must be at least 24 characters of [A-Za-z0-9._~+/=-] (e.g. openssl rand -hex 32)"
elif [ "$NO_TOKEN" = 0 ] && ! { [ -f /etc/ngd/node.env ] || [ -f /etc/ngd/router.env ]; } ; then
  die "--cluster-token <secret> is required (the same on the router and every node; e.g. openssl rand -hex 32). Without it anyone who reaches the control ports can run commands as root; --insecure-no-token only for an isolated lab"
fi
if [ "$ROLE" != router ]; then
  [ -n "$NODE_ID" ] && [ -n "$INDEX" ] || die "--node-id and --index are required for --role $ROLE"
  echo "$NODE_ID" | grep -Eq '^[a-z0-9-]+$' || die "bad --node-id $NODE_ID"
  echo "$INDEX" | grep -Eq '^[0-9]+$' && [ "$INDEX" -ge 1 ] && [ "$INDEX" -le 250 ] || die "--index must be 1..250"
fi
case "$(uname -m)" in x86_64) ARCH=x64 ;; aarch64) ARCH=arm64 ;; *) die "unsupported arch $(uname -m)" ;; esac

# ── 1. OS packages ────────────────────────────────────────────────────────────────────────────
if [ "$SKIP_DEPS" = 0 ]; then
  say "installing packages"
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -q
  apt-get install -y -q --no-install-recommends \
    iproute2 nftables wireguard-tools conntrackd conntrack \
    libnetfilter-queue1 libnetfilter-queue-dev libnfnetlink-dev gcc libc6-dev \
    ca-certificates curl xz-utils netbase procps util-linux tar zstd \
    >/dev/null
fi

# ── 2. Node.js (exact version, checksum-verified) ───────────────────────────────────────────────
if [ "$(node --version 2>/dev/null || true)" != "v$NODE_VERSION" ]; then
  say "installing Node.js v$NODE_VERSION ($ARCH)"
  T=$(mktemp -d)
  BASE=https://nodejs.org/dist/v$NODE_VERSION
  F=node-v$NODE_VERSION-linux-$ARCH.tar.xz
  curl -fsSL "$BASE/$F" -o "$T/$F"
  curl -fsSL "$BASE/SHASUMS256.txt" -o "$T/SHASUMS256.txt"
  (cd "$T" && grep " $F\$" SHASUMS256.txt | sha256sum -c - >/dev/null) || die "Node.js checksum mismatch"
  tar -xJf "$T/$F" -C /usr/local --strip-components=1 --exclude='*/CHANGELOG.md' --exclude='*/README.md' --exclude='*/LICENSE'
  rm -rf "$T"
fi

# ── 3. ngd code ─────────────────────────────────────────────────────────────────────────────────
say "installing ngd into $PREFIX"
STAGE=$(mktemp -d)
case "$SOURCE" in
  http://*|https://*) curl -fsSL "$SOURCE" | tar -xz -C "$STAGE" --strip-components=1 ;;
  *) [ -d "$SOURCE/packages" ] || die "$SOURCE is not an ngd checkout"; (cd "$SOURCE" && tar -cf - package.json package-lock.json packages) | tar -xf - -C "$STAGE" ;;
esac
[ -f "$STAGE/packages/linux/src/node-bin.ts" ] || die "source has no packages/linux/src/node-bin.ts"
rm -rf "$STAGE/packages/"*/test "$STAGE/packages/"*/itest "$STAGE/packages/"*/e2e "$STAGE/node_modules"
# Runtime dependencies (the @ngd/* workspace links + `ws`), exactly as pinned by the lockfile.
(cd "$STAGE" && npm ci --omit=dev --ignore-scripts --no-audit --no-fund --loglevel=error >/dev/null) || die "npm ci failed"
rm -rf "$PREFIX.new" && mv "$STAGE" "$PREFIX.new"
[ -d "$PREFIX" ] && rm -rf "$PREFIX.old" && mv "$PREFIX" "$PREFIX.old"
mv "$PREFIX.new" "$PREFIX" && rm -rf "$PREFIX.old"
chmod 755 "$PREFIX"

# ── 4. native helpers ───────────────────────────────────────────────────────────────────────────
if [ "$ROLE" != router ]; then
  say "building ngd-nfq and ngd-exec"
  gcc -O2 -Wall -Wextra -Werror -o /usr/local/bin/ngd-nfq "$PREFIX/packages/linux/native/ngd-nfq.c" -lnetfilter_queue -lnfnetlink
  gcc -O2 -Wall -Wextra -Werror -static -o /usr/local/bin/ngd-exec "$PREFIX/packages/linux/native/ngd-exec.c"
  install -m 0755 "$PREFIX/packages/linux/vm/ngd-init" /usr/local/lib/ngd-vm-init 2>/dev/null || true
  # CRIU with ngd's TCP send-queue fix (the agent refuses to start on a stock build).
  if [ "$SKIP_DEPS" = 0 ]; then
    say "building CRIU with the soccr fix (once, ~1 min)"
    sh "$PREFIX/packages/linux/native/build-criu.sh" "$(command -v criu || echo /usr/sbin/criu)" || die "CRIU build failed"
  fi

  # Kernel prerequisites (no-ops where built in; absent inside containers).
  mkdir -p /etc/modules-load.d /etc/sysctl.d
  printf 'nfnetlink_queue\nnf_conntrack\nnf_conntrack_netlink\nwireguard\nveth\n' > /etc/modules-load.d/ngd.conf
  for m in nfnetlink_queue nf_conntrack nf_conntrack_netlink wireguard veth; do modprobe "$m" 2>/dev/null || say "note: module $m not loaded (built in, or not available here)"; done
  printf 'net.ipv4.ip_forward = 1\n' > /etc/sysctl.d/90-ngd.conf
  sysctl -q -p /etc/sysctl.d/90-ngd.conf 2>/dev/null || say "note: could not apply sysctls now (container?)"
fi

# ── 5. configuration ────────────────────────────────────────────────────────────────────────────
mkdir -p /etc/ngd /var/lib/ngd/keys /var/lib/ngd/wk /var/lib/ngd/router "$SNAPSHOTS"
chmod 700 /var/lib/ngd/keys
write_env() { # file, content
  if [ -f "$1" ] && [ "$FORCE_CONFIG" = 0 ]; then say "keeping existing $1 (--force-config to overwrite)"; return; fi
  umask 077; printf '%s\n' "$2" > "$1"; umask 022
  say "wrote $1"
}
if [ "$ROLE" != router ]; then
  write_env /etc/ngd/node.env "NGD_NODE=$NODE_ID
NGD_INDEX=$INDEX
NGD_ADDR=${ADDR:-127.0.0.1}
NGD_PEERS=$PEERS
NGD_ROUTER=$ROUTER
NGD_EGRESS=$EGRESS
NGD_VIP_NEXTHOP=$VIP_NEXTHOP
NGD_KEYS=/var/lib/ngd/keys
NGD_RUN=/run/ngd
NGD_SNAPSHOTS=$SNAPSHOTS
NGD_CHECKPOINT=auto
NGD_HEARTBEAT_MS=1000
NGD_LOG_LEVEL=info
NGD_CLUSTER_TOKEN=$TOKEN
UV_USE_IO_URING=0"
fi
if [ "$ROLE" != node ]; then
  write_env /etc/ngd/router.env "NGD_ROUTER_ARGS=\"--host=0.0.0.0 --port=7300 --db=/var/lib/ngd/router/router.db --snapshots=$SNAPSHOTS${GATEWAYS:+ --gateways=$GATEWAYS} --heartbeat-timeout=4000 --id=$ROUTER_ID${ROUTERS:+ --routers=$ROUTERS}$ROUTER_FLAGS\"
NGD_FLOATING_IP='$FLOATING_IP'
NGD_CLUSTER_TOKEN=$TOKEN
# HCLOUD_TOKEN=...   (for --floating-ip hetzner:...)"
fi

# ── 6. services ─────────────────────────────────────────────────────────────────────────────────
mkdir -p /etc/systemd/system
NODE_BIN=/usr/local/bin/node
cat > /etc/systemd/system/ngd-node.service <<EOF
[Unit]
Description=ngd node (agent + gateway + data plane)
After=network-online.target
Wants=network-online.target

[Service]
EnvironmentFile=/etc/ngd/node.env
ExecStart=$NODE_BIN --disable-warning=ExperimentalWarning $PREFIX/packages/linux/src/node-bin.ts
# Workloads are children of the agent: stopping the agent stops (and self-fences) them, and the
# router fails them over to their standbys.
KillMode=control-group
Restart=always
RestartSec=1
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
EOF
cat > /etc/systemd/system/ngd-router.service <<EOF
[Unit]
Description=ngd router (control plane)
After=network-online.target
Wants=network-online.target

[Service]
EnvironmentFile=/etc/ngd/router.env
ExecStart=/bin/sh -c 'exec $NODE_BIN --disable-warning=ExperimentalWarning $PREFIX/packages/router/src/bin.ts \$NGD_ROUTER_ARGS \${NGD_FLOATING_IP:+--floating-ip=\$NGD_FLOATING_IP}'
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
EOF

if [ "$SYSTEMD" = 1 ] && [ -d /run/systemd/system ]; then
  systemctl daemon-reload
  [ "$ROLE" != router ] && systemctl enable --now ngd-node.service && systemctl restart ngd-node.service
  [ "$ROLE" != node ] && systemctl enable --now ngd-router.service && systemctl restart ngd-router.service
  say "services started: journalctl -u ngd-node -u ngd-router -f"
else
  say "systemd units written but not started (--no-systemd or no systemd)"
fi

# ── 7. self-check ───────────────────────────────────────────────────────────────────────────────
CRIU_V=$(criu --version 2>/dev/null | head -1); FC_V=$(firecracker --version 2>/dev/null | head -1)
say "node $(node --version), criu ${CRIU_V:-n/a}, firecracker ${FC_V:-not installed (optional, needs /dev/kvm)}"
[ -e /dev/kvm ] && say "/dev/kvm present: set NGD_FC_KERNEL / NGD_FC_ROOTFS to use the Firecracker driver" || true
say "done ($ROLE)"
