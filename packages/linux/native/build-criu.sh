#!/bin/sh
# Build CRIU 4.3 from pinned source with ngd's soccr fix (criu-soccr-acked-sndq-head.patch) and
# install it (replacing any packaged criu). Used by docker/node.Dockerfile and scripts/install.sh.
# Idempotent: does nothing when the installed criu already has the fix. Needs only Ubuntu's own
# archive (no PPA) plus github.com for the source tarball (SHA-256 pinned).
#
# Why: a TCP checkpoint fails with "recv failed (N, want M)" whenever the peer has ACKed into the
# middle of the socket's first send buffer (the kernel does not trim a single-segment buffer on a
# partial ACK). That is routine right after a restore, and under ngd's output commit it can stall
# every later checkpoint of the workload.
set -eu
V=4.3
SHA=155d8853eec901a8a93cd6aaa5db1fa4a2106dc65ea4314e525fdaff322e52e8
DEST=${1:-/usr/sbin/criu}
HERE=$(cd "$(dirname "$0")" && pwd)
MARK='acknowledged bytes at its head'
if [ -x "$DEST" ] && grep -q "$MARK" "$DEST" 2>/dev/null; then echo "criu at $DEST already has the soccr fix"; exit 0; fi
export DEBIAN_FRONTEND=noninteractive
apt-get install -y -q --no-install-recommends \
  build-essential pkg-config curl ca-certificates patch python3 python3-protobuf \
  libprotobuf-dev libprotobuf-c-dev protobuf-c-compiler protobuf-compiler \
  libnl-3-dev libnet1-dev libcap-dev libaio-dev libbsd-dev libgnutls28-dev libnftables-dev \
  liblz4-dev uuid-dev iproute2 iptables >/dev/null
T=$(mktemp -d)
curl -fsSL -o "$T/criu.tgz" "https://github.com/checkpoint-restore/criu/archive/refs/tags/v$V.tar.gz"
echo "$SHA  $T/criu.tgz" | sha256sum -c - >/dev/null
tar xzf "$T/criu.tgz" -C "$T"
(cd "$T/criu-$V" && patch -p1 -s < "$HERE/criu-soccr-acked-sndq-head.patch" && make -j"$(nproc)" criu >/dev/null 2>&1)
install -m 755 "$T/criu-$V/criu/criu" "$DEST"
rm -rf "$T"
grep -q "$MARK" "$DEST" && echo "installed patched criu $V at $DEST"
