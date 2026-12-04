#!/usr/bin/env bash
# Phase 2 privileged integration tests. Everything privileged runs inside the ngd-dev
# containers (Docker Desktop's Linux VM or a Linux host) — never on the developer machine.
#   scripts/linux-itest.sh          # build, provision, test, leave the cluster running
#   scripts/linux-itest.sh --down   # ... and tear it down afterwards
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(docker compose -f docker-compose.dev.yml)

"${COMPOSE[@]}" up -d --build --wait node-1 node-2
"${COMPOSE[@]}" up -d remote
"${COMPOSE[@]}" exec -T node-1 cat /run/ngd/ready.json && echo
"${COMPOSE[@]}" exec -T node-2 cat /run/ngd/ready.json && echo

status=0
"${COMPOSE[@]}" exec -T -e NGD_NODE=node-1 -e NGD_PEER_INDEX=2 node-1 \
  node --disable-warning=ExperimentalWarning --test --test-concurrency=1 'packages/linux/itest/*.itest.ts' || status=$?

if [[ "${1:-}" == "--down" ]]; then "${COMPOSE[@]}" down -v; fi
exit $status
