#!/usr/bin/env bash
# Phase 3/4 end-to-end tests against the full privileged cluster (docker-compose.cluster.yml).
# Everything privileged runs in containers; this script only drives docker and HTTP.
#   scripts/e2e.sh                  # fresh cluster, run, leave it up for inspection
#   scripts/e2e.sh --down           # ... and tear it down afterwards
#   NGD_E2E_PAUSE_MS=5000 scripts/e2e.sh   # shorter pause for quick iterations
#   NGD_E2E_FILES=packages/linux/e2e/connections.e2e.ts NGD_E2E_ONLY=sigkill,freeze scripts/e2e.sh
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(docker compose -f docker-compose.cluster.yml)

"${COMPOSE[@]}" down -v >/dev/null 2>&1 || true
# One build of the shared node image first: several services declare it, and parallel builds of
# one tag race on a fresh Docker host ("image ... already exists").
docker build -q -f docker/node.Dockerfile -t ngd-node:dev . >/dev/null
"${COMPOSE[@]}" up -d --wait

status=0
node --disable-warning=ExperimentalWarning --test --test-concurrency=1 --test-timeout=600000 ${NGD_E2E_FILES:-'packages/linux/e2e/*.e2e.ts'} || status=$?

# Why any test workload exited (lane.mjs writes this node-locally; it survives failovers).
for n in node-1 node-2 node-3 edge; do "${COMPOSE[@]}" exec -T "$n" cat /var/log/ngd-lanes.log 2>/dev/null | sed "s/^/lane-exit $n /" || true; done

if [[ "${1:-}" == "--down" ]]; then "${COMPOSE[@]}" down -v; fi
exit $status
