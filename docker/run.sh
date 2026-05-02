#!/usr/bin/env bash
# Start the full local stack (detached), then wait for the Phase 2.5 job to finish.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
COMPOSE=(docker compose -f docker/compose.yml)

echo "==> Starting Kafka, Postgres, and pipeline jobs (detached)…"
"${COMPOSE[@]}" up --build -d

echo "==> Waiting for phase25-poc to complete (Spark + Phase 2.5 can take several minutes)…"
if "${COMPOSE[@]}" wait phase25-poc 2>/dev/null; then
  echo "==> phase25-poc finished."
else
  echo "NOTE: 'docker compose wait' not available in this Compose version — tail logs manually:"
  echo "    ${COMPOSE[*]} logs -f phase25-poc"
fi

echo "==> Recent exit status:"
"${COMPOSE[@]}" ps -a --format 'table {{.Name}}\t{{.Status}}' | head -20

echo ""
echo "Postgres (host port 5433):  psql postgresql://epidemic:epidemic-pass-team09@127.0.0.1:5433/epidemic"
echo "Stop and remove data:        ${COMPOSE[*]} down -v"
