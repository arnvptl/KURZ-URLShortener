#!/usr/bin/env bash
# Wait until the stack answers 200 on /readyz (Redis + all 3 Postgres shards).
# Usage: scripts/wait-for-stack.sh        (BASE_URL / WAIT_TIMEOUT may be set)
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-180}"
URL="${BASE_URL%/}/readyz"
deadline=$((SECONDS + WAIT_TIMEOUT))

echo "waiting up to ${WAIT_TIMEOUT}s for ${URL}"
while true; do
  if body="$(curl -fsS --max-time 3 "$URL" 2>/dev/null)"; then
    echo "stack ready: ${body}"
    exit 0
  fi
  if ((SECONDS >= deadline)); then
    echo "stack did not become ready within ${WAIT_TIMEOUT}s: ${URL}" >&2
    echo "check container state with: docker compose ps" >&2
    exit 1
  fi
  sleep 2
done
