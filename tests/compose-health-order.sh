#!/usr/bin/env bash
set -euo pipefail
scratch=$(mktemp -d)
project="flux-order-$(basename "$scratch" | tr -cd 'a-z0-9')-$$"
cli=(docker compose)
if [[ -n "${COMPOSE_BINARY:-}" ]]; then cli=("$COMPOSE_BINARY"); fi
compose=("${cli[@]}" -p "$project" -f "$scratch/compose.yml")
cleanup() {
  local rc=$?
  if ! "${compose[@]}" down --remove-orphans >/dev/null; then echo "Compose cleanup failed" >&2; ((rc)) || rc=1; fi
  if ! rm -rf -- "$scratch"; then echo "Temporary directory cleanup failed" >&2; ((rc)) || rc=1; fi
  exit "$rc"
}
trap cleanup EXIT
cat > "$scratch/compose.yml" <<'YAML'
services:
  db:
    image: ${FC_ORDER_IMAGE:-alpine:3.20}
    command: ["sleep", "60"]
  backend:
    image: ${FC_ORDER_IMAGE:-alpine:3.20}
    command: ["sh", "-c", "sleep 3 && touch /tmp/ready && sleep 60"]
    depends_on: [db]
    healthcheck:
      test: ["CMD", "test", "-f", "/tmp/ready"]
      interval: 1s
      timeout: 1s
      retries: 15
  frontend:
    image: ${FC_ORDER_IMAGE:-alpine:3.20}
    command: ["sleep", "60"]
    depends_on:
      backend:
        condition: service_healthy
YAML
"${compose[@]}" up -d --pull never db
original=$("${compose[@]}" ps -q db)
"${compose[@]}" up -d --no-deps --no-build --pull never --force-recreate backend frontend
[[ "$original" == "$("${compose[@]}" ps -q db)" ]]
backend=$("${compose[@]}" ps -q backend)
health=$(docker inspect -f '{{json .State.Health.Log}}' "$backend")
started=$(docker inspect -f '{{.State.StartedAt}}' "$("${compose[@]}" ps -q frontend)")
"${PYTHON:-python3}" - "$health" "$started" <<'PY'
from datetime import datetime
import json, re, sys
def stamp(v):
    parts = re.fullmatch(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)", v)
    if parts is None:
        raise ValueError("invalid RFC3339 timestamp")
    seconds, fraction, zone = parts.groups()
    instant = datetime.fromisoformat(seconds + ("+00:00" if zone == "Z" else zone))
    return instant, int((fraction or "").ljust(9, "0"))
first = next(record["End"] for record in json.loads(sys.argv[1]) if record["ExitCode"] == 0)
if stamp(first) > stamp(sys.argv[2]):
    raise SystemExit("frontend started before backend health")
print("PASS unchanged database ID; first backend health", first, "frontend started", sys.argv[2])
PY
"${cli[@]}" version
