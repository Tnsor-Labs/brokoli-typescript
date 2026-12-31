#!/usr/bin/env bash
# test-server.sh <brokoli binary>: starts a server with an empty database and runs
# the integration tests against it. BROKOLI_SERVER (with a port) and BROKOLI_TOKEN
# say where it listens and with which key. A skipped test is a failure.
set -euo pipefail
binary=$(realpath "$1")
data=$(mktemp -d)
(cd "$data" && exec "$binary" serve --port "${BROKOLI_SERVER##*:}" --db "$data/brokoli.db" --api-key "$BROKOLI_TOKEN" >"$data/log" 2>&1) &
server=$!
trap 'kill "$server" 2>/dev/null || true; rm -rf "$data"' EXIT
up=
for _ in $(seq 100); do
  if curl -sf "$BROKOLI_SERVER/health" >/dev/null; then up=1; break; fi
  kill -0 "$server" 2>/dev/null || break
  sleep 0.2
done
[ -n "$up" ] || { echo "The server did not start:"; tail -n 50 "$data/log"; exit 1; }
if ! bun test tests/integration 2>&1 | tee "$data/result"; then tail -n 50 "$data/log"; exit 1; fi
if grep -qE '^ *[1-9][0-9]* skip' "$data/result"; then echo "Some tests were skipped."; exit 1; fi
