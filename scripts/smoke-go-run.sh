#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVER_URL="http://localhost:3000"
AUTH_SEED="1234"

tmpdir="$(mktemp -d)"
pids=()

kill_stale() {
  set +e
  for port in 3000 4040 8000; do
    listener_pid="$(lsof -tiTCP:$port -sTCP:LISTEN 2>/dev/null || true)"
    if [[ -n "$listener_pid" ]]; then
      kill $listener_pid 2>/dev/null || true
    fi
  done
  client_pids="$(pgrep -f 'paperstraw client --server=http://localhost:3000' 2>/dev/null || true)"
  if [[ -n "$client_pids" ]]; then
    kill $client_pids 2>/dev/null || true
  fi
  set -e
}

cleanup() {
  set +e
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  kill_stale
  rm -rf "$tmpdir"
}
trap cleanup EXIT INT TERM

cd "$ROOT_DIR"
kill_stale

python3 -m http.server -b 127.0.0.1 -d docs 8000 >"$tmpdir/python.log" 2>&1 &
pids+=("$!")

go run ./cmd/paperstraw/... server \
  --public-url="$SERVER_URL" \
  --auth-seed="$AUTH_SEED" >"$tmpdir/server.log" 2>&1 &
pids+=("$!")

sleep 1

go run ./cmd/paperstraw/... client \
  --server="$SERVER_URL" \
  --auth-seed "$AUTH_SEED" \
  --telemetry-port=4040 \
  --port=8000 >"$tmpdir/client.log" 2>&1 &
pids+=("$!")

sleep 2

for pid in "${pids[@]}"; do
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "smoke test process $pid exited early" >&2
    echo "--- server log ---" >&2
    cat "$tmpdir/server.log" >&2 || true
    echo "--- client log ---" >&2
    cat "$tmpdir/client.log" >&2 || true
    echo "--- python log ---" >&2
    cat "$tmpdir/python.log" >&2 || true
    exit 1
  fi
done

curl -fsS "$SERVER_URL/" >/tmp/paperstraw-smoke-response.html
curl -fsS "http://127.0.0.1:4040/" >/tmp/paperstraw-smoke-telemetry.html

echo "smoke test passed: $SERVER_URL/ returned $(wc -c </tmp/paperstraw-smoke-response.html | tr -d ' ') bytes"
echo "telemetry page returned $(wc -c </tmp/paperstraw-smoke-telemetry.html | tr -d ' ') bytes"
echo "--- server log ---"
cat "$tmpdir/server.log"
echo "--- client log ---"
cat "$tmpdir/client.log"
echo "--- python log ---"
cat "$tmpdir/python.log"
