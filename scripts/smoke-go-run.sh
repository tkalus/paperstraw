#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
AUTH_SEED="1234"

tmpdir="$(mktemp -d)"
pids=()

free_port() {
  python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
}

server_port="$(free_port)"
origin_port="$(free_port)"
telemetry_port="$(free_port)"
SERVER_URL="http://127.0.0.1:$server_port"

cleanup() {
  set +e
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  rm -rf "$tmpdir"
}
trap cleanup EXIT INT TERM

cd "$ROOT_DIR"

python3 -m http.server -b 127.0.0.1 -d docs "$origin_port" >"$tmpdir/python.log" 2>&1 &
pids+=("$!")

go run ./cmd/paperstraw/... server \
  --listen="127.0.0.1:$server_port" \
  --public-url="$SERVER_URL" \
  --auth-seed="$AUTH_SEED" >"$tmpdir/server.log" 2>&1 &
pids+=("$!")

sleep 1

go run ./cmd/paperstraw/... client \
  --server="$SERVER_URL" \
  --auth-seed "$AUTH_SEED" \
  --telemetry-port="$telemetry_port" \
  --port="$origin_port" >"$tmpdir/client.log" 2>&1 &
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
curl -fsS "http://127.0.0.1:$telemetry_port/" >/tmp/paperstraw-smoke-telemetry.html

echo "smoke test passed: $SERVER_URL/ returned $(wc -c </tmp/paperstraw-smoke-response.html | tr -d ' ') bytes"
echo "telemetry page returned $(wc -c </tmp/paperstraw-smoke-telemetry.html | tr -d ' ') bytes"
echo "--- server log ---"
cat "$tmpdir/server.log"
echo "--- client log ---"
cat "$tmpdir/client.log"
echo "--- python log ---"
cat "$tmpdir/python.log"
