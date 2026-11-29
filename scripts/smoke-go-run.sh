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

go run ./cmd/paperstraw/... client \
  --server="$SERVER_URL" \
  --auth-seed "$AUTH_SEED" \
  --telemetry-port="$telemetry_port" \
  --port="$origin_port" >"$tmpdir/client.log" 2>&1 &
pids+=("$!")

wait_for_url() {
  local url="$1"
  local pid
  for _ in {1..60}; do
    if curl -fsS "$url" -o /dev/null 2>/dev/null; then
      return 0
    fi
    for pid in "${pids[@]}"; do
      if ! kill -0 "$pid" 2>/dev/null; then
        echo "smoke test process $pid exited early" >&2
        echo "--- server log ---" >&2
        cat "$tmpdir/server.log" >&2 || true
        echo "--- client log ---" >&2
        cat "$tmpdir/client.log" >&2 || true
        echo "--- python log ---" >&2
        cat "$tmpdir/python.log" >&2 || true
        return 1
      fi
    done
    sleep 1
  done
  echo "timed out waiting for $url" >&2
  echo "--- server log ---" >&2
  cat "$tmpdir/server.log" >&2 || true
  echo "--- client log ---" >&2
  cat "$tmpdir/client.log" >&2 || true
  echo "--- python log ---" >&2
  cat "$tmpdir/python.log" >&2 || true
  return 1
}

if ! wait_for_url "$SERVER_URL/"; then
  exit 1
fi

if ! curl -fsS "$SERVER_URL/" >/tmp/paperstraw-smoke-response.html; then
    echo "failed to fetch tunneled origin" >&2
    echo "--- server log ---" >&2
    cat "$tmpdir/server.log" >&2 || true
    echo "--- client log ---" >&2
    cat "$tmpdir/client.log" >&2 || true
    echo "--- python log ---" >&2
    cat "$tmpdir/python.log" >&2 || true
    exit 1
fi

if ! wait_for_url "http://127.0.0.1:$telemetry_port/"; then
  exit 1
fi

if ! curl -fsS "http://127.0.0.1:$telemetry_port/" >/tmp/paperstraw-smoke-telemetry.html; then
    echo "failed to fetch telemetry page" >&2
    echo "--- client log ---" >&2
    cat "$tmpdir/client.log" >&2 || true
    exit 1
fi

echo "smoke test passed: $SERVER_URL/ returned $(wc -c </tmp/paperstraw-smoke-response.html | tr -d ' ') bytes"
echo "telemetry page returned $(wc -c </tmp/paperstraw-smoke-telemetry.html | tr -d ' ') bytes"
echo "--- server log ---"
cat "$tmpdir/server.log"
echo "--- client log ---"
cat "$tmpdir/client.log"
echo "--- python log ---"
cat "$tmpdir/python.log"
