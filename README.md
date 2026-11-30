# paperstraw

`paperstraw` is a tiny, self-hosted HTTP tunnel for temporarily exposing local development services to inbound traffic.

It forwards public HTTP traffic from a server you control to one local HTTP origin behind a client:

```text
Public user
  -> https://paperstraw.example.com/*
  -> paperstraw server
  -> WebSocket backhaul
  -> paperstraw client
  -> http://127.0.0.1:3000/*
```

The MVP is intentionally narrow:

* One public server endpoint.
* One exact public host.
* One active tunnel at a time.
* One local HTTP origin behind the client.
* WebSocket-only backhaul.
* Shared-seed bootstrap authentication.
* Short-lived server-issued WebSocket session tokens.
* Buffered HTTP request and response bodies.
* Native gRPC streaming over HTTP/2.

The reserved control prefix is `/_paperstraw/*`. GET and HEAD requests to
`/healthz` and `/readyz` are also reserved, as is the gRPC AWS ALB health-check
method `/AWS.ALB/healthcheck`. Other traffic is forwarded to the connected client.
Health checks bypass host validation: `/healthz` reports that the server is up,
while `/readyz` returns 200 only when a client is connected (otherwise 503).
Use liveness rather than readiness for ECS task health: a disconnected client
does not mean the server needs replacing.

## gRPC

For direct local development, run the server with an `http://` public URL and
the client with an `http://` gRPC origin. Both gRPC-facing connections use
cleartext HTTP/2 (h2c):

```bash
./paperstraw server --listen :8080 --public-url http://localhost:8080 --auth-seed file:./seed.txt
./paperstraw client --server http://localhost:8080 --upstream-url http://127.0.0.1:50051 --auth-seed file:./seed.txt
grpcurl -plaintext localhost:8080 list
```

Direct h2c provides no transport encryption. Use it only on a trusted network,
or put a TLS-terminating reverse proxy in front of Paperstraw.

The `list` command requires the origin to expose gRPC server reflection.
Otherwise, provide `grpcurl` with the service's protobuf definitions.

For a TLS origin, set `--upstream-url` to an `https://` URL whose certificate
is trusted by the client's system CA store and matches the origin hostname.
Paperstraw verifies the certificate and requires HTTP/2. The client still
connects to the same fixed origin for HTTP and gRPC.

```bash
./paperstraw client \
  --server https://paperstraw.example.com \
  --upstream-url https://grpc.internal.example.com:50051 \
  --auth-seed file:./seed.txt
```

When Caddy terminates public TLS, route gRPC to Paperstraw using h2c and
route other requests, including the WebSocket control connection, over
HTTP/1.1:

```caddyfile
paperstraw.example.com {
    @grpc header Content-Type application/grpc*
    reverse_proxy @grpc h2c://127.0.0.1:8080
    reverse_proxy 127.0.0.1:8080
}
```

Run Paperstraw with `--listen 127.0.0.1:8080` and
`--public-url https://paperstraw.example.com`. HTTP/2 is required on both
gRPC-facing hops. If calls fail, check the content type, HTTP version on each
hop, origin certificate and hostname, exact public host, and tunnel status.
Public WebSocket forwarding and gRPC-Web are not supported.

`UNAVAILABLE` can indicate a disconnected tunnel, an unreachable origin, or
an origin TLS verification failure. Check the Paperstraw logs and confirm the
origin certificate is trusted and valid for the hostname in `--upstream-url`.
`RESOURCE_EXHAUSTED` indicates that a stream or metadata limit was reached.
`DEADLINE_EXCEEDED` can come from the caller's deadline or a configured stream
timeout. Paperstraw does not replay calls interrupted by reconnects.

The `--grpc-max-streams` flag is available on both server and client. It
defaults to 128 and accepts 1 through 256. Each side applies its own limit.
`--grpc-stream-timeout` sets a maximum lifetime on either side and defaults to
`0`, meaning no fixed lifetime. `--grpc-idle-timeout` limits time without
stream data or response headers and also defaults to `0`. The ordinary
`--request-timeout` and HTTP body-size limits do not apply to gRPC. Each
stream has a 64 KiB receive window in each direction, with data chunks up to
16 KiB and metadata blocks up to 64 KiB. Interrupted calls are not replayed.

Buffered HTTP envelopes are fragmented on the backhaul, but remain fully
buffered at the HTTP endpoints. Each tunnel endpoint has a reassembly budget
of at least 16 MiB and permits up to 64 concurrent envelope transfers. The
budget grows with the configured HTTP body limit, accounting for base64
expansion and envelope overhead. An envelope can be rejected when concurrent
transfers exhaust that budget. Large headers and JSON escaping also count
against it.

The streaming protocol is a breaking change. Upgrade the server and client
together during a short interruption. Mixed versions are unsupported and may
not be detected when the tunnel connects.

## Build

```bash
go test ./...
CGO_ENABLED=0 go build ./cmd/paperstraw
```

This writes the binary to `./paperstraw`.

## Quick Start

Generate a shared seed:

```bash
openssl rand -base64 32 > seed.txt
```

Start a local origin:

```bash
python3 -m http.server 3000
```

Start the tunnel server:

```bash
./paperstraw server \
  --listen :8080 \
  --public-url http://localhost:8080 \
  --auth-seed file:./seed.txt
```

Start the tunnel client in another terminal:

```bash
./paperstraw client \
  --server http://localhost:8080 \
  --auth-seed file:./seed.txt \
  --port 3000
```

Fetch through the tunnel:

```bash
curl http://localhost:8080/
```

## Authentication Seed

Both server and client must use the same auth seed.

You can pass it directly:

```bash
--auth-seed 'some-long-random-secret'
```

Or read it from a file:

```bash
--auth-seed file:/etc/paperstraw/seed.txt
--auth-seed file:./seed.txt
```

If `--auth-seed` is omitted, `paperstraw` reads `PAPERSTRAW_AUTH_SEED`:

```bash
export PAPERSTRAW_AUTH_SEED=file:./seed.txt
```

Relative `file:` paths resolve from the current working directory. File contents and literal seed values are trimmed before use.

Treat the seed like a password. Do not commit it.

## Server

```bash
./paperstraw server \
  --listen :8080 \
  --public-url https://paperstraw.example.com \
  --auth-seed file:/etc/paperstraw/seed.txt
```

Required:

* `--listen`
* `--public-url`
* `--auth-seed` or `PAPERSTRAW_AUTH_SEED`

Common optional flags:

* `--session-ttl`, default `10m`
* `--request-timeout`, default `90s`
* `--max-request-body-bytes`, default `10485760`
* `--max-response-body-bytes`, default `10485760`
* `--ws-ping-interval`, default `25s`
* `--ws-pong-timeout`, default `10s`
* `--auth-window`, default `30s`
* `--auth-skew-windows`, default `1`

`--public-url` is the source of truth for:

* The exact public host accepted by the server.
* The public scheme used for `X-Forwarded-Proto`.
* The WebSocket URL returned to the client during session creation.

Requests whose `Host` does not match the host from `--public-url` return `421 Misdirected Request`.

## Client

```bash
./paperstraw client \
  --server https://paperstraw.example.com \
  --auth-seed file:$HOME/.config/paperstraw/seed.txt \
  --port 3000
```

Required:

* `--server`
* `--port` for a local HTTP origin on `127.0.0.1`, or `--upstream-url` for an explicit HTTP/HTTPS upstream URL
* `--auth-seed` or `PAPERSTRAW_AUTH_SEED`

Common optional flags:

* `--connect-timeout`, default `10s`
* `--request-timeout`, default `90s`
* `--max-response-body-bytes`, default `10485760`
* `--reconnect-min-delay`, default `1s`
* `--reconnect-max-delay`, default `30s`
* `--conflict-retry-delay`, default `60s`
* `--preserve-host`, default `false`
* `--ws-ping-interval`, default `25s`
* `--telemetry-port`, default `0` disabled

The client reconnects until interrupted. If another client already owns the tunnel, the server returns `409 Conflict`; the client retries using `--conflict-retry-delay`.

For common local development, use `--port` to forward to an HTTP service on `127.0.0.1`:

```bash
./paperstraw client --server https://paperstraw.example.com --auth-seed file:./seed.txt --port 3000
./paperstraw client --server https://paperstraw.example.com --auth-seed file:./seed.txt --port=3000
```

For non-localhost targets, use the explicit upstream URL flag:

```bash
./paperstraw client --server https://paperstraw.example.com --auth-seed file:./seed.txt --upstream-url http://10.0.0.20:3000
```

With `--preserve-host`, the client sends the public host to the upstream as the request `Host`.

Set `--telemetry-port` to expose a simple local status page:

```bash
./paperstraw client \
  --server https://paperstraw.example.com \
  --auth-seed file:./seed.txt \
  --telemetry-port 4040 \
  --port 3000
```

Then open `http://127.0.0.1:4040/` to see live connection status, request counts, byte counts, the last tunnel error, and an access-log table. The telemetry page polls `GET /api/telemetry` once per second.

The client keeps request telemetry in memory. It retains the last 10 requests and any request from the last 60 seconds, whichever keeps more entries.

## Reverse Proxy Deployment

The usual deployment is to terminate TLS in a reverse proxy and run `paperstraw server` on local HTTP:

```bash
./paperstraw server \
  --listen 127.0.0.1:8080 \
  --public-url https://paperstraw.example.com \
  --auth-seed file:/etc/paperstraw/seed.txt
```

Example Caddyfile for HTTP and gRPC:

```caddyfile
paperstraw.example.com {
  @grpc header Content-Type application/grpc*
  reverse_proxy @grpc h2c://127.0.0.1:8080
  reverse_proxy 127.0.0.1:8080
}
```

For MVP, `paperstraw` does not trust incoming reverse-proxy headers such as `X-Forwarded-Proto`, `X-Forwarded-Host`, or `X-Forwarded-For`. It derives public scheme from `--public-url` and remote IP from the received connection.

## HTTP Behavior

`paperstraw` forwards non-control HTTP requests over the WebSocket backhaul as JSON messages with base64-encoded bodies.

Important behavior:

* Hop-by-hop headers are stripped.
* `X-Forwarded-Host`, `X-Forwarded-Proto`, and `X-Forwarded-For` are added by the server.
* Absolute-form request targets are normalized to path and query before forwarding.
* `HEAD` responses do not write a response body to the public caller.
* Public WebSocket upgrades and other public protocol upgrades return `501 Not Implemented`.
* If no tunnel is connected, ordinary HTTP requests return `503 Service Unavailable`.
* If the local origin cannot be reached, ordinary HTTP requests return `502 Bad Gateway`.
* If the client does not respond before `--request-timeout`, ordinary HTTP requests return `504 Gateway Timeout`.

Gateway error responses are static HTML pages embedded into the binary from `assets/html`.

Ordinary HTTP request and response bodies are buffered in memory. Native gRPC
uses the separate streaming path described above.

## Limits

`paperstraw` does not currently provide:

* Multiple users.
* Multiple simultaneous tunnels.
* Multiple public hosts, aliases, or wildcard hosts.
* Subdomain routing.
* TCP or UDP forwarding.
* Browser admin UI.
* OAuth/OIDC.
* mTLS.
* General streaming for non-gRPC HTTP requests or responses.
* Persistent state or clustering.
* Built-in automatic HTTPS. The `--auto-https` flag is reserved and currently returns a clear error.

## Development

Run tests:

```bash
go test ./...
```

Build a static binary:

```bash
CGO_ENABLED=0 go build ./cmd/paperstraw
```

Run the local smoke test through `go run`:

```bash
./scripts/smoke-go-run.sh
```

The smoke test starts:

* `go run ./cmd/paperstraw/... server` on `http://localhost:3000`
* `go run ./cmd/paperstraw/... client --port=8000` connected to that server
* `python3 -m http.server` serving `./docs` on `http://localhost:8000`

The client origin must be the Python server port, `8000`, not the public paperstraw server at `3000`. Pointing `--upstream-url` back at the paperstraw server creates a request loop that eventually times out.

When scripting long-running `go run` processes, remember that `go run` starts a compiled child process. Killing only the wrapper process can leave the child listening on its port. The smoke script handles cleanup for this workflow.

The code is organized as:

```text
cmd/paperstraw      CLI entrypoint
internal/auth       shared-seed auth and seed loading
internal/client     local-origin client and WebSocket backhaul
internal/httputil   header and host helpers
internal/protocol   WebSocket message types
internal/server     public HTTP server and tunnel state
```
