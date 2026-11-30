package integration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"

	"tkalus.dev/paperstraw/internal/client"
	"tkalus.dev/paperstraw/internal/server"
)

var errUnexpectedFairnessResponse = errors.New("unexpected fairness response")

const (
	fairnessUpload   = "upload"
	fairnessBodySize = 4 << 20
	fairnessChunk    = 4096
	fairnessSignal   = 128 << 10
)

// slowTunnelConn throttles only the tunnel proxy connection, not public RPC ingress.
type slowTunnelConn struct {
	net.Conn

	active      *atomic.Bool
	started     chan struct{}
	once        *sync.Once
	direction   string
	transferred *atomic.Int64
}

func (conn *slowTunnelConn) Read(buffer []byte) (int, error) {
	if conn.active.Load() {
		buffer = buffer[:min(len(buffer), fairnessChunk)]

		time.Sleep(time.Millisecond)
	}

	count, err := conn.Conn.Read(buffer)
	if conn.active.Load() && conn.direction == fairnessUpload && conn.transferred.Add(int64(count)) >= fairnessSignal {
		conn.once.Do(func() { close(conn.started) })
	}

	if err != nil {
		return count, fmt.Errorf("read tunnel: %w", err)
	}

	return count, nil
}

func (conn *slowTunnelConn) Write(buffer []byte) (int, error) {
	if !conn.active.Load() {
		count, err := conn.Conn.Write(buffer)
		if err != nil {
			return count, fmt.Errorf("write tunnel: %w", err)
		}

		return count, nil
	}

	total := 0
	for total < len(buffer) {
		time.Sleep(time.Millisecond)

		end := min(total+fairnessChunk, len(buffer))
		count, err := conn.Conn.Write(buffer[total:end])
		total += count

		if conn.direction == "download" && conn.transferred.Add(int64(count)) >= fairnessSignal {
			conn.once.Do(func() { close(conn.started) })
		}

		if err != nil {
			return total, fmt.Errorf("write tunnel: %w", err)
		}
	}

	return total, nil
}

func TestLargeBufferedHTTPDoesNotBlockGRPC(t *testing.T) {
	t.Parallel()

	for _, direction := range []string{fairnessUpload, "download"} {
		t.Run(direction, func(t *testing.T) {
			t.Parallel()
			testLargeHTTPFairness(t, direction)
		})
	}
}

func testLargeHTTPFairness(t *testing.T, direction string) {
	t.Helper()

	payload := bytes.Repeat([]byte("x"), fairnessBodySize)
	origin := fairnessOrigin(t, direction, payload)

	public := httptest.NewUnstartedServer(nil)
	proxy, active, started := fairnessProxy(t, public.Listener.Addr().String(), direction)
	config := serverConfig(proxy.URL, 0)
	tunnelServer, err := server.New(config)
	require.NoError(t, err)

	public.Config.Handler = tunnelServer.Handler()
	public.Config.Protocols = new(http.Protocols)
	public.Config.Protocols.SetHTTP1(true)
	public.Config.Protocols.SetUnencryptedHTTP2(true)
	public.Start()
	t.Cleanup(public.Close)

	tunnelClient, err := client.New(clientConfigFor(proxy.URL, origin.URL, nil, nil))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	go func() { _ = tunnelClient.Run(ctx) }()

	proxyURL, err := url.Parse(proxy.URL)
	require.NoError(t, err)
	conn, err := grpc.NewClient(public.Listener.Addr().String(),
		grpc.WithAuthority(proxyURL.Host), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	healthClient := grpc_health_v1.NewHealthClient(conn)

	require.Eventually(t, func() bool {
		callCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()

		_, callErr := healthClient.Check(callCtx, new(grpc_health_v1.HealthCheckRequest))

		return callErr == nil
	}, 5*time.Second, 50*time.Millisecond)

	active.Store(true)

	done := make(chan error, 1)
	go func() { done <- largeHTTPCall(ctx, public.URL, proxyURL.Host, direction, payload) }()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("large transfer did not reach the tunnel")
	}

	callCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()

	_, err = healthClient.Check(callCtx, new(grpc_health_v1.HealthCheckRequest))
	require.NoError(t, err, "gRPC must progress while the large HTTP transfer is in flight")
	waitLargeHTTP(t, done)
}

func waitLargeHTTP(t *testing.T, done <-chan error) {
	t.Helper()

	select {
	case transferErr := <-done:
		require.NoError(t, transferErr)
	case <-time.After(10 * time.Second):
		t.Fatal("large HTTP transfer did not complete")
	}
}

func fairnessOrigin(t *testing.T, direction string, payload []byte) *httptest.Server {
	t.Helper()

	originGRPC := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(originGRPC, health.NewServer())

	origin := httptest.NewUnstartedServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Content-Type") == "application/grpc" {
			originGRPC.ServeHTTP(response, request)

			return
		}

		body, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)

			return
		}

		if direction == fairnessUpload {
			_, _ = response.Write(body)
		} else {
			_, _ = response.Write(payload)
		}
	}))
	origin.Config.Protocols = new(http.Protocols)
	origin.Config.Protocols.SetHTTP1(true)
	origin.Config.Protocols.SetUnencryptedHTTP2(true)
	origin.Start()
	t.Cleanup(origin.Close)
	t.Cleanup(originGRPC.Stop)

	return origin
}

func largeHTTPCall(ctx context.Context, address, host, direction string, payload []byte) error {
	body := []byte("small")
	if direction == fairnessUpload {
		body = payload
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address+"/large", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	request.Host = host

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}

	defer func() { _ = response.Body.Close() }()

	received, err := io.ReadAll(response.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}

	if response.StatusCode != http.StatusOK || !bytes.Equal(received, payload) {
		return fmt.Errorf("%w: status %d, size %d", errUnexpectedFairnessResponse, response.StatusCode, len(received))
	}

	return nil
}

func fairnessProxy(t *testing.T, backend, direction string) (*httptest.Server, *atomic.Bool, <-chan struct{}) {
	t.Helper()

	target, err := url.Parse("http://" + backend)
	require.NoError(t, err)

	active := new(atomic.Bool)
	started := make(chan struct{})
	once := new(sync.Once)
	transferred := new(atomic.Int64)
	transport := new(http.Transport)
	dialer := new(net.Dialer)
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, dialErr := dialer.DialContext(ctx, network, address)
		if dialErr != nil {
			return nil, fmt.Errorf("dial tunnel: %w", dialErr)
		}

		connWrapper := new(slowTunnelConn)
		connWrapper.Conn, connWrapper.active, connWrapper.started, connWrapper.once = conn, active, started, once
		connWrapper.direction, connWrapper.transferred = direction, transferred

		return connWrapper, nil
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = transport
	proxyServer := httptest.NewServer(proxy)
	t.Cleanup(proxyServer.Close)

	return proxyServer, active, started
}
