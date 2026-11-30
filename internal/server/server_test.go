package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/server"
)

func TestPublicRequestWithoutTunnelReturns503(t *testing.T) {
	t.Parallel()

	server := newTestServer(t)
	request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "http://paperstraw.example.com/", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
	require.Equal(t, "text/html; charset=utf-8", recorder.Header().Get("Content-Type"))
	require.Contains(t, recorder.Body.String(), "Tunnel Unavailable")
}

func TestHealthWithoutTunnel(t *testing.T) {
	t.Parallel()
	s := newTestServer(t)

	for path, status := range map[string]int{"/healthz": http.StatusOK, "/readyz": http.StatusServiceUnavailable} {
		request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "http://10.0.0.1"+path, nil)
		recorder := httptest.NewRecorder()
		s.Handler().ServeHTTP(recorder, request)
		require.Equal(t, status, recorder.Code, path)
	}
}

func TestGRPCHealthWithoutTunnel(t *testing.T) {
	t.Parallel()
	server := newTestServer(t)
	request := httptest.NewRequestWithContext(
		context.Background(), http.MethodPost, "http://10.0.0.1/AWS.ALB/healthcheck", nil,
	)
	request.ProtoMajor = 2
	request.Header.Set("Content-Type", "application/grpc")

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, "0", recorder.Header().Get("Grpc-Status"))
}

func TestHostMismatchReturns421(t *testing.T) {
	t.Parallel()

	server := newTestServer(t)
	request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "http://wrong.example.com/", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)

	require.Equal(t, http.StatusMisdirectedRequest, recorder.Code)
}

func TestUnsupportedPublicUpgradeReturns501(t *testing.T) {
	t.Parallel()

	server := newTestServer(t)
	request := httptest.NewRequestWithContext(
		context.Background(), http.MethodGet, "http://paperstraw.example.com/ws", nil,
	)
	request.Header.Set("Connection", "Upgrade")
	request.Header.Set("Upgrade", "websocket")

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)

	require.Equal(t, http.StatusNotImplemented, recorder.Code)
}

func TestGRPCWithoutTunnelReturnsUnavailable(t *testing.T) {
	t.Parallel()

	server := newTestServer(t)
	request := httptest.NewRequestWithContext(
		context.Background(), http.MethodPost, "http://paperstraw.example.com/example.Service/Call", nil,
	)
	request.ProtoMajor = 2
	request.ProtoMinor = 0
	request.Header.Set("Content-Type", "application/grpc")

	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, "application/grpc", recorder.Header().Get("Content-Type"))
	require.Equal(t, "14", recorder.Header().Get("Grpc-Status"))
}

func TestGRPCRequiresHTTP2Post(t *testing.T) {
	t.Parallel()

	server := newTestServer(t)
	request := httptest.NewRequestWithContext(
		context.Background(), http.MethodPost, "http://paperstraw.example.com/example.Service/Call", nil,
	)
	request.Header.Set("Content-Type", "application/grpc+proto")

	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func newTestServer(t *testing.T) *server.Server {
	t.Helper()

	directory := t.TempDir()
	seedFile := filepath.Join(directory, "seed.txt")
	err := os.WriteFile(seedFile, []byte("test-seed"), 0o600)
	require.NoError(t, err)

	tunnel, err := server.New(server.Config{
		Listen:               "127.0.0.1:0",
		PublicURL:            "https://paperstraw.example.com",
		AuthSeed:             "file:" + seedFile,
		SessionTTL:           0,
		RequestTimeout:       time.Second,
		MaxRequestBodyBytes:  1024,
		MaxResponseBodyBytes: 1024,
		WSPingInterval:       time.Hour,
		WSPongTimeout:        time.Second,
		AuthWindow:           0,
		AuthSkewWindows:      0,
		GRPCMaxStreams:       0,
		GRPCStreamTimeout:    0,
		GRPCIdleTimeout:      0,
		Log:                  nil,
	})
	require.NoError(t, err)

	return tunnel
}
