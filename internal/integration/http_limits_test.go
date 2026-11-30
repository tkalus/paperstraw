package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/client"
	"tkalus.dev/paperstraw/internal/server"
)

const bufferedLimit = 1024

func TestBufferedHTTPBodyLimitBoundaries(t *testing.T) {
	t.Parallel()

	var requests atomic.Int64

	origin := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		requests.Add(1)

		body, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)

			return
		}

		switch request.URL.Path {
		case "/response-limit":
			_, _ = response.Write(bytes.Repeat([]byte("r"), bufferedLimit))
		case "/response-over":
			_, _ = response.Write(bytes.Repeat([]byte("r"), bufferedLimit+1))
		default:
			_, _ = response.Write(body)
		}
	}))
	t.Cleanup(origin.Close)

	public := httptest.NewUnstartedServer(nil)
	address := "http://" + public.Listener.Addr().String()
	config := serverConfig(address, 0)
	config.MaxRequestBodyBytes, config.MaxResponseBodyBytes = bufferedLimit, bufferedLimit
	tunnelServer, err := server.New(config)
	require.NoError(t, err)

	public.Config.Handler = tunnelServer.Handler()
	public.Start()
	t.Cleanup(public.Close)

	clientConfig := clientConfigFor(address, origin.URL, nil, nil)
	clientConfig.MaxResponseBodyBytes = bufferedLimit
	tunnelClient, err := client.New(clientConfig)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	go func() { _ = tunnelClient.Run(ctx) }()

	waitForHTTPOrigin(ctx, t, address)
	checkHTTPBoundaries(ctx, t, address, &requests)
}

func checkHTTPBoundaries(ctx context.Context, t *testing.T, address string, requests *atomic.Int64) {
	t.Helper()

	tests := []struct {
		name, path, body, expected string
		status                     int
		originCalls                int64
	}{
		{"request at limit", "/echo", strings.Repeat("a", bufferedLimit), strings.Repeat("a", bufferedLimit), 200, 1},
		{"request over limit", "/echo", strings.Repeat("a", bufferedLimit+1), "", 413, 0},
		{"response at limit", "/response-limit", "", strings.Repeat("r", bufferedLimit), 200, 1},
		{"response over limit", "/response-over", "", "", 502, 1},
	}
	for _, test := range tests {
		before := requests.Load()
		status, body, callErr := bufferedHTTPCall(ctx, address+test.path, test.body)
		require.NoError(t, callErr, test.name)
		require.Equal(t, test.status, status, test.name)

		if test.status == http.StatusOK {
			require.Equal(t, test.expected, body, test.name)
		}

		require.Equal(t, test.originCalls, requests.Load()-before, test.name)
	}
}

func waitForHTTPOrigin(ctx context.Context, t *testing.T, address string) {
	t.Helper()

	require.Eventually(t, func() bool {
		status, body, err := bufferedHTTPCall(ctx, address+"/echo", "ready")

		return err == nil && status == http.StatusOK && body == "ready"
	}, 5*time.Second, 50*time.Millisecond)
}

func bufferedHTTPCall(ctx context.Context, address, body string) (int, string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, strings.NewReader(body))
	if err != nil {
		return 0, "", fmt.Errorf("create request: %w", err)
	}

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, "", fmt.Errorf("send request: %w", err)
	}

	defer func() { _ = response.Body.Close() }()

	data, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, "", fmt.Errorf("read response: %w", err)
	}

	return response.StatusCode, string(data), nil
}
