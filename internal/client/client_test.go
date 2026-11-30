package client_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/client"
)

const testAuthSeed = "test-seed"
const testServerURL = "http://example.com"

func TestNewAcceptsLocalPort(t *testing.T) {
	t.Parallel()

	clientUnderTest, err := client.New(testConfig("8000", ""))
	require.NoError(t, err)
	require.NotNil(t, clientUnderTest)
}

func TestNewRejectsInvalidPortValues(t *testing.T) {
	t.Parallel()

	tests := []string{"", ":8000", "http://localhost:8000", "0", "70000"}
	for _, port := range tests {
		t.Run(port, func(t *testing.T) {
			t.Parallel()

			_, err := client.New(testConfig(port, ""))
			require.Error(t, err)
		})
	}
}

func TestNewAcceptsUpstreamURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		upstreamURL string
	}{
		{name: "http", upstreamURL: "http://example.com:8080"},
		{name: "https", upstreamURL: "https://example.com"},
		{name: "localhost full URL", upstreamURL: "http://localhost:8000"},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			clientUnderTest, err := client.New(testConfig("", testCase.upstreamURL))
			require.NoError(t, err)
			require.NotNil(t, clientUnderTest)
		})
	}
}

func TestNewRejectsAmbiguousOriginConfig(t *testing.T) {
	t.Parallel()

	_, err := client.New(testConfig("8000", "http://example.com:8080"))
	require.Error(t, err)
}

func TestNewRejectsInvalidUpstreamURL(t *testing.T) {
	t.Parallel()

	tests := []string{"example.com:8080", "ftp://example.com", "http://"}
	for _, upstreamURL := range tests {
		t.Run(upstreamURL, func(t *testing.T) {
			t.Parallel()

			_, err := client.New(testConfig("", upstreamURL))
			require.Error(t, err)
		})
	}
}

func testConfig(port string, upstreamURL string) client.Config {
	return client.Config{
		Server:               testServerURL,
		Port:                 port,
		UpstreamURL:          upstreamURL,
		AuthSeed:             testAuthSeed,
		ConnectTimeout:       0,
		RequestTimeout:       0,
		MaxResponseBodyBytes: 0,
		ReconnectMinDelay:    0,
		ReconnectMaxDelay:    0,
		ConflictRetryDelay:   0,
		WSPingInterval:       0,
		TelemetryPort:        0,
		PreserveHost:         false,
		GRPCMaxStreams:       0,
		GRPCStreamTimeout:    0,
		GRPCIdleTimeout:      0,
		GRPCRootCAs:          nil,
		HTTPClient:           nil,
		Log:                  slog.Default(),
	}
}
