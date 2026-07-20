package httputil_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/httputil"
)

const (
	headerConnection         = "Connection"
	headerUpgrade            = "Upgrade"
	headerProxyAuthorization = "Proxy-Authorization"
)

func TestStripHopByHop(t *testing.T) {
	t.Parallel()

	headers := map[string][]string{
		headerConnection:         {"X-Custom-Hop, Upgrade"},
		"X-Custom-Hop":           {"remove"},
		headerUpgrade:            {"websocket"},
		headerProxyAuthorization: {"remove"},
		"Accept":                 {"keep"},
	}
	httputil.StripHopByHop(headers)

	for _, key := range []string{headerConnection, "X-Custom-Hop", headerUpgrade, headerProxyAuthorization} {
		require.NotContains(t, headers, key)
	}

	require.Equal(t, "keep", headers["Accept"][0])
}

func TestNormalizeHost(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"Example.COM":      "example.com",
		"example.com:443":  "example.com",
		"example.com:8443": "example.com:8443",
	}
	for input, want := range tests {
		t.Run(input, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, want, httputil.NormalizeHost(input))
		})
	}
}
