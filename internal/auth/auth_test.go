package auth_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/auth"
)

func TestVerifier(t *testing.T) {
	t.Parallel()

	seed := []byte("test-seed")
	requestBody := []byte("{}")
	now := time.Now().Unix()

	tests := []struct {
		name      string
		timestamp int64
		nonce     string
		mac       string
		wantErr   bool
	}{
		{name: "valid", timestamp: now, nonce: "nonce", mac: "", wantErr: false},
		{name: "invalid mac", timestamp: now, nonce: "nonce", mac: "bad", wantErr: true},
		{name: "old timestamp", timestamp: time.Now().Add(-2 * time.Minute).Unix(), nonce: "old", mac: "", wantErr: true},
		{
			name:      "future timestamp",
			timestamp: time.Now().Add(2 * time.Minute).Unix(),
			nonce:     "future",
			mac:       "",
			wantErr:   true,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			verifier := auth.NewVerifier(seed, 30*time.Second, 1)

			request := signedRequest(t, seed, testCase.timestamp, testCase.nonce, requestBody)
			if testCase.mac != "" {
				request.Header.Set("X-Paperstraw-Mac", testCase.mac)
			}

			err := verifier.Verify(request, requestBody)
			if testCase.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestVerifierRejectsReplay(t *testing.T) {
	t.Parallel()

	seed := []byte("test-seed")
	requestBody := []byte("{}")
	verifier := auth.NewVerifier(seed, 30*time.Second, 1)
	request := signedRequest(t, seed, time.Now().Unix(), "nonce", requestBody)

	err := verifier.Verify(request, requestBody)
	require.NoError(t, err)

	err = verifier.Verify(request, requestBody)
	require.Error(t, err)
}

func TestReadSeedSource(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()
	seedFile := filepath.Join(directory, "seed.txt")
	err := os.WriteFile(seedFile, []byte(" file-seed\n"), 0o600)
	require.NoError(t, err)

	tests := []struct {
		name   string
		source string
		want   string
	}{
		{name: "literal", source: "literal-seed", want: "literal-seed"},
		{name: "absolute file", source: "file:" + seedFile, want: "file-seed"},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			got, err := auth.ReadSeedSource(testCase.source)
			require.NoError(t, err)
			require.Equal(t, testCase.want, string(got))
		})
	}
}

func signedRequest(t *testing.T, seed []byte, timestamp int64, nonce string, body []byte) *http.Request {
	t.Helper()

	request, err := http.NewRequestWithContext(
		context.Background(),
		http.MethodPost,
		"http://example.com/_paperstraw/session",
		bytes.NewReader(body),
	)
	require.NoError(t, err)
	request.Header.Set("X-Paperstraw-Key-Id", "default")
	request.Header.Set("X-Paperstraw-Timestamp", strconv.FormatInt(timestamp, 10))
	request.Header.Set("X-Paperstraw-Nonce", nonce)
	signature := auth.Sign(seed, http.MethodPost, "/_paperstraw/session", timestamp, nonce, body)
	request.Header.Set("X-Paperstraw-Mac", signature)

	return request
}
