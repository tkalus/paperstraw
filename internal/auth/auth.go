package auth

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

var ErrUnauthorized = errors.New("unauthorized")

var (
	errEmptySeed         = errors.New("empty seed")
	errEmptyAuthSeed     = errors.New("empty auth seed")
	errEmptyAuthSeedPath = errors.New("empty auth seed file path")
)

const (
	nonceBytes = 16
	tokenBytes = 32
)

type Verifier struct {
	seed        []byte
	window      time.Duration
	skewWindows int
	now         func() time.Time
	mu          sync.Mutex
	nonces      map[string]time.Time
}

func NewVerifier(seed []byte, window time.Duration, skewWindows int) *Verifier {
	return &Verifier{
		seed:        seed,
		window:      window,
		skewWindows: skewWindows,
		now:         time.Now,
		mu:          sync.Mutex{},
		nonces:      map[string]time.Time{},
	}
}

func ReadSeed(path string) ([]byte, error) {
	// #nosec G304: seed file paths are explicit user configuration.
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read seed file: %w", err)
	}

	seed := []byte(strings.TrimSpace(string(b)))
	if len(seed) == 0 {
		return nil, errEmptySeed
	}

	return seed, nil
}

func ReadSeedSource(source string) ([]byte, error) {
	source = strings.TrimSpace(source)
	if source == "" {
		return nil, errEmptyAuthSeed
	}

	if after, ok := strings.CutPrefix(source, "file:"); ok {
		path := after
		if path == "" {
			return nil, errEmptyAuthSeedPath
		}

		if !filepath.IsAbs(path) {
			abs, err := filepath.Abs(path)
			if err != nil {
				return nil, fmt.Errorf("resolve auth seed file path: %w", err)
			}

			path = abs
		}

		return ReadSeed(path)
	}

	return []byte(source), nil
}

func Sign(seed []byte, method, path string, ts int64, nonce string, body []byte) string {
	h := sha256.Sum256(body)
	canonical := fmt.Sprintf("%s\n%s\n%d\n%s\n%s", method, path, ts, nonce, hex.EncodeToString(h[:]))
	mac := hmac.New(sha256.New, seed)
	mac.Write([]byte(canonical))

	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (v *Verifier) Verify(request *http.Request, body []byte) error {
	if request.Header.Get("X-Paperstraw-Key-Id") != "default" {
		return ErrUnauthorized
	}

	timestampRaw := request.Header.Get("X-Paperstraw-Timestamp")
	nonce := request.Header.Get("X-Paperstraw-Nonce")

	got := request.Header.Get("X-Paperstraw-Mac")
	if timestampRaw == "" || nonce == "" || got == "" {
		return ErrUnauthorized
	}

	timestamp, err := strconv.ParseInt(timestampRaw, 10, 64)
	if err != nil {
		return ErrUnauthorized
	}

	now := v.now()

	allowed := time.Duration(v.skewWindows) * v.window
	if t := time.Unix(timestamp, 0); t.Before(now.Add(-allowed)) || t.After(now.Add(allowed)) {
		return ErrUnauthorized
	}

	key := fmt.Sprintf("%d:%s", timestamp, nonce)

	v.mu.Lock()
	v.expireLocked(now, allowed+v.window)

	if _, ok := v.nonces[key]; ok {
		v.mu.Unlock()

		return ErrUnauthorized
	}

	v.nonces[key] = now
	v.mu.Unlock()

	want := Sign(v.seed, request.Method, request.URL.EscapedPath(), timestamp, nonce, body)
	if !hmac.Equal([]byte(got), []byte(want)) {
		return ErrUnauthorized
	}

	return nil
}

func (v *Verifier) expireLocked(now time.Time, ttl time.Duration) {
	for k, seen := range v.nonces {
		if now.Sub(seen) > ttl {
			delete(v.nonces, k)
		}
	}
}

func NewNonce() (string, error) { return randomBase64(nonceBytes) }
func NewToken() (string, error) { return randomBase64(tokenBytes) }

func randomBase64(n int) (string, error) {
	data := make([]byte, n)

	_, err := rand.Read(data)
	if err != nil {
		return "", fmt.Errorf("read random bytes: %w", err)
	}

	return base64.RawURLEncoding.EncodeToString(data), nil
}

func BuildSessionRequest(ctx context.Context, url string, seed []byte) (*http.Request, error) {
	body := []byte("{}")

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create session request: %w", err)
	}

	nonce, err := NewNonce()
	if err != nil {
		return nil, err
	}

	timestamp := time.Now().Unix()

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Paperstraw-Key-Id", "default")
	req.Header.Set("X-Paperstraw-Timestamp", strconv.FormatInt(timestamp, 10))
	req.Header.Set("X-Paperstraw-Nonce", nonce)
	req.Header.Set("X-Paperstraw-Mac", Sign(seed, http.MethodPost, "/_paperstraw/session", timestamp, nonce, body))

	return req, nil
}

func ReadLimited(reader io.Reader, limit int64) ([]byte, bool, error) {
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, false, fmt.Errorf("read limited body: %w", err)
	}

	if int64(len(data)) > limit {
		return nil, true, nil
	}

	return data, false, nil
}
