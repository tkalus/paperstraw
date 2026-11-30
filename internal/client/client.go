package client

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"tkalus.dev/paperstraw/assets"
	"tkalus.dev/paperstraw/internal/auth"
	"tkalus.dev/paperstraw/internal/httputil"
	"tkalus.dev/paperstraw/internal/protocol"
)

var (
	errActiveTunnelConflict = errors.New("active tunnel conflict")
	errOriginConflict       = errors.New("use either --port or --upstream-url, not both")
	errOriginPortRequired   = errors.New("origin port is required")
	errOriginPortNotNumber  = errors.New("origin port must be a number")
	errUpstreamScheme       = errors.New("upstream URL must use http or https")
	errUpstreamHostRequired = errors.New("upstream URL must include a host")
	errOriginPortRange      = errors.New("origin port out of range")
	errSessionRejected      = errors.New("session rejected")
	errStreamConfig         = errors.New("invalid gRPC stream limits")
)

const (
	defaultClientConnectTimeout    = 10 * time.Second
	defaultClientRequestTimeout    = 90 * time.Second
	defaultClientResponseBodyLimit = 10 << 20
	defaultClientReconnectMaxDelay = 30 * time.Second
	defaultClientPingInterval      = 25 * time.Second
	websocketWriteTimeout          = 5 * time.Second
	telemetryReadHeaderTimeout     = 5 * time.Second
	telemetryShutdownTimeout       = 2 * time.Second
	telemetryRetentionWindow       = 60 * time.Second
	telemetryMinimumRetained       = 10
	errorLocalOriginUnavailable    = "local_origin_unavailable"
	schemeHTTP                     = "http"
	schemeHTTPS                    = "https"
)

type Config struct {
	Server, Port, UpstreamURL, AuthSeed string
	ConnectTimeout                      time.Duration
	RequestTimeout                      time.Duration
	MaxResponseBodyBytes                int64
	ReconnectMinDelay                   time.Duration
	ReconnectMaxDelay                   time.Duration
	ConflictRetryDelay                  time.Duration
	WSPingInterval                      time.Duration
	TelemetryPort                       int
	PreserveHost                        bool
	GRPCMaxStreams                      int
	GRPCStreamTimeout                   time.Duration
	GRPCIdleTimeout                     time.Duration
	GRPCRootCAs                         *x509.CertPool
	HTTPClient                          *http.Client
	Log                                 *slog.Logger
}

type Client struct {
	cfg     Config
	seed    []byte
	origin  *url.URL
	hc      *http.Client
	mu      sync.Mutex
	cancels map[string]context.CancelFunc
	budget  *protocol.ByteBudget
	stats   telemetry
}

type telemetry struct {
	Connected        bool
	ConnectedAt      time.Time
	LastDisconnected time.Time
	LastError        string
	PublicRequests   int64
	Completed        int64
	Failed           int64
	BytesIn          int64
	BytesOut         int64
	LastRequestAt    time.Time
	LastRequest      string
	LastStatus       int
	Requests         []accessLogEntry
}

type accessLogEntry struct {
	Time     time.Time     `json:"time"`
	Method   string        `json:"method"`
	Path     string        `json:"path"`
	Status   int           `json:"status"`
	Duration time.Duration `json:"duration"`
	BytesIn  int           `json:"bytesIn"`
	BytesOut int           `json:"bytesOut"`
	Error    string        `json:"error,omitempty"`
}

func New(cfg Config) (*Client, error) {
	cfg = applyDefaults(cfg)
	if cfg.GRPCMaxStreams < 1 || cfg.GRPCMaxStreams > 256 || cfg.GRPCStreamTimeout < 0 || cfg.GRPCIdleTimeout < 0 {
		return nil, errStreamConfig
	}

	seed, err := auth.ReadSeedSource(cfg.AuthSeed)
	if err != nil {
		return nil, fmt.Errorf("read seed: %w", err)
	}

	origin, err := parseOrigin(cfg.Port, cfg.UpstreamURL)
	if err != nil {
		return nil, err
	}

	client := new(Client)
	client.cfg = cfg
	client.seed = seed
	client.origin = origin

	client.hc = new(http.Client)
	if cfg.HTTPClient != nil {
		client.hc = cfg.HTTPClient
	}

	client.cancels = map[string]context.CancelFunc{}
	client.budget = protocol.NewByteBudget(protocol.DefaultStreamBudget)

	return client, nil
}

func applyDefaults(cfg Config) Config {
	if cfg.GRPCMaxStreams == 0 {
		cfg.GRPCMaxStreams = 128
	}

	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = defaultClientConnectTimeout
	}

	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = defaultClientRequestTimeout
	}

	if cfg.MaxResponseBodyBytes == 0 {
		cfg.MaxResponseBodyBytes = defaultClientResponseBodyLimit
	}

	if cfg.ReconnectMinDelay == 0 {
		cfg.ReconnectMinDelay = time.Second
	}

	if cfg.ReconnectMaxDelay == 0 {
		cfg.ReconnectMaxDelay = defaultClientReconnectMaxDelay
	}

	if cfg.ConflictRetryDelay == 0 {
		cfg.ConflictRetryDelay = time.Minute
	}

	if cfg.WSPingInterval == 0 {
		cfg.WSPingInterval = defaultClientPingInterval
	}

	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}

	return cfg
}

func (c *Client) Run(ctx context.Context) error {
	if c.cfg.TelemetryPort > 0 {
		go c.runTelemetry(ctx)
	}

	delay := c.cfg.ReconnectMinDelay
	for ctx.Err() == nil {
		conflict, err := c.connectOnce(ctx)
		if err != nil {
			c.cfg.Log.Warn("websocket_disconnected", "error", err)
		}

		sleep := delay
		if conflict {
			sleep = c.cfg.ConflictRetryDelay
		} else {
			delay *= 2
			if delay > c.cfg.ReconnectMaxDelay {
				delay = c.cfg.ReconnectMaxDelay
			}
		}

		select {
		case <-time.After(sleep):
		case <-ctx.Done():
			return nil
		}
	}

	return nil
}

func (c *Client) connectOnce(ctx context.Context) (bool, error) {
	sess, err := c.createSession(ctx)
	if err != nil {
		return false, err
	}

	conn, conflict, err := c.dial(ctx, sess)
	if err != nil {
		return conflict, err
	}

	defer func() { _ = conn.CloseNow() }()

	conn.SetReadLimit(protocol.ReadLimit(sess.MaxRequestBodyBytes))

	hbCtx, hbCancel := context.WithCancel(ctx)
	defer hbCancel()

	writer := protocol.NewWriter(hbCtx, func(ctx context.Context, message any) error {
		return wsjson.Write(ctx, conn, message)
	}, c.budget)

	go c.heartbeat(hbCtx, conn)

	c.recordConnected()
	c.cfg.Log.Info("websocket_connected")

	link, err := protocol.NewFragmentLink(writer, protocol.FragmentBudget(sess.MaxRequestBodyBytes), c.cfg.RequestTimeout)
	if err != nil {
		return false, fmt.Errorf("create fragment link: %w", err)
	}
	defer link.Close()

	return false, c.readMessages(hbCtx, conn, writer, link)
}

func (c *Client) dial(ctx context.Context, sess *sessionResponse) (*websocket.Conn, bool, error) {
	dctx, cancel := context.WithTimeout(ctx, c.cfg.ConnectTimeout)
	defer cancel()

	dopts := new(websocket.DialOptions)
	dopts.HTTPHeader = http.Header{"Authorization": {"Bearer " + sess.Token}}
	dopts.HTTPClient = c.hc

	conn, resp, err := websocket.Dial(dctx, sess.WebSocketURL, dopts)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}

		if resp != nil && resp.StatusCode == http.StatusConflict {
			c.recordDisconnected("active tunnel conflict")

			return nil, true, errActiveTunnelConflict
		}

		c.recordDisconnected(err.Error())

		return nil, false, fmt.Errorf("dial websocket: %w", err)
	}

	return conn, false, nil
}

func (c *Client) readMessages(
	ctx context.Context, conn *websocket.Conn, writer *protocol.Writer, link *protocol.FragmentLink,
) error {
	streams := newClientStreams()
	defer streams.close()

	for {
		var raw json.RawMessage

		err := wsjson.Read(ctx, conn, &raw)
		if err != nil {
			c.recordDisconnected(err.Error())

			return fmt.Errorf("read websocket message: %w", err)
		}

		err = c.processMessage(ctx, writer, streams, link, raw)
		if err != nil {
			return err
		}
	}
}

func (c *Client) processMessage(
	ctx context.Context, writer *protocol.Writer, streams *clientStreams, link *protocol.FragmentLink, raw json.RawMessage,
) error {
	typ, _ := protocol.MessageType(raw)

	if protocol.IsFragment(typ) {
		var frame protocol.Fragment

		err := json.Unmarshal(raw, &frame)
		if err != nil {
			return fmt.Errorf("decode fragment: %w", err)
		}

		data, err := link.Handle(ctx, frame)
		if err != nil {
			return fmt.Errorf("process fragment: %w", err)
		}

		if data != nil {
			err = c.processMessage(ctx, writer, streams, link, data)
			link.Release(frame.Kind, frame.ID)

			return err
		}

		return nil
	}

	if strings.HasPrefix(typ, "stream_") {
		return c.processStreamMessage(ctx, writer, streams, typ, raw)
	}

	switch typ {
	case protocol.TypeRequest:
		var req protocol.Request
		if json.Unmarshal(raw, &req) == nil {
			requestCtx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
			c.mu.Lock()
			c.cancels[req.ID] = cancel

			c.mu.Unlock()
			go c.handleRequest(requestCtx, writer, link, req, cancel)
		}
	case protocol.TypeCancel:
		var msg protocol.Cancel
		if json.Unmarshal(raw, &msg) == nil {
			link.Cancel(ctx, protocol.TypeRequest, msg.ID)
			c.cancel(msg.ID)
		}
	}

	return nil
}

func (c *Client) processStreamMessage(
	ctx context.Context, writer *protocol.Writer, streams *clientStreams, typ string, raw json.RawMessage,
) error {
	var msg protocol.StreamMessage
	if json.Unmarshal(raw, &msg) != nil {
		return protocol.ErrStreamProtocol
	}

	switch typ {
	case protocol.StreamOpen:
		return c.openStream(ctx, writer, streams, msg)
	case protocol.StreamData, protocol.StreamEnd, protocol.StreamCredit, protocol.StreamCancel:
		return streams.deliver(msg)
	default:
		return protocol.ErrStreamProtocol
	}
}

func (c *Client) heartbeat(ctx context.Context, conn *websocket.Conn) {
	ticker := time.NewTicker(c.cfg.WSPingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, c.cfg.ConnectTimeout)
			err := conn.Ping(pingCtx)

			cancel()

			if err != nil {
				_ = conn.Close(websocket.StatusPolicyViolation, "heartbeat failed")

				return
			}
		}
	}
}

type sessionResponse struct {
	Token               string
	WebSocketURL        string
	MaxRequestBodyBytes int64
}

var errInvalidServerBodyLimit = errors.New("invalid server request body limit")

func (c *Client) createSession(ctx context.Context) (*sessionResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.ConnectTimeout)
	defer cancel()

	u := strings.TrimRight(c.cfg.Server, "/") + "/_paperstraw/session"

	req, err := auth.BuildSessionRequest(ctx, u, c.seed)
	if err != nil {
		return nil, fmt.Errorf("build session request: %w", err)
	}

	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request session: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusCreated {
		_, _ = io.Copy(io.Discard, resp.Body)

		return nil, fmt.Errorf("%w: %s", errSessionRejected, resp.Status)
	}

	var payload map[string]string

	err = json.NewDecoder(resp.Body).Decode(&payload)
	if err != nil {
		return nil, fmt.Errorf("decode session response: %w", err)
	}

	bodyLimit, err := strconv.ParseInt(payload["max_request_body_bytes"], 10, 64)
	if err != nil || bodyLimit < 0 {
		return nil, errInvalidServerBodyLimit
	}

	return &sessionResponse{Token: payload["token"], WebSocketURL: payload["websocket_url"],
		MaxRequestBodyBytes: bodyLimit}, nil
}

func (c *Client) handleRequest(
	ctx context.Context,
	writer *protocol.Writer,
	link *protocol.FragmentLink,
	msg protocol.Request,
	cancel context.CancelFunc,
) {
	defer func() { cancel(); c.mu.Lock(); delete(c.cancels, msg.ID); c.mu.Unlock() }()

	resp := c.forward(ctx, msg)

	if _, ok := resp.(protocol.Response); ok {
		err := link.Send(ctx, resp)
		if err != nil && ctx.Err() == nil {
			wctx, wc := context.WithTimeout(ctx, websocketWriteTimeout)
			defer wc()

			_ = writer.Send(wctx, protocol.Error{Type: protocol.TypeError, ID: msg.ID, Error: "response_transfer_failed"}, true)
		}
	} else {
		wctx, wc := context.WithTimeout(ctx, websocketWriteTimeout)
		defer wc()

		_ = writer.Send(wctx, resp, true)
	}
}

func (c *Client) forward(ctx context.Context, msg protocol.Request) any {
	started := time.Now()
	c.recordRequestStarted(msg, started)

	upstream, err := c.targetURL(msg.Path)
	if err != nil {
		c.recordRequestFailed(msg, started, 0, "bad request path")

		return protocol.Error{Type: protocol.TypeError, ID: msg.ID, Error: "bad_request_path"}
	}

	body, err := decodeBody(msg.Body)
	if err != nil {
		c.recordRequestFailed(msg, started, 0, "bad body")

		return protocol.Error{Type: protocol.TypeError, ID: msg.ID, Error: "bad_body"}
	}

	req, err := c.originRequest(ctx, msg, upstream, body)
	if err != nil {
		c.recordRequestFailed(msg, started, len(body), "local origin unavailable")

		return protocol.Error{Type: protocol.TypeError, ID: msg.ID, Error: errorLocalOriginUnavailable}
	}

	res, err := c.hc.Do(req)
	if err != nil {
		c.recordRequestFailed(msg, started, len(body), "local origin unavailable")

		return protocol.Error{Type: protocol.TypeError, ID: msg.ID, Error: errorLocalOriginUnavailable}
	}
	defer func() { _ = res.Body.Close() }()

	out, tooLarge, err := auth.ReadLimited(res.Body, c.cfg.MaxResponseBodyBytes)
	if err != nil {
		c.recordRequestFailed(msg, started, len(body), "local origin unavailable")

		return protocol.Error{Type: protocol.TypeError, ID: msg.ID, Error: errorLocalOriginUnavailable}
	}

	if tooLarge {
		c.recordRequestFailed(msg, started, len(body), "local response too large")

		return protocol.Error{Type: protocol.TypeError, ID: msg.ID, Error: "local_response_too_large"}
	}

	c.recordRequestCompleted(msg, started, res.StatusCode, len(body), len(out))

	return originResponse(msg.ID, res, out)
}

func (c *Client) originRequest(
	ctx context.Context,
	msg protocol.Request,
	upstream url.URL,
	body []byte,
) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, msg.Method, upstream.String(), bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create origin request: %w", err)
	}

	for k, vs := range msg.Headers {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}

	headers := httputil.CloneHeader(req.Header)
	httputil.StripHopByHop(headers)
	req.Header = http.Header(headers)

	if c.cfg.PreserveHost {
		req.Host = req.Header.Get("X-Forwarded-Host")
	}

	return req, nil
}

func originResponse(id string, res *http.Response, body []byte) protocol.Response {
	return protocol.Response{
		Type:    protocol.TypeResponse,
		ID:      id,
		Status:  res.StatusCode,
		Headers: httputil.CloneHeader(res.Header),
		Body:    base64.StdEncoding.EncodeToString(body),
	}
}

func (c *Client) targetURL(path string) (url.URL, error) {
	if path == "" || !strings.HasPrefix(path, "/") {
		return url.URL{}, errOriginPortRequired
	}

	upstream := *c.origin

	ref, err := url.Parse(path)
	if err != nil {
		return url.URL{}, fmt.Errorf("parse request path: %w", err)
	}

	upstream.Path = ref.Path
	upstream.RawQuery = ref.RawQuery

	return upstream, nil
}

func decodeBody(body string) ([]byte, error) {
	decoded, err := base64.StdEncoding.DecodeString(body)
	if err != nil {
		return nil, fmt.Errorf("decode body: %w", err)
	}

	return decoded, nil
}

func (c *Client) cancel(id string) {
	c.mu.Lock()
	cancel := c.cancels[id]
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
}

func parseOrigin(port, upstreamURL string) (*url.URL, error) {
	port = strings.TrimSpace(port)

	upstreamURL = strings.TrimSpace(upstreamURL)
	if port != "" && upstreamURL != "" {
		return nil, errOriginConflict
	}

	if upstreamURL != "" {
		return parseUpstreamURL(upstreamURL)
	}

	return parseLocalPort(port)
}

func parseLocalPort(portValue string) (*url.URL, error) {
	portValue = strings.TrimSpace(portValue)
	if portValue == "" {
		return nil, errOriginPortRequired
	}

	port, err := strconv.Atoi(portValue)
	if err != nil {
		return nil, errOriginPortNotNumber
	}

	return localOriginURL(port)
}

func parseUpstreamURL(raw string) (*url.URL, error) {
	upstream, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse upstream URL: %w", err)
	}

	if upstream.Scheme != schemeHTTP && upstream.Scheme != schemeHTTPS {
		return nil, errUpstreamScheme
	}

	if upstream.Host == "" {
		return nil, errUpstreamHostRequired
	}

	return upstream, nil
}

func localOriginURL(port int) (*url.URL, error) {
	if port < 1 || port > 65535 {
		return nil, fmt.Errorf("%w: %d", errOriginPortRange, port)
	}

	origin, err := url.Parse("http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("parse local origin: %w", err)
	}

	return origin, nil
}

func (c *Client) runTelemetry(ctx context.Context) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", c.telemetryPage)
	mux.HandleFunc("/api/telemetry", c.telemetryAPI)

	server := new(http.Server)
	server.Addr = net.JoinHostPort("127.0.0.1", strconv.Itoa(c.cfg.TelemetryPort))
	server.Handler = mux
	server.ReadHeaderTimeout = telemetryReadHeaderTimeout

	go func() {
		<-ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), telemetryShutdownTimeout)
		defer cancel()

		_ = server.Shutdown(shutdownCtx)
	}()

	c.cfg.Log.Info("telemetry_started", "url", "http://"+server.Addr)

	err := server.ListenAndServe()
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		c.cfg.Log.Warn("telemetry_failed", "error", err)
	}
}

func (c *Client) telemetryPage(response http.ResponseWriter, request *http.Request) {
	if request.URL.Path != "/" {
		http.NotFound(response, request)

		return
	}

	response.Header().Set("Content-Type", "text/html; charset=utf-8")

	body, err := assets.HTML.ReadFile("html/telemetry.html")
	if err != nil {
		http.Error(response, "telemetry unavailable", http.StatusInternalServerError)

		return
	}

	_, _ = response.Write(body)
}

func (c *Client) telemetryAPI(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		response.WriteHeader(http.StatusMethodNotAllowed)

		return
	}

	stats := c.snapshotTelemetry()

	type requestJSON struct {
		Time       string `json:"time"`
		Method     string `json:"method"`
		Path       string `json:"path"`
		Status     int    `json:"status"`
		DurationMS int64  `json:"durationMs"`
		BytesIn    int    `json:"bytesIn"`
		BytesOut   int    `json:"bytesOut"`
		Error      string `json:"error,omitempty"`
	}

	reqs := make([]requestJSON, 0, len(stats.Requests))
	for _, v := range slices.Backward(stats.Requests) {
		req := v
		reqs = append(reqs, requestJSON{
			Time:       req.Time.Format(time.RFC3339),
			Method:     req.Method,
			Path:       req.Path,
			Status:     req.Status,
			DurationMS: req.Duration.Milliseconds(),
			BytesIn:    req.BytesIn,
			BytesOut:   req.BytesOut,
			Error:      req.Error,
		})
	}

	payload := map[string]any{
		"connected":        stats.Connected,
		"server":           c.cfg.Server,
		"origin":           c.origin.String(),
		"connectedAt":      formatJSONTime(stats.ConnectedAt),
		"lastDisconnected": formatJSONTime(stats.LastDisconnected),
		"lastError":        stats.LastError,
		"publicRequests":   stats.PublicRequests,
		"completed":        stats.Completed,
		"failed":           stats.Failed,
		"bytesIn":          stats.BytesIn,
		"bytesOut":         stats.BytesOut,
		"lastRequest":      stats.LastRequest,
		"lastStatus":       stats.LastStatus,
		"requests":         reqs,
	}

	response.Header().Set("Content-Type", "application/json")
	response.Header().Set("Cache-Control", "no-store")

	err := json.NewEncoder(response).Encode(payload)
	if err != nil {
		c.cfg.Log.Warn("telemetry_encode_failed", "error", err)
	}
}

func (c *Client) recordConnected() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.stats.Connected = true
	c.stats.ConnectedAt = time.Now()
	c.stats.LastError = ""
}

func (c *Client) recordDisconnected(err string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.stats.Connected = false
	c.stats.LastDisconnected = time.Now()
	c.stats.LastError = err
}

func (c *Client) recordRequestStarted(msg protocol.Request, at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.stats.PublicRequests++
	c.stats.LastRequestAt = at
	c.stats.LastRequest = msg.Method + " " + msg.Path
}

func (c *Client) recordRequestCompleted(msg protocol.Request, started time.Time, status, bytesIn, bytesOut int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.stats.Completed++
	c.stats.LastStatus = status
	c.stats.BytesIn += int64(bytesIn)
	c.stats.BytesOut += int64(bytesOut)
	c.appendAccessLogLocked(accessLogEntry{
		Time:     started,
		Method:   msg.Method,
		Path:     msg.Path,
		Status:   status,
		Duration: time.Since(started),
		BytesIn:  bytesIn,
		BytesOut: bytesOut,
		Error:    "",
	})
}

func (c *Client) recordRequestFailed(msg protocol.Request, started time.Time, bytesIn int, err string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.stats.Failed++
	c.stats.LastError = err
	c.appendAccessLogLocked(accessLogEntry{
		Time:     started,
		Method:   msg.Method,
		Path:     msg.Path,
		Status:   0,
		Duration: time.Since(started),
		BytesIn:  bytesIn,
		BytesOut: 0,
		Error:    err,
	})
}

func (c *Client) appendAccessLogLocked(entry accessLogEntry) {
	c.stats.Requests = append(c.stats.Requests, entry)
	cutoff := time.Now().Add(-telemetryRetentionWindow)

	keepFrom := 0
	for keepFrom < len(c.stats.Requests) &&
		keepFrom < len(c.stats.Requests)-telemetryMinimumRetained &&
		c.stats.Requests[keepFrom].Time.Before(cutoff) {
		keepFrom++
	}

	if keepFrom > 0 {
		c.stats.Requests = append([]accessLogEntry(nil), c.stats.Requests[keepFrom:]...)
	}
}

func (c *Client) snapshotTelemetry() telemetry {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.stats
}

func formatJSONTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}

	return t.Format(time.RFC3339)
}
