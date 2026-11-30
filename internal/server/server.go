package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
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

var errPublicURLHostRequired = errors.New("public-url must include scheme and host")
var errStreamConfig = errors.New("invalid gRPC stream limits")

const (
	defaultServerSessionTTL      = 10 * time.Minute
	defaultServerRequestTimeout  = 90 * time.Second
	defaultServerBodyLimit       = 10 << 20
	defaultServerPingInterval    = 25 * time.Second
	defaultServerPongTimeout     = 10 * time.Second
	defaultServerAuthWindow      = 30 * time.Second
	serverReadHeaderTimeout      = 5 * time.Second
	serverShutdownTimeout        = 5 * time.Second
	serverCancelWriteTimeout     = time.Second
	defaultServerAuthSkewWindows = 1
)

type Config struct {
	Listen, PublicURL, AuthSeed   string
	SessionTTL, RequestTimeout    time.Duration
	MaxRequestBodyBytes           int64
	MaxResponseBodyBytes          int64
	WSPingInterval, WSPongTimeout time.Duration
	AuthWindow                    time.Duration
	AuthSkewWindows               int
	GRPCMaxStreams                int
	GRPCStreamTimeout             time.Duration
	GRPCIdleTimeout               time.Duration
	Log                           *slog.Logger
}

type Server struct {
	cfg        Config
	seed       []byte
	public     *url.URL
	publicHost string
	verifier   *auth.Verifier
	mu         sync.Mutex
	sessions   map[string]time.Time
	tunnel     *tunnel
	pending    map[string]chan result
	streams    map[string]*protocol.Stream
	seq        uint64
	budget     *protocol.ByteBudget
}

type tunnel struct {
	conn      *websocket.Conn
	writer    *protocol.Writer
	fragments *protocol.FragmentLink
}
type result struct {
	resp *protocol.Response
	err  *protocol.Error
}

func New(cfg Config) (*Server, error) {
	if cfg.GRPCMaxStreams == 0 {
		cfg.GRPCMaxStreams = 128
	}

	cfg = applyDefaults(cfg)
	if cfg.GRPCMaxStreams < 1 || cfg.GRPCMaxStreams > 256 || cfg.GRPCStreamTimeout < 0 || cfg.GRPCIdleTimeout < 0 {
		return nil, errStreamConfig
	}

	seed, err := auth.ReadSeedSource(cfg.AuthSeed)
	if err != nil {
		return nil, fmt.Errorf("read auth seed: %w", err)
	}

	pub, err := url.Parse(cfg.PublicURL)
	if err != nil {
		return nil, fmt.Errorf("parse public url: %w", err)
	}

	if pub.Scheme == "" || pub.Host == "" {
		return nil, errPublicURLHostRequired
	}

	server := new(Server)
	server.cfg = cfg
	server.seed = seed
	server.public = pub
	server.publicHost = httputil.NormalizeHost(pub.Host)
	server.verifier = auth.NewVerifier(seed, cfg.AuthWindow, cfg.AuthSkewWindows)
	server.sessions = map[string]time.Time{}
	server.pending = map[string]chan result{}
	server.streams = map[string]*protocol.Stream{}
	server.budget = protocol.NewByteBudget(protocol.DefaultStreamBudget)

	return server, nil
}

func applyDefaults(cfg Config) Config {
	if cfg.SessionTTL == 0 {
		cfg.SessionTTL = defaultServerSessionTTL
	}

	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = defaultServerRequestTimeout
	}

	if cfg.MaxRequestBodyBytes == 0 {
		cfg.MaxRequestBodyBytes = defaultServerBodyLimit
	}

	if cfg.MaxResponseBodyBytes == 0 {
		cfg.MaxResponseBodyBytes = defaultServerBodyLimit
	}

	if cfg.WSPingInterval == 0 {
		cfg.WSPingInterval = defaultServerPingInterval
	}

	if cfg.WSPongTimeout == 0 {
		cfg.WSPongTimeout = defaultServerPongTimeout
	}

	if cfg.AuthWindow == 0 {
		cfg.AuthWindow = defaultServerAuthWindow
	}

	if cfg.AuthSkewWindows == 0 {
		cfg.AuthSkewWindows = defaultServerAuthSkewWindows
	}

	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}

	return cfg
}

func (s *Server) Run(ctx context.Context) error {
	httpServer := new(http.Server)
	httpServer.Addr = s.cfg.Listen
	httpServer.Handler = s.Handler()
	httpServer.Protocols = new(http.Protocols)
	httpServer.Protocols.SetHTTP1(true)
	httpServer.Protocols.SetUnencryptedHTTP2(true)
	httpServer.ReadHeaderTimeout = serverReadHeaderTimeout

	go func() {
		<-ctx.Done()

		s.mu.Lock()
		active := s.tunnel
		s.mu.Unlock()

		if active != nil {
			_ = active.conn.CloseNow()
		}

		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), serverShutdownTimeout)
		defer cancel()

		_ = httpServer.Shutdown(shutdownCtx)
	}()

	s.cfg.Log.Info("server_started", "listen", s.cfg.Listen)

	err := httpServer.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return fmt.Errorf("listen and serve: %w", err)
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handle)

	return mux
}

func (s *Server) handle(response http.ResponseWriter, request *http.Request) {
	if s.health(response, request) {
		return
	}

	if !s.hostOK(request.Host) {
		response.Header().Set("Cache-Control", "no-store")
		http.Error(response, "misdirected", http.StatusMisdirectedRequest)

		return
	}

	if strings.HasPrefix(request.URL.Path, "/_paperstraw/") {
		switch request.URL.Path {
		case "/_paperstraw/session":
			s.session(response, request)
		case "/_paperstraw/connect":
			s.connect(response, request)
		default:
			http.NotFound(response, request)
		}

		return
	}

	if isGRPC(request) && !isUpgradeRequest(request) {
		s.routeGRPC(response, request)

		return
	}

	s.handlePublic(response, request)
}

func (s *Server) health(response http.ResponseWriter, request *http.Request) bool {
	if request.URL.Path == "/AWS.ALB/healthcheck" && request.Method == http.MethodPost &&
		request.ProtoMajor == 2 && isGRPC(request) {
		response.Header().Set("Content-Type", "application/grpc")
		response.Header().Set("Grpc-Status", "0")
		response.WriteHeader(http.StatusOK)

		return true
	}

	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		return false
	}

	switch request.URL.Path {
	case "/healthz":
		response.Header().Set("Cache-Control", "no-store")
		response.WriteHeader(http.StatusOK)

		return true
	case "/readyz":
		s.mu.Lock()
		ready := s.tunnel != nil
		s.mu.Unlock()

		response.Header().Set("Cache-Control", "no-store")

		if !ready {
			response.WriteHeader(http.StatusServiceUnavailable)

			return true
		}

		response.WriteHeader(http.StatusOK)

		return true
	}

	return false
}

func (s *Server) session(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		response.WriteHeader(http.StatusMethodNotAllowed)

		return
	}

	body, tooLarge, err := auth.ReadLimited(request.Body, s.cfg.MaxRequestBodyBytes)
	if err != nil {
		http.Error(response, "bad request", http.StatusBadRequest)

		return
	}

	if tooLarge {
		http.Error(response, "too large", http.StatusRequestEntityTooLarge)

		return
	}

	err = s.verifier.Verify(request, body)
	if err != nil {
		response.WriteHeader(http.StatusUnauthorized)

		return
	}

	tok, err := auth.NewToken()
	if err != nil {
		http.Error(response, "token", http.StatusInternalServerError)

		return
	}

	exp := time.Now().Add(s.cfg.SessionTTL)
	s.mu.Lock()
	s.sessions[tok] = exp
	s.mu.Unlock()

	scheme := "ws"
	if s.public.Scheme == "https" {
		scheme = "wss"
	}

	response.Header().Set("Content-Type", "application/json")
	response.Header().Set("Cache-Control", "no-store")
	response.WriteHeader(http.StatusCreated)

	err = json.NewEncoder(response).Encode(map[string]string{
		"token":                  tok,
		"expires_at":             exp.UTC().Format(time.RFC3339),
		"websocket_url":          fmt.Sprintf("%s://%s/_paperstraw/connect", scheme, s.public.Host),
		"max_request_body_bytes": strconv.FormatInt(s.cfg.MaxRequestBodyBytes, 10),
	})
	if err != nil {
		s.cfg.Log.Warn("session_response_encode_failed", "error", err)
	}
}

func (s *Server) connect(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		response.WriteHeader(http.StatusMethodNotAllowed)

		return
	}

	tok := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
	if tok == "" || !s.consume(tok) {
		response.WriteHeader(http.StatusUnauthorized)

		return
	}

	s.mu.Lock()
	if s.tunnel != nil {
		s.mu.Unlock()
		response.WriteHeader(http.StatusConflict)

		return
	}
	s.mu.Unlock()

	s.acceptTunnel(response, request)
}

func (s *Server) acceptTunnel(response http.ResponseWriter, request *http.Request) {
	conn, err := websocket.Accept(response, request, nil)
	if err != nil {
		return
	}

	conn.SetReadLimit(protocol.ReadLimit(s.cfg.MaxResponseBodyBytes))

	activeTunnel := new(tunnel)
	activeTunnel.conn = conn
	activeTunnel.writer = protocol.NewWriter(request.Context(), func(ctx context.Context, message any) error {
		return wsjson.Write(ctx, conn, message)
	}, s.budget)

	activeTunnel.fragments, err = protocol.NewFragmentLink(
		activeTunnel.writer, protocol.FragmentBudget(s.cfg.MaxResponseBodyBytes), s.cfg.RequestTimeout,
	)
	if err != nil {
		_ = conn.CloseNow()

		return
	}
	defer activeTunnel.fragments.Close()

	s.mu.Lock()
	if s.tunnel != nil {
		s.mu.Unlock()

		_ = conn.Close(websocket.StatusPolicyViolation, "active tunnel exists")

		return
	}

	s.tunnel = activeTunnel
	s.mu.Unlock()
	s.cfg.Log.Info("tunnel_connected")

	hbCtx, hbCancel := context.WithCancel(request.Context())
	go s.heartbeat(hbCtx, activeTunnel)

	s.readLoop(request.Context(), activeTunnel)
	hbCancel()
	s.disconnect(activeTunnel)

	_ = conn.CloseNow()

	s.cfg.Log.Info("tunnel_disconnected")
}

func (s *Server) disconnect(activeTunnel *tunnel) {
	s.mu.Lock()
	if s.tunnel == activeTunnel {
		s.tunnel = nil
	}

	pending := s.pending
	s.pending = map[string]chan result{}
	streams := s.streams
	s.streams = map[string]*protocol.Stream{}
	s.mu.Unlock()

	for _, stream := range streams {
		stream.Close()
	}

	for _, pendingResponse := range pending {
		select {
		case pendingResponse <- result{
			resp: nil,
			err:  &protocol.Error{Type: protocol.TypeError, ID: "", Error: "tunnel_disconnected"},
		}:
		default:
		}
	}
}

func (s *Server) handlePublic(response http.ResponseWriter, request *http.Request) {
	if isUpgradeRequest(request) {
		response.Header().Set("Cache-Control", "no-store")
		http.Error(response, "upgrade unsupported", http.StatusNotImplemented)

		return
	}

	path, err := normalizePath(request)
	if err != nil {
		http.Error(response, "bad target", http.StatusBadRequest)

		return
	}

	body, tooLarge, err := auth.ReadLimited(request.Body, s.cfg.MaxRequestBodyBytes)
	if err != nil {
		http.Error(response, "bad request", http.StatusBadRequest)

		return
	}

	if tooLarge {
		http.Error(response, "too large", http.StatusRequestEntityTooLarge)

		return
	}

	activeTunnel, requestID, responseChannel, ok := s.reserveRequest()
	if !ok {
		response.Header().Set("Cache-Control", "no-store")
		response.Header().Set("Retry-After", "5")
		s.writeErrorPage(response, http.StatusServiceUnavailable, "tunnel_unavailable.html")

		return
	}
	defer func() { s.mu.Lock(); delete(s.pending, requestID); s.mu.Unlock() }()

	req := s.tunnelRequest(request, requestID, path, body)

	ctx, cancel := context.WithTimeout(request.Context(), s.cfg.RequestTimeout)
	defer cancel()

	if s.writeTunnelRequest(ctx, activeTunnel, req) != nil {
		s.writeErrorPage(response, http.StatusBadGateway, "bad_gateway.html")

		return
	}

	select {
	case res := <-responseChannel:
		s.writeResult(response, request, res)
	case <-ctx.Done():
		s.sendCancel(ctx, activeTunnel, requestID)
		s.writeErrorPage(response, http.StatusGatewayTimeout, "gateway_timeout.html")
	case <-request.Context().Done():
		s.sendCancel(request.Context(), activeTunnel, requestID)
	}
}

func (s *Server) reserveRequest() (*tunnel, string, chan result, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	activeTunnel := s.tunnel
	if activeTunnel == nil {
		return nil, "", nil, false
	}

	s.seq++
	requestID := fmt.Sprintf("req_%d", s.seq)
	responseChannel := make(chan result, 1)
	s.pending[requestID] = responseChannel

	return activeTunnel, requestID, responseChannel, true
}

func (s *Server) writeTunnelRequest(ctx context.Context, activeTunnel *tunnel, req protocol.Request) error {
	err := activeTunnel.fragments.Send(ctx, req)
	if err != nil {
		return fmt.Errorf("write tunnel request: %w", err)
	}

	return nil
}

func isUpgradeRequest(request *http.Request) bool {
	return strings.Contains(strings.ToLower(request.Header.Get("Connection")), "upgrade") ||
		request.Header.Get("Upgrade") != ""
}

func normalizePath(request *http.Request) (string, error) {
	path := request.URL.RequestURI()
	if strings.HasPrefix(path, "/") {
		return path, nil
	}

	parsedURL, err := url.ParseRequestURI(path)
	if err != nil {
		return "", fmt.Errorf("invalid request target: %w", err)
	}

	if !parsedURL.IsAbs() {
		return "", errPublicURLHostRequired
	}

	return parsedURL.RequestURI(), nil
}

func (s *Server) tunnelRequest(request *http.Request, requestID string, path string, body []byte) protocol.Request {
	req := protocol.Request{
		Type:    protocol.TypeRequest,
		ID:      requestID,
		Method:  request.Method,
		Path:    path,
		Headers: httputil.CloneHeader(request.Header),
		Body:    base64.StdEncoding.EncodeToString(body),
	}
	httputil.StripHopByHop(req.Headers)

	req.Headers["X-Forwarded-Host"] = []string{request.Host}
	req.Headers["X-Forwarded-Proto"] = []string{s.public.Scheme}
	req.Headers["X-Forwarded-For"] = []string{httputil.RemoteIP(request.RemoteAddr)}

	return req
}

func (s *Server) readLoop(ctx context.Context, activeTunnel *tunnel) {
	for {
		var raw json.RawMessage

		err := wsjson.Read(ctx, activeTunnel.conn, &raw)
		if err != nil {
			return
		}

		typ, err := protocol.MessageType(raw)
		if err != nil {
			continue
		}

		if protocol.IsFragment(typ) {
			if !s.deliverFragment(ctx, activeTunnel, raw) {
				return
			}

			continue
		}

		if strings.HasPrefix(typ, "stream_") {
			var message protocol.StreamMessage
			if json.Unmarshal(raw, &message) != nil || s.deliverStream(message) != nil {
				s.cfg.Log.Warn("tunnel_protocol_error")

				return
			}

			continue
		}

		s.deliverBuffered(typ, raw)
	}
}

func (s *Server) deliverFragment(ctx context.Context, activeTunnel *tunnel, raw json.RawMessage) bool {
	var frame protocol.Fragment
	if json.Unmarshal(raw, &frame) != nil {
		return false
	}

	data, err := activeTunnel.fragments.Handle(ctx, frame)
	if err != nil {
		return false
	}

	if data != nil {
		s.deliverBuffered(frame.Kind, data)
		activeTunnel.fragments.Release(frame.Kind, frame.ID)
	}

	return true
}

func (s *Server) deliverBuffered(typ string, raw json.RawMessage) {
	var (
		requestID string
		res       result
	)

	switch typ {
	case protocol.TypeResponse:
		var m protocol.Response
		if json.Unmarshal(raw, &m) == nil {
			requestID = m.ID
			res.resp = &m
		}
	case protocol.TypeError:
		var m protocol.Error
		if json.Unmarshal(raw, &m) == nil {
			requestID = m.ID
			res.err = &m
		}
	}

	if requestID == "" {
		return
	}

	s.mu.Lock()
	responseChannel := s.pending[requestID]
	s.mu.Unlock()

	if responseChannel != nil {
		select {
		case responseChannel <- res:
		default:
		}
	}
}

func (s *Server) heartbeat(ctx context.Context, activeTunnel *tunnel) {
	ticker := time.NewTicker(s.cfg.WSPingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, s.cfg.WSPongTimeout)
			err := activeTunnel.conn.Ping(pingCtx)

			cancel()

			if err != nil {
				_ = activeTunnel.conn.Close(websocket.StatusPolicyViolation, "heartbeat failed")

				return
			}
		}
	}
}

func (s *Server) writeResult(response http.ResponseWriter, request *http.Request, res result) {
	if res.err != nil {
		s.writeErrorPage(response, http.StatusBadGateway, "bad_gateway.html")

		return
	}

	if res.resp == nil {
		s.writeErrorPage(response, http.StatusBadGateway, "bad_gateway.html")

		return
	}

	h := httputil.CloneHeader(http.Header(res.resp.Headers))
	httputil.StripHopByHop(h)

	for k, vs := range h {
		for _, v := range vs {
			response.Header().Add(k, v)
		}
	}

	body, err := base64.StdEncoding.DecodeString(res.resp.Body)
	if err != nil || int64(len(body)) > s.cfg.MaxResponseBodyBytes {
		s.writeErrorPage(response, http.StatusBadGateway, "bad_gateway.html")

		return
	}

	response.WriteHeader(res.resp.Status)

	if request.Method != http.MethodHead {
		_, _ = response.Write(body)
	}
}

func (s *Server) writeErrorPage(response http.ResponseWriter, status int, name string) {
	body, err := assets.HTML.ReadFile("html/" + name)
	if err != nil {
		http.Error(response, http.StatusText(status), status)

		return
	}

	response.Header().Set("Content-Type", "text/html; charset=utf-8")
	response.WriteHeader(status)
	_, _ = response.Write(body)
}

func (s *Server) sendCancel(ctx context.Context, activeTunnel *tunnel, requestID string) {
	activeTunnel.fragments.Cancel(ctx, protocol.TypeResponse, requestID)

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), serverCancelWriteTimeout)
	defer cancel()

	_ = activeTunnel.writer.Send(ctx, protocol.Cancel{Type: protocol.TypeCancel, ID: requestID}, true)
}
func (s *Server) consume(tok string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	exp, ok := s.sessions[tok]
	delete(s.sessions, tok)

	return ok && time.Now().Before(exp)
}
func (s *Server) hostOK(h string) bool { return httputil.NormalizeHost(h) == s.publicHost }
