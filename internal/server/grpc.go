package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"tkalus.dev/paperstraw/internal/httputil"
	"tkalus.dev/paperstraw/internal/protocol"
)

const grpcSendTimeout = 5 * time.Second
const maxGRPCTimeoutValue = 99999999

func isGRPC(request *http.Request) bool {
	mediaType, _, _ := mime.ParseMediaType(request.Header.Get("Content-Type"))
	mediaType = strings.ToLower(mediaType)

	return mediaType == "application/grpc" || strings.HasPrefix(mediaType, "application/grpc+")
}

func grpcError(w http.ResponseWriter, status, message string) {
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Status", status)
	w.Header().Set("Grpc-Message", message)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) routeGRPC(response http.ResponseWriter, request *http.Request) {
	if request.ProtoMajor != 2 || request.Method != http.MethodPost {
		http.Error(response, "gRPC requires HTTP/2 POST", http.StatusBadRequest)

		return
	}

	s.handleGRPC(response, request)
}

func (s *Server) deliverStream(message protocol.StreamMessage) error {
	switch message.Type {
	case protocol.StreamData, protocol.StreamCredit, protocol.StreamHeaders,
		protocol.StreamTrailers, protocol.StreamError, protocol.StreamCancel:
	default:
		return protocol.ErrStreamProtocol
	}

	s.mu.Lock()
	stream := s.streams[message.ID]
	oversized := protocol.MetadataSize(message.Headers) > protocol.MetadataLimit

	if stream != nil && oversized {
		delete(s.streams, message.ID)
	}

	if stream == nil {
		s.mu.Unlock()

		return nil
	}

	if oversized {
		// A late frame must not turn a stream-local limit into a tunnel failure.
		_ = stream.Deliver(protocol.NewStreamError(message.ID, "limit"))
		s.mu.Unlock()

		return nil
	}

	err := stream.Deliver(message)
	s.mu.Unlock()

	if err != nil {
		return fmt.Errorf("deliver stream message: %w", err)
	}

	return nil
}

func validateGRPCRequest(response http.ResponseWriter, request *http.Request) (time.Duration, string, bool) {
	if protocol.MetadataSize(request.Header) > protocol.MetadataLimit {
		grpcError(response, "8", "metadata limit reached")

		return 0, "", false
	}

	timeout, valid := parseGRPCTimeout(request.Header.Get("Grpc-Timeout"))
	if !valid {
		grpcError(response, "3", "invalid grpc timeout")

		return 0, "", false
	}

	path, err := normalizePath(request)
	if err != nil {
		http.Error(response, "bad target", http.StatusBadRequest)

		return 0, "", false
	}

	return timeout, path, true
}

func (s *Server) grpcContext(
	ctx context.Context, started time.Time, timeout time.Duration,
) (context.Context, context.CancelFunc) {
	if s.cfg.GRPCStreamTimeout > 0 && (timeout == 0 || s.cfg.GRPCStreamTimeout < timeout) {
		timeout = s.cfg.GRPCStreamTimeout
	}

	if timeout > 0 {
		return context.WithDeadline(ctx, started.Add(timeout))
	}

	return ctx, func() {}
}

func sendGRPCMessage(ctx context.Context, writer *protocol.Writer, message protocol.StreamMessage) error {
	control := message.Type != protocol.StreamData
	if control && message.Type != protocol.StreamCredit {
		ctx = context.WithoutCancel(ctx)
	}

	ctx, cancel := context.WithTimeout(ctx, grpcSendTimeout)
	defer cancel()

	err := writer.Send(ctx, message, control)
	if err != nil {
		return fmt.Errorf("send gRPC message: %w", err)
	}

	return nil
}

func (s *Server) handleGRPC(response http.ResponseWriter, request *http.Request) {
	started := time.Now()
	timeout, path, valid := validateGRPCRequest(response, request)

	if !valid {
		return
	}

	s.startGRPC(response, request, started, timeout, path)
}

func (s *Server) startGRPC(
	response http.ResponseWriter, request *http.Request, started time.Time, timeout time.Duration, path string,
) {
	s.mu.Lock()
	active := s.tunnel

	if active == nil {
		s.mu.Unlock()
		grpcError(response, "14", "tunnel unavailable")

		return
	}

	if len(s.streams) >= s.cfg.GRPCMaxStreams {
		s.mu.Unlock()
		s.cfg.Log.Warn("grpc_stream_rejected", "reason", "stream_limit")
		grpcError(response, "8", "stream limit reached")

		return
	}

	s.seq++
	streamID := fmt.Sprintf("stream_%d", s.seq)
	send := func(ctx context.Context, message protocol.StreamMessage) error {
		return sendGRPCMessage(ctx, active.writer, message)
	}
	streamCtx, cancelStream := s.grpcContext(request.Context(), started, timeout)

	defer cancelStream()

	stream, reserveErr := protocol.NewBudgetedStream(
		streamCtx, streamID, 0, true, s.cfg.GRPCIdleTimeout, send, s.budget,
	)
	if reserveErr != nil {
		s.mu.Unlock()
		grpcError(response, "8", "stream limit reached")

		return
	}

	s.streams[streamID] = stream
	s.mu.Unlock()

	completed := false
	defer func(ctx context.Context) {
		s.closeGRPCStream(ctx, stream, completed, send)
	}(request.Context())

	open := s.grpcOpenMessage(streamCtx, request, streamID, path)

	err := send(request.Context(), *open)
	if err != nil {
		grpcError(response, "14", "tunnel unavailable")

		return
	}

	go s.forwardGRPCRequest(request.Context(), request, stream, send)

	completed = writeGRPCResponse(response, request, stream)
}

func (s *Server) closeGRPCStream(
	ctx context.Context, stream *protocol.Stream, completed bool, send func(context.Context, protocol.StreamMessage) error,
) {
	stream.Close()
	s.mu.Lock()
	delete(s.streams, stream.ID)
	s.mu.Unlock()

	if !completed {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		cancelMessage := new(protocol.StreamMessage)
		cancelMessage.Type = protocol.StreamCancel
		cancelMessage.ID = stream.ID
		_ = send(ctx, *cancelMessage)

		cancel()
	}
}

func (s *Server) grpcOpenMessage(
	ctx context.Context, request *http.Request, streamID, path string,
) *protocol.StreamMessage {
	headers := httputil.CloneHeader(request.Header)
	httputil.StripHopByHop(headers)
	headers["X-Forwarded-Host"] = []string{request.Host}
	headers["X-Forwarded-Proto"] = []string{s.public.Scheme}
	headers["X-Forwarded-For"] = []string{httputil.RemoteIP(request.RemoteAddr)}

	if deadline, ok := ctx.Deadline(); ok {
		headers["Grpc-Timeout"] = []string{formatGRPCTimeout(time.Until(deadline))}
	}

	open := new(protocol.StreamMessage)
	open.Type = protocol.StreamOpen
	open.ID = streamID
	open.Method = request.Method
	open.Path = path
	open.Authority = request.Host
	open.Headers = headers
	open.Credit = protocol.StreamWindow
	open.Trailers = httputil.CloneHeader(request.Trailer)

	return open
}

func (s *Server) forwardGRPCRequest(
	ctx context.Context, request *http.Request, stream *protocol.Stream,
	send func(context.Context, protocol.StreamMessage) error,
) {
	_, copyErr := io.CopyBuffer(stream, request.Body, make([]byte, protocol.StreamChunk))
	if copyErr != nil {
		if _, ok := errors.AsType[*protocol.BudgetExhaustedError](copyErr); ok {
			s.mu.Lock()
			delete(s.streams, stream.ID)
			_ = stream.Deliver(protocol.NewStreamError(stream.ID, "limit"))
			s.mu.Unlock()
		}

		return
	}

	if protocol.MetadataSize(request.Trailer) > protocol.MetadataLimit {
		s.mu.Lock()
		delete(s.streams, stream.ID)
		_ = stream.Deliver(protocol.NewStreamError(stream.ID, "limit"))
		s.mu.Unlock()

		return
	}

	end := new(protocol.StreamMessage)
	end.Type = protocol.StreamEnd
	end.ID = stream.ID
	end.Headers = httputil.CloneHeader(request.Trailer)
	_ = send(ctx, *end)
}

func writeGRPCResponse(response http.ResponseWriter, request *http.Request, stream *protocol.Stream) bool {
	select {
	case event := <-stream.Events:
		if event.Type != protocol.StreamHeaders {
			grpcError(response, streamErrorStatus(event.Error), "origin unavailable")

			return false
		}

		for key, values := range event.Headers {
			for _, value := range values {
				response.Header().Add(key, value)
			}
		}

		response.WriteHeader(event.Status)

		if flusher, ok := response.(http.Flusher); ok {
			flusher.Flush()
		}

		return writeGRPCBody(response, stream)
	case <-stream.Done():
		if request.Context().Err() == nil {
			status := "14"
			if errors.Is(stream.Err(), context.DeadlineExceeded) {
				status = "4"
			}

			grpcError(response, status, "stream unavailable")
		}
	case <-request.Context().Done():
	}

	return false
}

func writeGRPCBody(response http.ResponseWriter, stream *protocol.Stream) bool {
	_, copyErr := io.CopyBuffer(flushWriter{response}, stream, make([]byte, protocol.StreamChunk))

	select {
	case trailers := <-stream.Events:
		if trailers.Type != protocol.StreamTrailers {
			response.Header().Set(http.TrailerPrefix+"Grpc-Status", streamErrorStatus(trailers.Error))

			return false
		}

		for key, values := range trailers.Headers {
			for _, value := range values {
				response.Header().Add(http.TrailerPrefix+key, value)
			}
		}

		return true
	default:
		if copyErr != nil {
			status := "14"
			if errors.Is(stream.Err(), context.DeadlineExceeded) {
				status = "4"
			}

			response.Header().Set(http.TrailerPrefix+"Grpc-Status", status)
		}

		return false
	}
}

func streamErrorStatus(reason string) string {
	switch reason {
	case "deadline":
		return "4"
	case "limit":
		return "8"
	case "bad_response", "bad_path", "bad_request":
		return "13"
	default:
		return "14"
	}
}

func parseGRPCTimeout(value string) (time.Duration, bool) {
	if value == "" {
		return 0, true
	}

	if len(value) < 2 || len(value) > 9 {
		return 0, false
	}

	amount, err := strconv.ParseUint(value[:len(value)-1], 10, 32)
	if err != nil {
		return 0, false
	}

	units := map[byte]time.Duration{
		'H': time.Hour, 'M': time.Minute, 'S': time.Second,
		'm': time.Millisecond, 'u': time.Microsecond, 'n': time.Nanosecond,
	}
	unit, ok := units[value[len(value)-1]]

	if !ok {
		return 0, false
	}

	if int64(amount) > (1<<63-1)/int64(unit) {
		return time.Duration(1<<63 - 1), true
	}

	if amount == 0 {
		return time.Nanosecond, true
	}

	return time.Duration(amount) * unit, true
}

func formatGRPCTimeout(timeout time.Duration) string {
	for _, unit := range []struct {
		duration time.Duration
		suffix   string
	}{{time.Nanosecond, "n"}, {time.Microsecond, "u"}, {time.Millisecond, "m"},
		{time.Second, "S"}, {time.Minute, "M"}, {time.Hour, "H"}} {
		n := timeout / unit.duration
		if n <= maxGRPCTimeoutValue {
			return strconv.FormatInt(max(int64(n), 0), 10) + unit.suffix
		}
	}

	return "99999999H"
}

type flushWriter struct{ http.ResponseWriter }

func (w flushWriter) Write(p []byte) (int, error) {
	written, err := w.ResponseWriter.Write(p)
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}

	if err != nil {
		return written, fmt.Errorf("write gRPC response: %w", err)
	}

	return written, nil
}
