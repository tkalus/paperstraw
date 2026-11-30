package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"strings"
	"sync"
	"time"

	"tkalus.dev/paperstraw/internal/httputil"
	"tkalus.dev/paperstraw/internal/protocol"
)

type clientStreams struct {
	mu      sync.Mutex
	streams map[string]*protocol.Stream
}

const streamSendTimeout = 5 * time.Second

func newClientStreams() *clientStreams {
	streams := new(clientStreams)
	streams.streams = make(map[string]*protocol.Stream)

	return streams
}

func (s *clientStreams) deliver(message protocol.StreamMessage) error {
	s.mu.Lock()
	stream := s.streams[message.ID]
	s.mu.Unlock()

	if stream == nil {
		return nil
	}

	err := stream.Deliver(message)
	if err != nil {
		return fmt.Errorf("deliver stream message: %w", err)
	}

	return nil
}

func sendStreamMessage(ctx context.Context, writer *protocol.Writer, frame protocol.StreamMessage) error {
	control := frame.Type != protocol.StreamData
	if control && frame.Type != protocol.StreamCredit {
		ctx = context.WithoutCancel(ctx)
	}

	ctx, cancel := context.WithTimeout(ctx, streamSendTimeout)
	defer cancel()

	err := writer.Send(ctx, frame, control)
	if err != nil {
		return fmt.Errorf("send stream message: %w", err)
	}

	return nil
}

func (s *clientStreams) close() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, stream := range s.streams {
		stream.Close()
	}
}

func (c *Client) openStream(
	ctx context.Context, writer *protocol.Writer,
	streams *clientStreams, message protocol.StreamMessage,
) error {
	if !validStreamOpen(message) {
		return protocol.ErrStreamProtocol
	}

	if protocol.MetadataSize(message.Headers) > protocol.MetadataLimit ||
		protocol.MetadataSize(message.Trailers) > protocol.MetadataLimit {
		c.cfg.Log.Warn("grpc_stream_rejected", "reason", "metadata_limit")

		return sendStreamMessage(ctx, writer, protocol.NewStreamError(message.ID, "limit"))
	}

	send := func(ctx context.Context, frame protocol.StreamMessage) error {
		return sendStreamMessage(ctx, writer, frame)
	}

	return c.startStream(ctx, streams, message, send)
}

func (c *Client) startStream(
	ctx context.Context, streams *clientStreams, message protocol.StreamMessage,
	send func(context.Context, protocol.StreamMessage) error,
) error {
	streams.mu.Lock()
	if _, exists := streams.streams[message.ID]; exists {
		streams.mu.Unlock()

		return protocol.ErrStreamProtocol
	}

	if len(streams.streams) >= c.cfg.GRPCMaxStreams {
		streams.mu.Unlock()
		c.cfg.Log.Warn("grpc_stream_rejected", "reason", "stream_limit")

		return send(ctx, protocol.NewStreamError(message.ID, "limit"))
	}

	streamCtx := ctx
	cancel := func() {}

	if c.cfg.GRPCStreamTimeout > 0 {
		streamCtx, cancel = context.WithTimeout(ctx, c.cfg.GRPCStreamTimeout)
	}

	stream, reserveErr := protocol.NewBudgetedStream(
		streamCtx, message.ID, message.Credit, false, c.cfg.GRPCIdleTimeout, send, c.budget,
	)
	if reserveErr != nil {
		cancel()
		streams.mu.Unlock()
		c.cfg.Log.Warn("grpc_stream_rejected", "reason", "data_budget")

		return send(ctx, protocol.NewStreamError(message.ID, "limit"))
	}

	streams.streams[message.ID] = stream
	streams.mu.Unlock()

	err := sendInitialCredit(ctx, message.ID, send)
	if err != nil {
		cancel()
		stream.Close()
		streams.mu.Lock()
		delete(streams.streams, message.ID)
		streams.mu.Unlock()

		return err
	}

	go c.runStream(ctx, streams, stream, message, cancel, send)

	return nil
}

func (c *Client) runStream(
	ctx context.Context, streams *clientStreams, stream *protocol.Stream, message protocol.StreamMessage,
	cancel context.CancelFunc, send func(context.Context, protocol.StreamMessage) error,
) {
	defer func() {
		cancel()
		stream.Close()
		streams.mu.Lock()
		delete(streams.streams, message.ID)
		streams.mu.Unlock()
	}()

	c.forwardStream(ctx, stream, message, send)
}

func sendInitialCredit(
	ctx context.Context, streamID string, send func(context.Context, protocol.StreamMessage) error,
) error {
	credit := new(protocol.StreamMessage)
	credit.Type = protocol.StreamCredit
	credit.ID = streamID
	credit.Credit = protocol.StreamWindow
	credit.Direction = protocol.RequestDirection

	return send(ctx, *credit)
}

func validStreamOpen(message protocol.StreamMessage) bool {
	return message.ID != "" && message.Method == http.MethodPost &&
		message.Credit >= 1 && message.Credit <= protocol.StreamWindow
}

func (c *Client) streamTransport() *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	protocols.SetUnencryptedHTTP2(true)

	transport := new(http.Transport)
	transport.Protocols = protocols
	transport.DisableCompression = true

	if c.cfg.GRPCRootCAs != nil {
		transport.TLSClientConfig = new(tls.Config)
		transport.TLSClientConfig.RootCAs = c.cfg.GRPCRootCAs
		transport.TLSClientConfig.MinVersion = tls.VersionTLS12
	}

	return transport
}

func (c *Client) forwardStream(
	ctx context.Context, stream *protocol.Stream, message protocol.StreamMessage,
	send func(context.Context, protocol.StreamMessage) error,
) {
	target, err := c.targetURL(message.Path)
	if err != nil {
		_ = send(ctx, protocol.NewStreamError(message.ID, "bad_path"))

		return
	}

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Closing a stream on cancellation also stops the upstream HTTP/2 request.
	go func() {
		<-stream.Done()
		cancel()
	}()

	trailers := http.Header(httputil.CloneHeader(http.Header(message.Trailers)))
	body := new(trailerReader)
	body.stream = stream
	body.trailers = trailers

	request, err := http.NewRequestWithContext(streamCtx, message.Method, target.String(), io.NopCloser(body))
	if err != nil {
		_ = send(ctx, protocol.NewStreamError(message.ID, "bad_request"))

		return
	}

	request.Header = http.Header(httputil.CloneHeader(http.Header(message.Headers)))
	request.Trailer = trailers
	httputil.StripHopByHop(request.Header)
	request.Header.Set("TE", "trailers")

	if c.cfg.PreserveHost {
		request.Host = message.Authority
	}

	transport := c.streamTransport()
	defer transport.CloseIdleConnections()

	response, err := transport.RoundTrip(request)
	if err != nil {
		if errors.Is(stream.Err(), context.DeadlineExceeded) {
			_ = send(ctx, protocol.NewStreamError(message.ID, "deadline"))
		} else if !errors.Is(err, context.Canceled) {
			c.cfg.Log.Warn("grpc_origin_failure", "reason", "connection")

			_ = send(ctx, protocol.NewStreamError(message.ID, "origin_unavailable"))
		}

		return
	}

	defer func() { _ = response.Body.Close() }()

	c.forwardStreamResponse(ctx, stream, message.ID, response, send)
}

func (c *Client) forwardStreamResponse(
	ctx context.Context, stream *protocol.Stream, streamID string, response *http.Response,
	send func(context.Context, protocol.StreamMessage) error,
) {
	if !validGRPCResponse(response) {
		c.cfg.Log.Warn("grpc_origin_failure", "reason", "bad_response")

		_ = send(ctx, protocol.NewStreamError(streamID, "bad_response"))

		return
	}

	headers := httputil.CloneHeader(response.Header)
	httputil.StripHopByHop(headers)

	if protocol.MetadataSize(headers) > protocol.MetadataLimit {
		c.cfg.Log.Warn("grpc_origin_failure", "reason", "metadata_limit")

		_ = send(ctx, protocol.NewStreamError(streamID, "limit"))

		return
	}

	headerMessage := new(protocol.StreamMessage)
	headerMessage.Type = protocol.StreamHeaders
	headerMessage.ID = streamID
	headerMessage.Status = response.StatusCode
	headerMessage.Headers = headers

	err := send(ctx, *headerMessage)
	if err != nil {
		return
	}

	_, err = io.CopyBuffer(stream, response.Body, make([]byte, protocol.StreamChunk))
	if err != nil {
		reason := "origin_read"
		if errors.Is(stream.Err(), context.DeadlineExceeded) {
			reason = "deadline"
		} else if _, ok := errors.AsType[*protocol.BudgetExhaustedError](err); ok {
			reason = "limit"
		}

		_ = send(ctx, protocol.NewStreamError(streamID, reason))

		return
	}

	c.forwardStreamTrailers(ctx, streamID, response, send)
}

func validGRPCResponse(response *http.Response) bool {
	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	mediaType = strings.ToLower(mediaType)

	return response.ProtoMajor == 2 && response.StatusCode == http.StatusOK && err == nil &&
		(mediaType == "application/grpc" || strings.HasPrefix(mediaType, "application/grpc+"))
}

func (c *Client) forwardStreamTrailers(
	ctx context.Context, streamID string, response *http.Response,
	send func(context.Context, protocol.StreamMessage) error,
) {
	if protocol.MetadataSize(response.Trailer) > protocol.MetadataLimit {
		c.cfg.Log.Warn("grpc_origin_failure", "reason", "metadata_limit")

		_ = send(ctx, protocol.NewStreamError(streamID, "limit"))

		return
	}

	if response.Header.Get("Grpc-Status") == "" && response.Trailer.Get("Grpc-Status") == "" {
		c.cfg.Log.Warn("grpc_origin_failure", "reason", "bad_response")

		_ = send(ctx, protocol.NewStreamError(streamID, "bad_response"))

		return
	}

	trailerMessage := new(protocol.StreamMessage)
	trailerMessage.Type = protocol.StreamTrailers
	trailerMessage.ID = streamID
	trailerMessage.Headers = httputil.CloneHeader(response.Trailer)
	_ = send(ctx, *trailerMessage)
}

type trailerReader struct {
	stream   *protocol.Stream
	trailers http.Header
	ended    bool
}

func (r *trailerReader) Read(data []byte) (int, error) {
	if r.ended {
		return 0, io.EOF
	}

	count, err := r.stream.Read(data)
	if !errors.Is(err, io.EOF) {
		if err != nil {
			return count, fmt.Errorf("read stream: %w", err)
		}

		return count, nil
	}

	select {
	case event := <-r.stream.Events:
		if event.Type != protocol.StreamEnd || protocol.MetadataSize(event.Headers) > protocol.MetadataLimit {
			return count, protocol.ErrStreamProtocol
		}

		maps.Copy(r.trailers, event.Headers)
	default:
		return count, protocol.ErrStreamProtocol
	}

	r.ended = true

	return count, io.EOF
}
