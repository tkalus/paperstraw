package protocol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

const (
	StreamOpen        = "stream_open"
	StreamData        = "stream_data"
	StreamEnd         = "stream_end"
	StreamHeaders     = "stream_headers"
	StreamTrailers    = "stream_trailers"
	StreamCredit      = "stream_credit"
	StreamCancel      = "stream_cancel"
	StreamError       = "stream_error"
	RequestDirection  = "request"
	ResponseDirection = "response"

	StreamChunk   = 16 << 10
	StreamWindow  = 64 << 10
	MetadataLimit = 64 << 10
	eventCapacity = 4
)

var ErrStreamProtocol = errors.New("invalid stream protocol")

func MetadataSize(headers map[string][]string) int {
	size := 0

	for key, values := range headers {
		for _, value := range values {
			size += len(key) + len(value)
		}
	}

	return size
}

// StreamMessage carries stream lifecycle, data, and flow-control messages.
type StreamMessage struct {
	Type      string              `json:"type"`
	ID        string              `json:"id"`
	Method    string              `json:"method,omitempty"`
	Path      string              `json:"path,omitempty"`
	Authority string              `json:"authority,omitempty"`
	Headers   map[string][]string `json:"headers,omitempty"`
	Trailers  map[string][]string `json:"trailers,omitempty"`
	Status    int                 `json:"status,omitempty"`
	Data      []byte              `json:"data,omitempty"`
	Credit    int                 `json:"credit,omitempty"`
	Direction string              `json:"direction,omitempty"`
	Error     string              `json:"error,omitempty"`
}

func NewStreamError(streamID, reason string) StreamMessage {
	message := new(StreamMessage)
	message.Type = StreamError
	message.ID = streamID
	message.Error = reason

	return *message
}

// Stream provides bounded, independently progressing body flow in each direction.
type Stream struct {
	ID                string
	Events            chan StreamMessage
	done              <-chan struct{}
	err               func() error
	cancel            context.CancelFunc
	send              func(StreamMessage) error
	mu                sync.Mutex
	buffer            []byte
	head              int
	size              int
	credit            int
	granted           int
	ended             bool
	expectHeaders     bool
	headersSeen       bool
	inboundDirection  string
	outboundDirection string
	readWake          chan struct{}
	writeWake         chan struct{}
	activity          chan struct{}
	reservation       *ByteReservation
	closed            bool
}

func NewStream(parent context.Context, id string, initialCredit int, expectHeaders bool,
	idleTimeout time.Duration, send func(context.Context, StreamMessage) error) *Stream {
	ctx, cancel := context.WithCancelCause(parent)
	stream := new(Stream)
	stream.ID = id
	stream.Events = make(chan StreamMessage, eventCapacity)
	stream.done = ctx.Done()
	stream.err = func() error { return context.Cause(ctx) }
	stream.cancel = func() { cancel(context.Canceled) }
	stream.send = func(message StreamMessage) error { return send(ctx, message) }
	stream.buffer = make([]byte, StreamWindow)
	stream.credit = initialCredit
	stream.granted = StreamWindow
	stream.expectHeaders = expectHeaders
	stream.inboundDirection = RequestDirection
	stream.outboundDirection = ResponseDirection

	if expectHeaders {
		stream.inboundDirection = ResponseDirection
		stream.outboundDirection = RequestDirection
	}

	stream.readWake = make(chan struct{}, 1)
	stream.writeWake = make(chan struct{}, 1)
	stream.activity = make(chan struct{}, 1)

	if idleTimeout > 0 {
		go stream.watchIdle(ctx, idleTimeout, cancel)
	}

	return stream
}

// NewBudgetedStream reserves the receive ring before allocating it.
func NewBudgetedStream(parent context.Context, streamID string, initialCredit int, expectHeaders bool,
	idleTimeout time.Duration, send func(context.Context, StreamMessage) error,
	budget *ByteBudget,
) (*Stream, error) {
	reservation, err := budget.TryReserve(StreamWindow)
	if err != nil {
		return nil, fmt.Errorf("reserve stream receive buffer: %w", err)
	}

	stream := NewStream(parent, streamID, initialCredit, expectHeaders, idleTimeout, send)
	stream.reservation = reservation

	return stream, nil
}

func (s *Stream) Close() {
	s.cancel()
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.buffer = nil

		s.size = 0
		if s.reservation != nil {
			s.reservation.Release()
		}
	}
	s.mu.Unlock()
}

func (s *Stream) Done() <-chan struct{} { return s.done }

func (s *Stream) Err() error {
	err := s.err()
	if err != nil {
		return fmt.Errorf("stream: %w", err)
	}

	return nil
}

func signal(wake chan struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

// Deliver must never wait for an application consuming a stream. Callers must
// not mutate message metadata after delivery.
func (s *Stream) Deliver(message StreamMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	err := deliverLocked(s, message)
	if err != nil {
		return err
	}

	signal(s.readWake)
	signal(s.writeWake)

	if message.Type == StreamData || message.Type == StreamHeaders || message.Type == StreamTrailers {
		signal(s.activity)
	}

	return nil
}

func deliverLocked(stream *Stream, message StreamMessage) error {
	switch message.Type {
	case StreamData:
		return deliverData(stream, message)
	case StreamCredit:
		return deliverCredit(stream, message)
	case StreamEnd, StreamTrailers:
		return deliverEnd(stream, message)
	case StreamError:
		return deliverError(stream, message)
	case StreamHeaders:
		return deliverHeaders(stream, message)
	case StreamCancel:
		stream.cancel()
	default:
		return ErrStreamProtocol
	}

	return nil
}

func deliverData(stream *Stream, message StreamMessage) error {
	if message.Direction != stream.inboundDirection || stream.ended || (stream.expectHeaders && !stream.headersSeen) ||
		len(message.Data) == 0 || len(message.Data) > StreamChunk || len(message.Data) > stream.granted {
		return ErrStreamProtocol
	}

	stream.granted -= len(message.Data)
	tail := (stream.head + stream.size) % len(stream.buffer)
	first := copy(stream.buffer[tail:], message.Data)
	copy(stream.buffer, message.Data[first:])
	stream.size += len(message.Data)

	return nil
}

func deliverCredit(s *Stream, message StreamMessage) error {
	if message.Direction != s.outboundDirection || message.Credit <= 0 || message.Credit > StreamWindow-s.credit {
		return ErrStreamProtocol
	}

	s.credit += message.Credit

	return nil
}

func deliverEnd(stream *Stream, message StreamMessage) error {
	if stream.ended || (message.Type == StreamEnd && stream.expectHeaders) ||
		(message.Type == StreamTrailers && (!stream.expectHeaders || !stream.headersSeen)) {
		return ErrStreamProtocol
	}

	stream.ended = true

	return deliverEvent(stream, message)
}

func deliverError(stream *Stream, message StreamMessage) error {
	if stream.ended {
		return ErrStreamProtocol
	}

	stream.ended = true

	return deliverEvent(stream, message)
}

func deliverHeaders(stream *Stream, message StreamMessage) error {
	if !stream.expectHeaders || stream.headersSeen || stream.ended || message.Status < 100 || message.Status > 599 {
		return ErrStreamProtocol
	}

	stream.headersSeen = true

	return deliverEvent(stream, message)
}

func deliverEvent(s *Stream, message StreamMessage) error {
	select {
	case s.Events <- message:
		return nil
	default:
		return ErrStreamProtocol
	}
}

func (s *Stream) Read(data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}

	for {
		s.mu.Lock()
		count := min(len(data), s.size)

		if count > 0 {
			first := copy(data[:count], s.buffer[s.head:])
			copy(data[first:count], s.buffer[:count-first])
			s.head = (s.head + count) % len(s.buffer)
			s.size -= count
			s.granted += count
			s.mu.Unlock()
			signal(s.activity)

			message := new(StreamMessage)
			message.Type = StreamCredit
			message.ID = s.ID
			message.Credit = count
			message.Direction = s.inboundDirection

			err := s.send(*message)
			if err != nil {
				return count, err
			}

			return count, nil
		}

		ended := s.ended
		s.mu.Unlock()

		if ended {
			return 0, io.EOF
		}

		select {
		case <-s.done:
			return 0, s.Err()
		case <-s.readWake:
		}
	}
}

// Write requires a single writer per stream so frames retain their order.
func (s *Stream) Write(data []byte) (int, error) {
	written := 0

	for len(data) > 0 {
		s.mu.Lock()
		count := min(len(data), StreamChunk, s.credit)
		s.credit -= count
		s.mu.Unlock()

		if count == 0 {
			select {
			case <-s.done:
				return written, s.Err()
			case <-s.writeWake:
			}

			continue
		}

		message := new(StreamMessage)
		message.Type = StreamData
		message.ID = s.ID
		message.Data = data[:count]
		message.Direction = s.outboundDirection

		err := s.send(*message)
		if err != nil {
			return written, err
		}

		signal(s.activity)

		written += count
		data = data[count:]
	}

	return written, nil
}

func (s *Stream) watchIdle(ctx context.Context, timeout time.Duration, cancel context.CancelCauseFunc) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.activity:
			timer.Reset(timeout)
		case <-timer.C:
			cancel(context.DeadlineExceeded)

			return
		}
	}
}
