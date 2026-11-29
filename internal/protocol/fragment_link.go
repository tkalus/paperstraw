package protocol

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

const fragmentSlots = 64
const fragmentAck = "fragment_ack"

// FragmentLink manages fragmented buffered messages for one tunnel connection.
type FragmentLink struct {
	writer   *Writer
	receiver *FragmentReassembler
	mu       sync.Mutex
	senders  map[string]*FragmentSender
	acks     map[string]chan struct{}
	timers   map[string]*time.Timer
	closed   bool
	timeout  time.Duration
	done     chan struct{}
}

func fragmentLinkKey(kind, id string) string { return kind + "\x00" + id }

// NewFragmentLink reserves at most one maximum-sized envelope per connection.
func NewFragmentLink(writer *Writer, maxBytes int, timeout time.Duration) (*FragmentLink, error) {
	receiver, err := NewFragmentReassembler(maxBytes, fragmentSlots)
	if err != nil {
		return nil, fmt.Errorf("create fragment receiver: %w", err)
	}

	link := new(FragmentLink)
	link.writer = writer
	link.receiver = receiver
	link.senders = make(map[string]*FragmentSender)
	link.acks = make(map[string]chan struct{})
	link.timers = make(map[string]*time.Timer)
	link.timeout = timeout
	link.done = make(chan struct{})

	return link, nil
}

// Send announces an envelope, waits for admission, then schedules each chunk.
func (l *FragmentLink) Send(ctx context.Context, message any) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode buffered envelope: %w", err)
	}

	sender, err := NewFragmentSender(data, len(data))
	if err != nil {
		return fmt.Errorf("prepare fragments: %w", err)
	}

	start, _ := sender.Next()
	key := fragmentLinkKey(start.Kind, start.ID)

	l.mu.Lock()
	if l.closed || l.senders[key] != nil {
		l.mu.Unlock()

		return ErrFragmentClosed
	}

	l.senders[key] = sender
	ack := make(chan struct{}, 1)
	l.acks[key] = ack

	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		delete(l.senders, key)
		delete(l.acks, key)
		l.mu.Unlock()
	}()

	err = l.writer.Send(ctx, start, false)
	if err != nil {
		abortFragmentSender(ctx, l, sender)

		return fmt.Errorf("send fragment start: %w", err)
	}

	return sendFragmentChunks(ctx, l, sender, ack)
}

func sendFragmentChunks(ctx context.Context, link *FragmentLink, sender *FragmentSender, ack <-chan struct{}) error {
	for {
		switch sender.State() {
		case FragmentSenderReady:
			err := sendNextFragment(ctx, link, sender, ack)
			if err != nil {
				return err
			}
		case FragmentSenderDone:
			return nil
		case FragmentSenderRejected:
			return ErrFragmentCapacity
		case FragmentSenderAborted:
			return ErrFragmentClosed
		case FragmentSenderStart, FragmentSenderWaiting:
			err := waitFragmentAdmission(ctx, link, sender)
			if err != nil {
				return err
			}
		}
	}
}

func waitFragmentAdmission(ctx context.Context, link *FragmentLink, sender *FragmentSender) error {
	select {
	case <-ctx.Done():
		abortFragmentSender(ctx, link, sender)

		return fmt.Errorf("wait for fragment admission: %w", ctx.Err())
	case <-sender.Wake():
		return nil
	case <-link.done:
		return ErrFragmentClosed
	}
}

func sendNextFragment(ctx context.Context, link *FragmentLink, sender *FragmentSender, ack <-chan struct{}) error {
	frame, ok := sender.Next()
	if !ok {
		return nil
	}

	err := link.writer.Send(ctx, frame, false)
	if err != nil {
		abortFragmentSender(ctx, link, sender)

		return fmt.Errorf("send fragment data: %w", err)
	}

	return waitFragmentAck(ctx, link, sender, ack)
}

func waitFragmentAck(ctx context.Context, link *FragmentLink, sender *FragmentSender, ack <-chan struct{}) error {
	for {
		select {
		case <-ack:
			return nil
		case <-sender.Wake():
			if sender.State() == FragmentSenderAborted {
				return ErrFragmentClosed
			}
		case <-ctx.Done():
			abortFragmentSender(ctx, link, sender)

			return fmt.Errorf("wait for fragment acknowledgement: %w", ctx.Err())
		case <-link.done:
			return ErrFragmentClosed
		}
	}
}

func abortFragmentSender(ctx context.Context, l *FragmentLink, sender *FragmentSender) {
	frame, ok := sender.Abort()
	if ok {
		sendFragmentControl(ctx, l, frame)
	}
}

func sendFragmentControl(ctx context.Context, l *FragmentLink, frame Fragment) {
	go func(ctx context.Context) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.timeout)
		defer cancel()

		_ = l.writer.Send(ctx, frame, true)
	}(ctx)
}

// Handle consumes a fragment without waiting on the tunnel writer.
func (l *FragmentLink) Handle(ctx context.Context, frame Fragment) ([]byte, error) {
	key := fragmentLinkKey(frame.Kind, frame.ID)

	handled, err := handleFragmentSenderControl(l, key, frame)
	if err != nil || handled {
		return nil, err
	}

	data, reply, err := l.receiver.Handle(frame)
	if err != nil {
		return nil, fmt.Errorf("handle fragment: %w", err)
	}

	if reply != nil {
		sendFragmentControl(ctx, l, *reply)

		if reply.Type == FragmentReady {
			l.mu.Lock()
			l.timers[key] = time.AfterFunc(l.timeout, func() { l.Cancel(ctx, frame.Kind, frame.ID) })
			l.mu.Unlock()
		}
	}

	if data != nil || frame.Type == FragmentAbort {
		stopFragmentTimer(l, key)
	}

	if frame.Type == FragmentData {
		ack := new(Fragment)
		ack.Type, ack.Kind, ack.ID = fragmentAck, frame.Kind, frame.ID
		sendFragmentControl(ctx, l, *ack)
	}

	return data, nil
}

func handleFragmentSenderControl(link *FragmentLink, key string, frame Fragment) (bool, error) {
	switch frame.Type {
	case fragmentAck:
		link.mu.Lock()
		ack := link.acks[key]
		link.mu.Unlock()

		if ack != nil {
			select {
			case ack <- struct{}{}:
			default:
			}
		}

		return true, nil
	case FragmentReady, FragmentReject:
		link.mu.Lock()
		sender := link.senders[key]
		link.mu.Unlock()

		if sender == nil {
			return true, nil
		}

		return true, sender.Handle(frame)
	case FragmentAbort:
		link.mu.Lock()
		sender := link.senders[key]
		link.mu.Unlock()

		if sender != nil {
			err := sender.Handle(frame)
			if err != nil {
				return false, fmt.Errorf("handle fragment abort: %w", err)
			}
		}
	}

	return false, nil
}

func stopFragmentTimer(link *FragmentLink, key string) {
	link.mu.Lock()
	if timer := link.timers[key]; timer != nil {
		timer.Stop()
		delete(link.timers, key)
	}
	link.mu.Unlock()
}

// Release releases an assembled message once its contents have been consumed.
func (l *FragmentLink) Release(kind, id string) { l.receiver.Release(kind, id) }

// Cancel releases an incomplete inbound transfer and tells the sender to stop.
func (l *FragmentLink) Cancel(ctx context.Context, kind, id string) {
	stopFragmentTimer(l, fragmentLinkKey(kind, id))

	frame, ok := l.receiver.Abort(kind, id)
	if ok {
		sendFragmentControl(ctx, l, frame)
	}
}

// Close releases all connection-local reservations.
func (l *FragmentLink) Close() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()

		return
	}

	l.closed = true
	close(l.done)

	for _, timer := range l.timers {
		timer.Stop()
	}

	for _, sender := range l.senders {
		sender.Abort()
	}
	l.mu.Unlock()
	l.receiver.Close()
}

// IsFragment reports whether a tunnel message is part of this protocol.
func IsFragment(kind string) bool {
	switch kind {
	case FragmentStart, FragmentData, FragmentReady, FragmentReject, FragmentAbort, fragmentAck:
		return true
	default:
		return false
	}
}

// FragmentBudget converts a configured body limit into a bounded envelope budget.
func FragmentBudget(bodyLimit int64) int {
	limit := ReadLimit(bodyLimit)

	maxInt := int64(^uint(0) >> 1)
	if limit > maxInt {
		return int(maxInt)
	}

	return int(limit)
}
