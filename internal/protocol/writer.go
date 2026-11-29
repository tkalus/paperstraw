package protocol

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const writerQueueSize = 256
const writerTimeout = 5 * time.Second
const controlBurst = 8

var ErrWriterClosed = errors.New("tunnel writer closed")

type writeItem struct {
	message any
	done    <-chan struct{}
	result  chan error
	lease   *ByteReservation
}

// Writer serializes tunnel messages and gives control messages priority.
type Writer struct {
	control chan writeItem
	data    chan writeItem
	done    <-chan struct{}
	budget  *ByteBudget
	mu      sync.RWMutex
	closed  bool
}

// NewWriter creates a writer. Pass the endpoint's shared budget to limit stream data.
func NewWriter(ctx context.Context, write func(context.Context, any) error, budgets ...*ByteBudget) *Writer {
	ctx, cancel := context.WithCancel(ctx)
	writer := new(Writer)
	writer.control = make(chan writeItem, writerQueueSize)
	writer.data = make(chan writeItem, writerQueueSize)

	writer.done = ctx.Done()
	if len(budgets) > 0 {
		writer.budget = budgets[0]
	}

	go func() {
		defer func() {
			cancel()
			writer.shutdown()
		}()

		writer.run(ctx, write)
	}()

	return writer
}

// Pending reports the number of queued messages.
func (w *Writer) Pending() int { return len(w.control) + len(w.data) }

func (w *Writer) Send(ctx context.Context, message any, control bool) error {
	item, err := w.prepareItem(ctx, message)
	if err != nil {
		return err
	}

	err = w.enqueue(ctx, item, control)
	if err != nil {
		return err
	}

	select {
	case err := <-item.result:
		return err
	case <-ctx.Done():
		return fmt.Errorf("wait for tunnel message: %w", ctx.Err())
	case <-w.done:
		return ErrWriterClosed
	}
}

func (w *Writer) prepareItem(ctx context.Context, message any) (*writeItem, error) {
	item := new(writeItem)

	switch frame := message.(type) {
	case StreamMessage:
		if w.budget != nil && len(frame.Data) > 0 {
			lease, err := w.budget.TryReserve(int64(len(frame.Data)))
			if err != nil {
				return nil, fmt.Errorf("reserve stream data: %w", err)
			}

			item.lease = lease
		}

		frame.Data = bytes.Clone(frame.Data)
		message = frame
	case Fragment:
		frame.Data = bytes.Clone(frame.Data)
		message = frame
	}

	item.message = message
	item.done = ctx.Done()
	item.result = make(chan error, 1)

	return item, nil
}

func (w *Writer) enqueue(ctx context.Context, item *writeItem, control bool) error {
	queue := w.data
	if control {
		queue = w.control
	}

	w.mu.RLock()

	if w.closed {
		w.mu.RUnlock()
		item.release()

		return ErrWriterClosed
	}

	select {
	case queue <- *item:
		w.mu.RUnlock()
	case <-ctx.Done():
		w.mu.RUnlock()
		item.release()

		return fmt.Errorf("enqueue tunnel message: %w", ctx.Err())
	case <-w.done:
		w.mu.RUnlock()
		item.release()

		return ErrWriterClosed
	}

	return nil
}

func (item *writeItem) release() {
	if item.lease != nil {
		item.lease.Release()
	}
}

func (w *Writer) shutdown() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.closed = true
	for _, queue := range []chan writeItem{w.control, w.data} {
		for {
			select {
			case item := <-queue:
				item.release()
			default:
				goto drained
			}
		}

	drained:
	}
}

func (w *Writer) run(ctx context.Context, write func(context.Context, any) error) {
	burst := 0

	for {
		var item writeItem

		if burst >= controlBurst {
			select {
			case item = <-w.data:
				burst = 0

				if !w.write(ctx, item, write) {
					return
				}

				continue
			default:
			}
		}

		var ok bool

		item, burst, ok = w.next(ctx, burst)
		if !ok {
			return
		}

		if !w.write(ctx, item, write) {
			return
		}
	}
}

func (w *Writer) next(ctx context.Context, burst int) (writeItem, int, bool) {
	var empty writeItem

	select {
	case <-ctx.Done():
		return empty, burst, false
	case item := <-w.control:
		return item, burst + 1, true
	default:
		select {
		case <-ctx.Done():
			return empty, burst, false
		case item := <-w.control:
			return item, burst + 1, true
		case item := <-w.data:
			return item, 0, true
		}
	}
}

func (w *Writer) write(ctx context.Context, item writeItem, write func(context.Context, any) error) bool {
	defer item.release()

	select {
	case <-item.done:
		return true
	default:
	}

	writeCtx, cancel := context.WithTimeout(ctx, writerTimeout)
	err := write(writeCtx, item.message)

	cancel()

	item.result <- err

	return err == nil
}
