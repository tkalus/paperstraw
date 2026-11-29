package protocol_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/protocol"
)

func TestWriterOwnsStreamDataAfterCancellation(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	release := make(chan struct{})
	written := make(chan []byte, 1)
	writer := protocol.NewWriter(t.Context(), func(_ context.Context, message any) error {
		frame, ok := message.(protocol.StreamMessage)
		if !ok {
			return protocol.ErrStreamProtocol
		}

		close(started)
		<-release

		written <- frame.Data

		return nil
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	data := []byte("original")
	frame := new(protocol.StreamMessage)
	frame.Type = protocol.StreamData
	frame.Data = data
	result := make(chan error, 1)

	go func() { result <- writer.Send(ctx, *frame, false) }()

	<-started
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	copy(data, "modified")
	close(release)
	require.Equal(t, []byte("original"), <-written)
}

func TestWriterOwnsFragmentDataAfterCancellation(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	release := make(chan struct{})
	written := make(chan []byte, 1)
	writer := protocol.NewWriter(t.Context(), func(_ context.Context, message any) error {
		fragment, ok := message.(protocol.Fragment)
		if !ok {
			return protocol.ErrFragmentProtocol
		}

		close(started)
		<-release

		written <- fragment.Data

		return nil
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	envelope := make([]byte, 2*1024*1024)
	copy(envelope, "original")

	fragment := new(protocol.Fragment)
	fragment.Type = protocol.FragmentData
	fragment.Data = envelope[:8]
	result := make(chan error, 1)

	go func() { result <- writer.Send(ctx, *fragment, false) }()

	<-started
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	copy(envelope, "modified")
	close(release)

	data := <-written
	require.Equal(t, []byte("original"), data)
	require.Less(t, cap(data), len(envelope))
}

func TestWriterBudgetLifetime(t *testing.T) {
	t.Parallel()

	budget := protocol.NewByteBudget(16)

	parent, stop := context.WithCancel(t.Context())
	defer stop()

	started := make(chan struct{})
	release := make(chan struct{})
	writer := protocol.NewWriter(parent, func(_ context.Context, _ any) error {
		close(started)
		<-release

		return nil
	}, budget)
	ctx, cancel := context.WithCancel(t.Context())
	data := new(protocol.StreamMessage)
	data.Data = []byte("12345678")
	result := make(chan error, 1)

	go func() { result <- writer.Send(ctx, *data, false) }()

	<-started
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.EqualValues(t, 8, budget.Used())

	queued := make(chan error, 1)
	go func() { queued <- writer.Send(t.Context(), *data, false) }()

	require.Eventually(t, func() bool { return writer.Pending() == 1 }, time.Second, time.Millisecond)
	require.EqualValues(t, 16, budget.Used())

	err := writer.Send(t.Context(), *data, false)

	var exhausted *protocol.BudgetExhaustedError
	require.ErrorAs(t, err, &exhausted)
	stop()
	close(release)
	require.ErrorIs(t, <-queued, protocol.ErrWriterClosed)
	require.Eventually(t, func() bool { return budget.Used() == 0 }, time.Second, time.Millisecond)
}

func TestWriterFragmentDoesNotUseBudget(t *testing.T) {
	t.Parallel()

	budget := protocol.NewByteBudget(0)
	writer := protocol.NewWriter(t.Context(), func(_ context.Context, _ any) error {
		return nil
	}, budget)
	fragment := new(protocol.Fragment)
	fragment.Data = []byte("fragment")
	require.NoError(t, writer.Send(t.Context(), *fragment, false))
	require.Zero(t, budget.Used())
}
