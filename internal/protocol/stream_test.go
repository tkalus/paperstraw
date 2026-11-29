package protocol_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/protocol"
)

func TestStreamRejectsOutOfOrderAndUncreditedData(t *testing.T) {
	t.Parallel()

	send := func(context.Context, protocol.StreamMessage) error { return nil }
	stream := protocol.NewStream(context.Background(), "one", 0, true, 0, send)

	defer stream.Close()

	message := new(protocol.StreamMessage)
	message.Type = protocol.StreamData
	message.ID = "one"
	message.Direction = protocol.ResponseDirection
	message.Data = []byte("before headers")
	require.ErrorIs(t, stream.Deliver(*message), protocol.ErrStreamProtocol)

	message.Type = protocol.StreamHeaders
	message.Status = 200
	message.Data = nil
	require.NoError(t, stream.Deliver(*message))

	message.Type = protocol.StreamData
	message.Data = make([]byte, protocol.StreamChunk+1)
	require.ErrorIs(t, stream.Deliver(*message), protocol.ErrStreamProtocol)

	message.Type = protocol.StreamCredit
	message.Direction = protocol.RequestDirection
	message.Credit = protocol.StreamWindow + 1
	message.Data = nil
	require.ErrorIs(t, stream.Deliver(*message), protocol.ErrStreamProtocol)
}

func TestIdleStreamTimesOut(t *testing.T) {
	t.Parallel()

	send := func(context.Context, protocol.StreamMessage) error { return nil }
	stream := protocol.NewStream(context.Background(), "idle", 0, true, 20*time.Millisecond, send)

	defer stream.Close()

	select {
	case <-stream.Done():
		require.ErrorIs(t, stream.Err(), context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("idle stream did not stop")
	}
}

func TestStreamEnforcesReceiveWindow(t *testing.T) {
	t.Parallel()

	send := func(context.Context, protocol.StreamMessage) error { return nil }
	stream := protocol.NewStream(context.Background(), "window", 0, false, 0, send)

	defer stream.Close()

	message := new(protocol.StreamMessage)
	message.Type = protocol.StreamData
	message.ID = "window"
	message.Direction = protocol.RequestDirection

	message.Data = make([]byte, protocol.StreamChunk)
	for range protocol.StreamWindow / protocol.StreamChunk {
		require.NoError(t, stream.Deliver(*message))
	}

	require.ErrorIs(t, stream.Deliver(*message), protocol.ErrStreamProtocol)
}

func TestStreamReceiveBudgetReleasedOnClose(t *testing.T) {
	t.Parallel()

	budget := protocol.NewByteBudget(protocol.StreamWindow)
	send := func(context.Context, protocol.StreamMessage) error { return nil }
	stream, err := protocol.NewBudgetedStream(t.Context(), "first", 0, false, 0, send, budget)
	require.NoError(t, err)
	require.EqualValues(t, protocol.StreamWindow, budget.Used())

	_, err = protocol.NewBudgetedStream(t.Context(), "second", 0, false, 0, send, budget)

	var exhausted *protocol.BudgetExhaustedError
	require.ErrorAs(t, err, &exhausted)

	stream.Close()
	stream.Close()
	require.Zero(t, budget.Used())

	next, err := protocol.NewBudgetedStream(t.Context(), "third", 0, false, 0, send, budget)
	require.NoError(t, err)
	next.Close()
	require.Zero(t, budget.Used())
}
