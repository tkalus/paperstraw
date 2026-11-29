package protocol_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/protocol"
)

func TestWriterPrioritizesControlMessages(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	started := make(chan struct{})
	release := make(chan struct{})
	written := make(chan string, 3)

	writer := protocol.NewWriter(ctx, func(_ context.Context, message any) error {
		value, ok := message.(string)
		if !ok {
			return protocol.ErrStreamProtocol
		}

		if value == "first" {
			close(started)
			<-release
		}

		written <- value

		return nil
	})
	go func() { _ = writer.Send(ctx, "first", false) }()

	<-started

	go func() { _ = writer.Send(ctx, "data", false) }()
	go func() { _ = writer.Send(ctx, "control", true) }()

	require.Eventually(t, func() bool { return writer.Pending() == 2 }, time.Second, time.Millisecond)
	close(release)
	require.Equal(t, "first", <-written)
	require.Equal(t, "control", <-written)
	require.Equal(t, "data", <-written)
}

func TestWriterDoesNotStarveData(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	started := make(chan struct{})
	release := make(chan struct{})
	written := make(chan string, 20)

	writer := protocol.NewWriter(ctx, func(_ context.Context, message any) error {
		value, ok := message.(string)
		if !ok {
			return protocol.ErrStreamProtocol
		}

		if value == "first" {
			close(started)
			<-release
		}

		written <- value

		return nil
	})
	go func() { _ = writer.Send(ctx, "first", false) }()

	<-started

	for range 12 {
		go func() { _ = writer.Send(ctx, "control", true) }()
	}

	go func() { _ = writer.Send(ctx, "data", false) }()

	require.Eventually(t, func() bool { return writer.Pending() == 13 }, time.Second, time.Millisecond)
	close(release)
	require.Equal(t, "first", <-written)

	var gotData bool

	for range 9 {
		if <-written == "data" {
			gotData = true
		}
	}

	require.True(t, gotData)
}
