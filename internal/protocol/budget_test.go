package protocol_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/protocol"
)

func TestByteBudgetReservations(t *testing.T) {
	t.Parallel()

	budget := protocol.NewByteBudget(10)
	first, err := budget.TryReserve(6)
	require.NoError(t, err)
	assert.Equal(t, int64(6), budget.Used())

	_, err = budget.TryReserve(5)

	var exhausted *protocol.BudgetExhaustedError
	require.ErrorAs(t, err, &exhausted)
	assert.Equal(t, int64(4), exhausted.Available)

	_, err = budget.TryReserve(-1)
	require.Error(t, err)
	assert.Equal(t, int64(6), budget.Used())

	second, err := budget.TryReserve(4)
	require.NoError(t, err)
	assert.Equal(t, int64(10), budget.Used())
	first.Release()
	first.Release()
	assert.Equal(t, int64(4), budget.Used())
	second.Release()
	assert.Zero(t, budget.Used())
}

func TestByteBudgetConcurrentRelease(t *testing.T) {
	t.Parallel()

	budget := protocol.NewByteBudget(1)
	reservation, err := budget.TryReserve(1)
	require.NoError(t, err)

	var waitGroup sync.WaitGroup

	for range 100 {
		waitGroup.Go(reservation.Release)
	}

	waitGroup.Wait()
	assert.Zero(t, budget.Used())
}

func TestByteBudgetConcurrentReservations(t *testing.T) {
	t.Parallel()

	const workers = 100

	budget := protocol.NewByteBudget(workers)

	var waitGroup sync.WaitGroup

	reservations := make(chan *protocol.ByteReservation, workers)
	for range workers {
		waitGroup.Go(func() {
			reservation, err := budget.TryReserve(1)
			if err == nil {
				reservations <- reservation
			}
		})
	}

	waitGroup.Wait()
	close(reservations)
	assert.Equal(t, int64(workers), budget.Used())

	for reservation := range reservations {
		reservation.Release()
	}

	assert.Zero(t, budget.Used())
}

func TestByteBudgetCancellationCleanup(t *testing.T) {
	t.Parallel()

	budget := protocol.NewByteBudget(8)
	reservation, err := budget.TryReserve(8)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		defer reservation.Release()

		<-ctx.Done()
	}()

	cancel()
	<-done
	assert.Zero(t, budget.Used())
	next, err := budget.TryReserve(8)
	require.NoError(t, err)
	next.Release()
}

func TestByteBudgetTransferredLeaseOutlivesCancellation(t *testing.T) {
	t.Parallel()

	budget := protocol.NewByteBudget(8)
	lease, err := budget.TryReserve(8)
	require.NoError(t, err)

	queue := make(chan *protocol.ByteReservation, 1)
	queue <- lease

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	assert.Equal(t, int64(8), budget.Used())
	_, err = budget.TryReserve(1)
	require.Error(t, err)

	workerLease := <-queue
	workerLease.Release()
	assert.Zero(t, budget.Used())
}

func TestByteBudgetConcurrentExhaustion(t *testing.T) {
	t.Parallel()

	const (
		workers = 100
		limit   = 7
	)

	budget := protocol.NewByteBudget(limit)
	reservations := make(chan *protocol.ByteReservation, workers)

	var waitGroup sync.WaitGroup
	for range workers {
		waitGroup.Go(func() {
			reservation, err := budget.TryReserve(1)
			if err == nil {
				reservations <- reservation
			}
		})
	}

	waitGroup.Wait()
	close(reservations)
	assert.Equal(t, int64(limit), budget.Used())
	assert.Len(t, reservations, limit)

	for reservation := range reservations {
		reservation.Release()
	}

	assert.Zero(t, budget.Used())
}

func TestByteBudgetZeroAndNegativeLimits(t *testing.T) {
	t.Parallel()

	for _, limit := range []int64{0, -1} {
		budget := protocol.NewByteBudget(limit)
		_, err := budget.TryReserve(1)
		require.Error(t, err)
		reservation, err := budget.TryReserve(0)
		require.NoError(t, err)
		reservation.Release()
		assert.Zero(t, budget.Used())
	}
}
