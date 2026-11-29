package protocol

import (
	"fmt"
	"sync"
)

const DefaultStreamBudget = 64 << 20

// BudgetExhaustedError reports a reservation that exceeds available capacity.
type BudgetExhaustedError struct {
	Requested int64
	Available int64
}

// Error describes the failed reservation.
func (e *BudgetExhaustedError) Error() string {
	return fmt.Sprintf("byte budget exhausted: requested %d bytes, %d available", e.Requested, e.Available)
}

// ByteBudget limits the total bytes held by outstanding reservations.
// Its zero value permits only zero-byte reservations. It must not be copied.
type ByteBudget struct {
	mu   sync.Mutex
	max  int64
	used int64
}

// NewByteBudget creates a budget with the given maximum; negative limits are
// treated as zero.
func NewByteBudget(limit int64) *ByteBudget {
	if limit < 0 {
		limit = 0
	}

	return &ByteBudget{mu: sync.Mutex{}, max: limit, used: 0}
}

// TryReserve immediately reserves bytes if capacity is available. Negative
// sizes are rejected. Ownership of the returned lease can be transferred by
// passing its pointer; the final owner must release it, including on discard.
// Cancellation does not release a lease.
func (b *ByteBudget) TryReserve(size int64) (*ByteReservation, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if size < 0 || size > b.max-b.used {
		return nil, &BudgetExhaustedError{Requested: size, Available: b.max - b.used}
	}

	b.used += size

	return &ByteReservation{once: sync.Once{}, budget: b, size: size}, nil
}

// Used returns the number of bytes currently reserved.
func (b *ByteBudget) Used() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.used
}

// ByteReservation owns a portion of a ByteBudget. It must not be copied.
type ByteReservation struct {
	once   sync.Once
	budget *ByteBudget
	size   int64
}

// Release returns the reserved bytes exactly once, even when called concurrently.
func (r *ByteReservation) Release() {
	r.once.Do(func() {
		r.budget.mu.Lock()
		defer r.budget.mu.Unlock()

		r.budget.used -= r.size
	})
}
