package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

const (
	FragmentStart   = "fragment_start"
	FragmentData    = "fragment_data"
	FragmentReady   = "fragment_ready"
	FragmentReject  = "fragment_reject"
	FragmentAbort   = "fragment_abort"
	FragmentChunk   = 16 << 10
	FragmentIDLimit = 128
	// FragmentHistoryLimit bounds recently terminated identifiers per connection.
	FragmentHistoryLimit = 4096
)

var (
	ErrFragmentProtocol = errors.New("invalid fragment protocol")
	ErrFragmentCapacity = errors.New("fragment capacity exhausted")
	ErrFragmentClosed   = errors.New("fragment reassembler closed")
)

// Fragment is a start announcement or a bounded data message. Kind is the
// original envelope type, not the fragment message type.
type Fragment struct {
	Type   string `json:"type"`
	ID     string `json:"id"`
	Kind   string `json:"kind"`
	Length int    `json:"length,omitempty"`
	Offset int    `json:"offset,omitempty"`
	Data   []byte `json:"data,omitempty"`
}

// FragmentSenderState describes whether Next can produce another message.
type FragmentSenderState string

const (
	FragmentSenderStart    FragmentSenderState = "start"
	FragmentSenderWaiting  FragmentSenderState = "waiting"
	FragmentSenderReady    FragmentSenderState = "ready"
	FragmentSenderRejected FragmentSenderState = "rejected"
	FragmentSenderAborted  FragmentSenderState = "aborted"
	FragmentSenderDone     FragmentSenderState = "done"
)

// FragmentSender iterates over an already serialized HTTP envelope. Next is
// intentionally pull-based so the caller can schedule each message separately.
// The serialized input must not be modified until iteration finishes.
type FragmentSender struct {
	mu      sync.Mutex
	id      string
	kind    string
	data    []byte
	offset  int
	started bool
	ready   bool
	stopped bool
	state   FragmentSenderState
	wake    chan struct{}
}

// NewFragmentSender validates a serialized request or response before sending.
// maxBytes bounds the serialized envelope, including JSON and base64 overhead.
func NewFragmentSender(data []byte, maxBytes int) (*FragmentSender, error) {
	if maxBytes <= 0 || len(data) == 0 || len(data) > maxBytes {
		return nil, ErrFragmentCapacity
	}

	kind, envelopeID, err := fragmentEnvelope(data)
	if err != nil {
		return nil, err
	}

	sender := new(FragmentSender)
	sender.id, sender.kind, sender.data = envelopeID, kind, data
	sender.state = FragmentSenderStart
	sender.wake = make(chan struct{}, 1)

	return sender, nil
}

// Next returns a start, then data only after Handle accepts a ready message.
// ok is false while awaiting admission, after cancellation, and after completion.
// Do not queue data ahead of cancellation; queued messages may still arrive.
func (s *FragmentSender) Next() (Fragment, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped {
		var empty Fragment

		return empty, false
	}

	if !s.started {
		s.started = true
		s.state = FragmentSenderWaiting
		message := new(Fragment)
		message.Type, message.ID, message.Kind, message.Length = FragmentStart, s.id, s.kind, len(s.data)

		return *message, true
	}

	if !s.ready || s.offset == len(s.data) {
		var empty Fragment

		return empty, false
	}

	end := min(s.offset+FragmentChunk, len(s.data))
	message := new(Fragment)
	message.Type, message.ID, message.Kind = FragmentData, s.id, s.kind
	message.Offset, message.Data = s.offset, s.data[s.offset:end]

	s.offset = end
	if s.offset == len(s.data) {
		s.state = FragmentSenderDone
		signal(s.wake)
	}

	return *message, true
}

// Handle processes an admission response or a peer abort without blocking.
func (s *FragmentSender) Handle(message Fragment) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if message.ID != s.id || message.Kind != s.kind || !emptyFragmentControl(message) || !s.started {
		return ErrFragmentProtocol
	}

	switch message.Type {
	case FragmentReady, FragmentReject:
		return fragmentAdmission(s, message.Type)
	case FragmentAbort:
		s.stopped = true
		s.state = FragmentSenderAborted
		signal(s.wake)
	default:
		return ErrFragmentProtocol
	}

	return nil
}

func fragmentAdmission(sender *FragmentSender, kind string) error {
	if sender.stopped {
		return nil
	}

	if sender.ready {
		return ErrFragmentProtocol
	}

	sender.ready = kind == FragmentReady
	sender.stopped = kind == FragmentReject

	sender.state = FragmentSenderReady
	if sender.stopped {
		sender.state = FragmentSenderRejected
	}

	signal(sender.wake)

	return nil
}

// Abort stops a started transfer and returns a message to send to its peer.
// The boolean is false when no abort needs to be sent.
func (s *FragmentSender) Abort() (Fragment, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started || s.stopped {
		var empty Fragment

		return empty, false
	}

	s.stopped = true
	s.state = FragmentSenderAborted
	signal(s.wake)

	return fragmentControl(FragmentAbort, fragmentKey{kind: s.kind, id: s.id}), true
}

// State returns the current sender state. Done means all chunks were produced,
// not that they have been delivered to the peer.
func (s *FragmentSender) State() FragmentSenderState {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.state
}

// Wake signals state changes without blocking the reader. Signals may coalesce;
// check State before waiting and after receiving from this channel.
func (s *FragmentSender) Wake() <-chan struct{} { return s.wake }

type fragmentKey struct {
	kind string
	id   string
}

type fragmentTransfer struct {
	data     []byte
	offset   int
	complete bool
}

// FragmentReassembler holds independent, bounded inbound transfers. It does not
// wait for capacity or application consumers. Its methods are concurrency-safe.
type FragmentReassembler struct {
	mu           sync.Mutex
	maxBytes     int
	maxSlots     int
	reserved     int
	closed       bool
	transfers    map[fragmentKey]*fragmentTransfer
	history      map[fragmentKey]bool
	historyOrder []fragmentKey
	historyNext  int
}

// NewFragmentReassembler configures the aggregate serialized-byte and slot
// limits. Callers should use separate instances for separate connections.
func NewFragmentReassembler(maxBytes, maxSlots int) (*FragmentReassembler, error) {
	if maxBytes <= 0 || maxSlots <= 0 {
		return nil, ErrFragmentCapacity
	}

	reassembler := new(FragmentReassembler)
	reassembler.maxBytes, reassembler.maxSlots = maxBytes, maxSlots
	reassembler.transfers = make(map[fragmentKey]*fragmentTransfer)
	reassembler.history = make(map[fragmentKey]bool)

	return reassembler, nil
}

// Handle processes a single message without waiting for capacity or a
// consumer. On completion it returns the serialized envelope. The returned
// buffer remains reserved until Release, and must not be used after Release.
// Start produces a ready or capacity rejection reply, which must be sent.
// Late data is ignored only for recently terminated transfers. Older late data
// is a protocol error. IDs must never be reused within a connection; callers
// should generate monotonic IDs because old tombstones are eventually evicted.
func (r *FragmentReassembler) Handle(message Fragment) ([]byte, *Fragment, error) {
	r.mu.Lock()
	data, reply, err := handleFragmentLocked(r, message)
	r.mu.Unlock()

	if err != nil || data == nil {
		return data, reply, err
	}

	key := fragmentKey{kind: message.Kind, id: message.ID}

	kind, id, err := fragmentEnvelope(data)
	if err != nil || kind != key.kind || id != key.id {
		r.Release(key.kind, key.id)

		return nil, nil, ErrFragmentProtocol
	}

	return data, nil, nil
}

func handleFragmentLocked(reassembler *FragmentReassembler, message Fragment) ([]byte, *Fragment, error) {
	if reassembler.closed {
		return nil, nil, ErrFragmentClosed
	}

	key := fragmentKey{kind: message.Kind, id: message.ID}
	if !validFragmentKey(key) {
		return nil, nil, ErrFragmentProtocol
	}

	switch message.Type {
	case FragmentStart:
		reply, err := admitFragment(reassembler, key, message)

		return nil, reply, err
	case FragmentData:
		data, err := reassembler.data(key, message)

		return data, nil, err
	case FragmentAbort:
		if !emptyFragmentControl(message) {
			return nil, nil, ErrFragmentProtocol
		}

		reassembler.abort(key)

		return nil, nil, nil
	default:
		return nil, nil, ErrFragmentProtocol
	}
}

// Deliver is the legacy no-reply interface. Use Handle for admission control.
func (r *FragmentReassembler) Deliver(message Fragment) ([]byte, error) {
	data, reply, err := r.Handle(message)
	if err == nil && reply != nil && reply.Type == FragmentReject {
		return nil, ErrFragmentCapacity
	}

	return data, err
}

// Abort releases a local transfer and returns a notification for its sender.
func (r *FragmentReassembler) Abort(kind, id string) (Fragment, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := fragmentKey{kind: kind, id: id}
	if r.closed || !validFragmentKey(key) {
		var empty Fragment

		return empty, false
	}

	transfer, exists := r.transfers[key]
	if exists && transfer.complete {
		var empty Fragment

		return empty, false
	}

	r.abort(key)

	return fragmentControl(FragmentAbort, key), true
}

func admitFragment(r *FragmentReassembler, key fragmentKey, message Fragment) (*Fragment, error) {
	err := r.start(key, message)
	if errors.Is(err, ErrFragmentCapacity) {
		reply := fragmentControl(FragmentReject, key)

		return &reply, nil
	}

	if err != nil {
		return nil, err
	}

	reply := fragmentControl(FragmentReady, key)

	return &reply, nil
}

// Release abandons or releases one transfer, for example on cancellation or
// after its completed envelope has been handled. It is safe to call repeatedly.
func (r *FragmentReassembler) Release(kind, id string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.release(fragmentKey{kind: kind, id: id})
}

// Close releases all transfers on disconnect and rejects future messages.
func (r *FragmentReassembler) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.closed = true
	clear(r.transfers)
	clear(r.history)
	r.historyOrder = nil
	r.historyNext = 0
	r.reserved = 0
}

func (r *FragmentReassembler) start(key fragmentKey, message Fragment) error {
	if _, exists := r.transfers[key]; exists {
		return ErrFragmentProtocol
	}

	if message.Length <= 0 || message.Offset != 0 || len(message.Data) != 0 {
		return ErrFragmentProtocol
	}

	if preabort, exists := r.history[key]; exists {
		if preabort {
			return ErrFragmentCapacity
		}

		return ErrFragmentProtocol
	}

	if len(r.transfers) >= r.maxSlots || message.Length > r.maxBytes-r.reserved {
		r.remember(key, false)

		return ErrFragmentCapacity
	}

	transfer := new(fragmentTransfer)
	transfer.data = make([]byte, message.Length)
	r.transfers[key] = transfer
	r.reserved += message.Length

	return nil
}

func (r *FragmentReassembler) data(key fragmentKey, message Fragment) ([]byte, error) {
	transfer, exists := r.transfers[key]
	if !exists {
		if _, seen := r.history[key]; !seen {
			return nil, ErrFragmentProtocol
		}

		return nil, unknownFragmentData(message)
	}

	if transfer.complete {
		return nil, ErrFragmentProtocol
	}

	if invalidFragmentData(transfer, message) {
		r.release(key)

		return nil, ErrFragmentProtocol
	}

	transfer.offset += copy(transfer.data[transfer.offset:], message.Data)
	if transfer.offset != len(transfer.data) {
		return nil, nil
	}

	transfer.complete = true

	return transfer.data, nil
}

func (r *FragmentReassembler) abort(key fragmentKey) {
	transfer, exists := r.transfers[key]
	if exists {
		if !transfer.complete {
			r.release(key)
		}

		return
	}

	if _, seen := r.history[key]; seen {
		return
	}

	r.remember(key, true)
}

func unknownFragmentData(message Fragment) error {
	if message.Length != 0 || message.Offset < 0 || len(message.Data) == 0 || len(message.Data) > FragmentChunk {
		return ErrFragmentProtocol
	}

	return nil
}

func fragmentControl(kind string, key fragmentKey) Fragment {
	message := new(Fragment)
	message.Type, message.Kind, message.ID = kind, key.kind, key.id

	return *message
}

func emptyFragmentControl(message Fragment) bool {
	return message.Length == 0 && message.Offset == 0 && len(message.Data) == 0
}

func invalidFragmentData(transfer *fragmentTransfer, message Fragment) bool {
	return message.Length != 0 || message.Offset != transfer.offset ||
		len(message.Data) == 0 || len(message.Data) > FragmentChunk ||
		len(message.Data) > len(transfer.data)-transfer.offset
}

func (r *FragmentReassembler) release(key fragmentKey) {
	if transfer, exists := r.transfers[key]; exists {
		r.reserved -= len(transfer.data)
		delete(r.transfers, key)
		r.remember(key, false)
	}
}

func (r *FragmentReassembler) remember(key fragmentKey, preabort bool) {
	if _, exists := r.history[key]; exists {
		return
	}

	if len(r.historyOrder) < FragmentHistoryLimit {
		r.historyOrder = append(r.historyOrder, key)
	} else {
		delete(r.history, r.historyOrder[r.historyNext])
		r.historyOrder[r.historyNext] = key
		r.historyNext = (r.historyNext + 1) % FragmentHistoryLimit
	}

	r.history[key] = preabort
}

func validFragmentKey(key fragmentKey) bool {
	return key.id != "" && len(key.id) <= FragmentIDLimit &&
		(key.kind == TypeRequest || key.kind == TypeResponse)
}

func fragmentEnvelope(data []byte) (string, string, error) {
	var envelope struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	}

	err := json.Unmarshal(data, &envelope)
	if err != nil {
		return "", "", fmt.Errorf("%w: envelope: %v", ErrFragmentProtocol, err)
	}

	if !validFragmentKey(fragmentKey{kind: envelope.Type, id: envelope.ID}) {
		return "", "", ErrFragmentProtocol
	}

	return envelope.Type, envelope.ID, nil
}
