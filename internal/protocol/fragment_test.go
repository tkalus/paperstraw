package protocol_test

import (
	"bytes"
	"encoding/json"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/protocol"
)

func TestFragmentAdmission(t *testing.T) {
	t.Parallel()

	data := []byte(`{"type":"request","id":"a","method":"GET"}`)
	sender, err := protocol.NewFragmentSender(data, 1024)
	require.NoError(t, err)
	receiver, err := protocol.NewFragmentReassembler(1024, 1)
	require.NoError(t, err)

	start, available := sender.Next()
	require.True(t, available)
	require.Equal(t, protocol.FragmentStart, start.Type)

	_, available = sender.Next()
	require.False(t, available)

	_, reply, err := receiver.Handle(start)
	require.NoError(t, err)
	require.Equal(t, protocol.FragmentReady, reply.Type)
	require.NoError(t, sender.Handle(*reply))
	part, available := sender.Next()
	require.True(t, available)
	require.Equal(t, protocol.FragmentData, part.Type)
	got, reply, err := receiver.Handle(part)
	require.NoError(t, err)
	require.Nil(t, reply)
	require.Equal(t, data, got)
	receiver.Release(protocol.TypeRequest, "a")
}

func TestFragmentCapacityAndAbort(t *testing.T) {
	t.Parallel()

	receiver, err := protocol.NewFragmentReassembler(128, 1)
	require.NoError(t, err)
	first, err := protocol.NewFragmentSender([]byte(`{"type":"request","id":"a"}`), 128)
	require.NoError(t, err)
	second, err := protocol.NewFragmentSender([]byte(`{"type":"response","id":"a"}`), 128)
	require.NoError(t, err)

	start, _ := first.Next()
	_, ready, err := receiver.Handle(start)
	require.NoError(t, err)
	require.NoError(t, first.Handle(*ready))

	start, _ = second.Next()
	_, rejected, err := receiver.Handle(start)
	require.NoError(t, err)
	require.Equal(t, protocol.FragmentReject, rejected.Type)
	require.NoError(t, second.Handle(*rejected))
	_, available := second.Next()
	require.False(t, available)

	part, available := first.Next()
	require.True(t, available)
	abort, available := first.Abort()
	require.True(t, available)

	_, _, err = receiver.Handle(abort)
	require.NoError(t, err)
	_, _, err = receiver.Handle(part)
	require.NoError(t, err)

	start.ID = "new"
	_, ready, err = receiver.Handle(start)
	require.NoError(t, err)
	require.Equal(t, protocol.FragmentReady, ready.Type)
}

func TestFragmentReceiverAbort(t *testing.T) {
	t.Parallel()

	data := []byte(`{"type":"request","id":"x"}`)
	sender, err := protocol.NewFragmentSender(data, 128)
	require.NoError(t, err)
	receiver, err := protocol.NewFragmentReassembler(128, 1)
	require.NoError(t, err)

	start, _ := sender.Next()
	_, ready, err := receiver.Handle(start)
	require.NoError(t, err)

	abort, ok := receiver.Abort(protocol.TypeRequest, "x")
	require.True(t, ok)
	require.NoError(t, sender.Handle(abort))
	require.NoError(t, sender.Handle(*ready))
	_, ok = sender.Next()
	require.False(t, ok)

	_, ready, err = receiver.Handle(start)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	require.Nil(t, ready)
}

func TestFragmentReceiverCancelsBeforeStart(t *testing.T) {
	t.Parallel()

	receiver, err := protocol.NewFragmentReassembler(128, 1)
	require.NoError(t, err)

	abort, ok := receiver.Abort(protocol.TypeRequest, "early")
	require.True(t, ok)
	require.Equal(t, protocol.FragmentAbort, abort.Type)

	sender, err := protocol.NewFragmentSender([]byte(`{"type":"request","id":"early"}`), 128)
	require.NoError(t, err)

	start, _ := sender.Next()
	_, reply, err := receiver.Handle(start)
	require.NoError(t, err)
	require.Equal(t, protocol.FragmentReject, reply.Type)
}

func TestFragmentLargeCompletionAndRelease(t *testing.T) {
	t.Parallel()

	request := new(protocol.Request)
	request.Type, request.ID, request.Body = protocol.TypeRequest, "large", string(bytes.Repeat([]byte("a"), 40000))
	data, err := json.Marshal(request)
	require.NoError(t, err)
	sender, err := protocol.NewFragmentSender(data, len(data))
	require.NoError(t, err)
	receiver, err := protocol.NewFragmentReassembler(len(data), 1)
	require.NoError(t, err)

	start, _ := sender.Next()
	_, ready, err := receiver.Handle(start)
	require.NoError(t, err)
	require.NoError(t, sender.Handle(*ready))

	var got []byte

	for {
		part, ok := sender.Next()
		if !ok {
			break
		}

		require.LessOrEqual(t, len(part.Data), protocol.FragmentChunk)
		got, _, err = receiver.Handle(part)
		require.NoError(t, err)
	}

	require.Equal(t, data, got)

	_, rejected, err := receiver.Handle(start)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	require.Nil(t, rejected)
	receiver.Release(protocol.TypeRequest, "large")
	_, ready, err = receiver.Handle(start)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	require.Nil(t, ready)
	receiver.Close()
	_, _, err = receiver.Handle(start)
	require.ErrorIs(t, err, protocol.ErrFragmentClosed)
}

func TestFragmentValidation(t *testing.T) {
	t.Parallel()

	_, err := protocol.NewFragmentSender([]byte(`{"type":"error","id":"x"}`), 128)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	_, err = protocol.NewFragmentSender([]byte(`{"type":"request","id":"x"}`), 1)
	require.ErrorIs(t, err, protocol.ErrFragmentCapacity)
	receiver, err := protocol.NewFragmentReassembler(128, 1)
	require.NoError(t, err)

	start := new(protocol.Fragment)
	start.Type, start.ID, start.Kind, start.Length = protocol.FragmentStart, "x", protocol.TypeRequest, 20
	_, _, err = receiver.Handle(*start)
	require.NoError(t, err)

	bad := new(protocol.Fragment)
	bad.Type, bad.ID, bad.Kind = protocol.FragmentData, "x", protocol.TypeRequest
	bad.Offset, bad.Data = 1, []byte("bad")
	_, _, err = receiver.Handle(*bad)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	_, ready, err := receiver.Handle(*start)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	require.Nil(t, ready)
}

func TestFragmentEnvelopeMismatch(t *testing.T) {
	t.Parallel()

	receiver, err := protocol.NewFragmentReassembler(128, 2)
	require.NoError(t, err)

	payload := []byte(`{"type":"request","id":"wrong"}`)
	start := new(protocol.Fragment)
	start.Type, start.Kind, start.ID = protocol.FragmentStart, protocol.TypeRequest, "expected"
	start.Length = len(payload)
	_, _, err = receiver.Handle(*start)
	require.NoError(t, err)

	part := new(protocol.Fragment)
	part.Type, part.Kind, part.ID, part.Data = protocol.FragmentData, protocol.TypeRequest, "expected", payload
	_, _, err = receiver.Handle(*part)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	_, ready, err := receiver.Handle(*start)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	require.Nil(t, ready)
}

func TestFragmentAbortBeforeStart(t *testing.T) {
	t.Parallel()

	const earlyID = "early"

	receiver, err := protocol.NewFragmentReassembler(128, 1)
	require.NoError(t, err)

	abort := new(protocol.Fragment)
	abort.Type, abort.ID, abort.Kind = protocol.FragmentAbort, earlyID, protocol.TypeRequest
	_, _, err = receiver.Handle(*abort)
	require.NoError(t, err)

	start := new(protocol.Fragment)
	start.Type, start.ID, start.Kind, start.Length = protocol.FragmentStart, earlyID, protocol.TypeRequest, 100
	_, reply, err := receiver.Handle(*start)
	require.NoError(t, err)
	require.Equal(t, protocol.FragmentReject, reply.Type)

	part := new(protocol.Fragment)
	part.Type, part.ID, part.Kind, part.Data = protocol.FragmentData, earlyID, protocol.TypeRequest, []byte("x")
	_, _, err = receiver.Handle(*part)
	require.NoError(t, err)

	part.ID = "unknown"
	_, _, err = receiver.Handle(*part)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
}

func TestFragmentIDLimitAndState(t *testing.T) {
	t.Parallel()

	data, err := json.Marshal(map[string]string{"type": "request", "id": string(bytes.Repeat([]byte("x"), 129))})
	require.NoError(t, err)
	_, err = protocol.NewFragmentSender(data, 1024)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)
	sender, err := protocol.NewFragmentSender([]byte(`{"type":"request","id":"a"}`), 128)
	require.NoError(t, err)
	require.Equal(t, protocol.FragmentSenderStart, sender.State())
	start, _ := sender.Next()
	require.Equal(t, protocol.FragmentSenderWaiting, sender.State())

	ready := new(protocol.Fragment)
	ready.Type, ready.ID, ready.Kind = protocol.FragmentReady, start.ID, start.Kind
	require.NoError(t, sender.Handle(*ready))
	require.Equal(t, protocol.FragmentSenderReady, sender.State())

	select {
	case <-sender.Wake():
	default:
		t.Fatal("ready must wake sender")
	}

	_, available := sender.Next()
	require.True(t, available)
	require.Equal(t, protocol.FragmentSenderDone, sender.State())
}

func TestFragmentHistoryEviction(t *testing.T) {
	t.Parallel()

	receiver, err := protocol.NewFragmentReassembler(128, 1)
	require.NoError(t, err)

	abort := new(protocol.Fragment)
	abort.Type, abort.Kind = protocol.FragmentAbort, protocol.TypeRequest
	start := new(protocol.Fragment)
	start.Type, start.Kind, start.Length = protocol.FragmentStart, protocol.TypeRequest, 1

	for index := range protocol.FragmentHistoryLimit + 1 {
		start.ID = strconv.Itoa(index)
		_, reply, err := receiver.Handle(*start)
		require.NoError(t, err)
		require.Equal(t, protocol.FragmentReady, reply.Type)

		abort.ID = start.ID
		_, _, err = receiver.Handle(*abort)
		require.NoError(t, err)
	}

	start.ID = "fresh"
	_, reply, err := receiver.Handle(*start)
	require.NoError(t, err)
	require.Equal(t, protocol.FragmentReady, reply.Type)

	part := new(protocol.Fragment)
	part.Type, part.Kind, part.ID, part.Data = protocol.FragmentData, protocol.TypeRequest, "0", []byte("x")
	_, _, err = receiver.Handle(*part)
	require.ErrorIs(t, err, protocol.ErrFragmentProtocol)

	part.ID = "1"
	_, _, err = receiver.Handle(*part)
	require.NoError(t, err)
}
