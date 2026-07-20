package protocol_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"tkalus.dev/paperstraw/internal/protocol"
)

func TestMessageType(t *testing.T) {
	t.Parallel()

	request := protocol.Request{
		Type:    protocol.TypeRequest,
		ID:      "req_1",
		Method:  "GET",
		Path:    "/",
		Headers: map[string][]string{},
		Body:    "",
	}
	raw, err := json.Marshal(request)
	require.NoError(t, err)

	typ, err := protocol.MessageType(raw)
	require.NoError(t, err)
	require.Equal(t, protocol.TypeRequest, typ)
}
