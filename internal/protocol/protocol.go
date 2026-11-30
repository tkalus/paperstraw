package protocol

import (
	"encoding/json"
	"fmt"
	"math"
)

const envelopeAllowance = int64(1 << 20)
const minimumReadLimit = int64(16 << 20)
const base64InputBlock = 3

// ReadLimit includes base64 expansion and envelope overhead for buffered HTTP.
func ReadLimit(bodyLimit int64) int64 {
	if bodyLimit >= (math.MaxInt64-envelopeAllowance)/4*3 {
		return math.MaxInt64
	}

	return max(minimumReadLimit, ((bodyLimit+base64InputBlock-1)/base64InputBlock)*4+envelopeAllowance)
}

const (
	TypeRequest  = "request"
	TypeResponse = "response"
	TypeError    = "error"
	TypeCancel   = "cancel"
)

type Envelope struct {
	Type string `json:"type"`
}

type Request struct {
	Type    string              `json:"type"`
	ID      string              `json:"id"`
	Method  string              `json:"method"`
	Path    string              `json:"path"`
	Headers map[string][]string `json:"headers"`
	Body    string              `json:"body"`
}

type Response struct {
	Type    string              `json:"type"`
	ID      string              `json:"id"`
	Status  int                 `json:"status"`
	Headers map[string][]string `json:"headers"`
	Body    string              `json:"body"`
}

type Error struct {
	Type  string `json:"type"`
	ID    string `json:"id"`
	Error string `json:"error"`
}

type Cancel struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

func MessageType(data []byte) (string, error) {
	var env Envelope

	err := json.Unmarshal(data, &env)
	if err != nil {
		return "", fmt.Errorf("unmarshal envelope: %w", err)
	}

	return env.Type, nil
}
