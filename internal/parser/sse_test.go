package parser_test

import (
	"testing"

	"github.com/fasoulas/claude-proxy/internal/parser"
)

// Realistic SSE stream captured from a Claude Code session.
var sampleStream = `event: message_start
data: {"type":"message_start","message":{"id":"msg_01","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-20250514","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":1024,"cache_read_input_tokens":512,"cache_creation_input_tokens":256,"output_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: ping
data: {"type":"ping"}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":89}}

event: message_stop
data: {"type":"message_stop"}

`

func TestParseSSEStream(t *testing.T) {
	usage := parser.ParseSSEFromBytes([]byte(sampleStream))

	if usage.InputTokens != 1024 {
		t.Errorf("InputTokens: got %d, want 1024", usage.InputTokens)
	}
	if usage.OutputTokens != 89 {
		t.Errorf("OutputTokens: got %d, want 89", usage.OutputTokens)
	}
	if usage.CacheReadInputTokens != 512 {
		t.Errorf("CacheReadInputTokens: got %d, want 512", usage.CacheReadInputTokens)
	}
	if usage.CacheCreationInputTokens != 256 {
		t.Errorf("CacheCreationInputTokens: got %d, want 256", usage.CacheCreationInputTokens)
	}
	if usage.Total() != 1024+89+512+256 {
		t.Errorf("Total: got %d, want %d", usage.Total(), 1024+89+512+256)
	}
}

func TestParseSSEExtendedCacheFields(t *testing.T) {
	// Anthropic returns cache_creation_input_tokens as the total; the nested
	// cache_creation object with per-TTL breakdowns is ignored here since we
	// only track the aggregate.
	stream := `event: message_start
data: {"type":"message_start","message":{"id":"msg_03","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-20250514","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":100,"cache_read_input_tokens":0,"cache_creation_input_tokens":100,"output_tokens":0}}}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":10}}

`
	usage := parser.ParseSSEFromBytes([]byte(stream))
	if usage.CacheCreationInputTokens != 100 {
		t.Errorf("CacheCreationInputTokens: got %d, want 100", usage.CacheCreationInputTokens)
	}
	if usage.Total() != 210 {
		t.Errorf("Total: got %d, want 210", usage.Total())
	}
}

func TestParseSSEEmpty(t *testing.T) {
	usage := parser.ParseSSEFromBytes([]byte(""))
	if usage.Total() != 0 {
		t.Errorf("expected zero usage for empty stream, got %+v", usage)
	}
}

func TestParseSSENoUsageEvents(t *testing.T) {
	stream := `event: ping
data: {"type":"ping"}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}

`
	usage := parser.ParseSSEFromBytes([]byte(stream))
	if usage.Total() != 0 {
		t.Errorf("expected zero usage, got %+v", usage)
	}
}

func TestParseSSENoSpaceAfterDataPrefix(t *testing.T) {
	stream := `event: message_start
data:{"type":"message_start","message":{"usage":{"input_tokens":12,"cache_read_input_tokens":3,"cache_creation_input_tokens":2,"output_tokens":0}}}

event: message_delta
data:{"type":"message_delta","usage":{"output_tokens":7}}

`
	usage := parser.ParseSSEFromBytes([]byte(stream))
	if usage.InputTokens != 12 || usage.OutputTokens != 7 || usage.CacheReadInputTokens != 3 || usage.CacheCreationInputTokens != 2 {
		t.Fatalf("unexpected usage: %+v", usage)
	}
}

func TestParseSSEMultilineDataEvent(t *testing.T) {
	stream := "event: message_start\n" +
		"data: {\"type\":\"message_start\",\n" +
		"data: \"message\":{\"usage\":{\"input_tokens\":9,\"cache_read_input_tokens\":1,\"cache_creation_input_tokens\":0,\"output_tokens\":0}}}\n\n" +
		"event: message_delta\n" +
		"data: {\"type\":\"message_delta\",\n" +
		"data: \"usage\":{\"output_tokens\":4}}\n\n"

	usage := parser.ParseSSEFromBytes([]byte(stream))
	if usage.InputTokens != 9 || usage.OutputTokens != 4 || usage.CacheReadInputTokens != 1 {
		t.Fatalf("unexpected usage: %+v", usage)
	}
}

var nonStreamingBody = `{
	"id": "msg_01",
	"type": "message",
	"role": "assistant",
	"usage": {
		"input_tokens": 2000,
		"output_tokens": 350,
		"cache_read_input_tokens": 1500,
		"cache_creation_input_tokens": 500
	}
}`

func TestParseSSEMalformedEventLogged(t *testing.T) {
	// Malformed message_start followed by valid message_delta.
	// Tokens from message_delta must still be recorded.
	stream := "event: message_start\n" +
		"data: {\"type\":\"message_start\", INVALID JSON}\n\n" +
		"event: message_delta\n" +
		"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":7}}\n\n"

	usage := parser.ParseSSEFromBytes([]byte(stream))
	if usage.InputTokens != 0 {
		t.Errorf("InputTokens: got %d, want 0", usage.InputTokens)
	}
	if usage.OutputTokens != 7 {
		t.Errorf("OutputTokens: got %d, want 7 (valid event after malformed must still parse)", usage.OutputTokens)
	}
}

func TestParseSSEStreamingOutputTokensAreCumulative(t *testing.T) {
	stream := `event: message_start
data: {"type":"message_start","message":{"usage":{"input_tokens":20,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":1}}}

event: message_delta
data: {"type":"message_delta","usage":{"output_tokens":5}}

event: message_delta
data: {"type":"message_delta","usage":{"output_tokens":9}}

event: message_stop
data: {"type":"message_stop"}

`
	usage := parser.ParseSSEFromBytes([]byte(stream))
	if usage.InputTokens != 20 {
		t.Errorf("InputTokens: got %d, want 20", usage.InputTokens)
	}
	if usage.OutputTokens != 9 {
		t.Errorf("OutputTokens: got %d, want 9", usage.OutputTokens)
	}
}

func TestParseBody(t *testing.T) {
	usage, err := parser.ParseBody([]byte(nonStreamingBody))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if usage.InputTokens != 2000 {
		t.Errorf("InputTokens: got %d, want 2000", usage.InputTokens)
	}
	if usage.OutputTokens != 350 {
		t.Errorf("OutputTokens: got %d, want 350", usage.OutputTokens)
	}
	if usage.CacheReadInputTokens != 1500 {
		t.Errorf("CacheReadInputTokens: got %d, want 1500", usage.CacheReadInputTokens)
	}
	if usage.CacheCreationInputTokens != 500 {
		t.Errorf("CacheCreationInputTokens: got %d, want 500", usage.CacheCreationInputTokens)
	}
}
