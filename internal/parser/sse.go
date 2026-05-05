package parser

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
)

// Usage holds token counts extracted from a single Anthropic API response.
type Usage struct {
	InputTokens              int
	OutputTokens             int
	CacheReadInputTokens     int
	CacheCreationInputTokens int // equals cache_creation_input_tokens (Anthropic sums per-TTL buckets into this field)
}

// Total returns the sum of all token types.
func (u Usage) Total() int {
	return u.InputTokens + u.OutputTokens + u.CacheReadInputTokens + u.CacheCreationInputTokens
}

// --- non-streaming -------------------------------------------------------

type nonStreamingResponse struct {
	Usage struct {
		InputTokens          int `json:"input_tokens"`
		OutputTokens         int `json:"output_tokens"`
		CacheReadInputTokens int `json:"cache_read_input_tokens"`
		// cache_creation_input_tokens is the total; Anthropic also returns a
		// nested cache_creation object with per-TTL breakdowns, but the base
		// field already equals their sum (backward-compatible total).
		CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
	} `json:"usage"`
}

// ParseBody extracts usage from a complete (non-streaming) response body.
func ParseBody(body []byte) (Usage, error) {
	var r nonStreamingResponse
	if err := json.Unmarshal(body, &r); err != nil {
		return Usage{}, err
	}
	return Usage{
		InputTokens:              r.Usage.InputTokens,
		OutputTokens:             r.Usage.OutputTokens,
		CacheReadInputTokens:     r.Usage.CacheReadInputTokens,
		CacheCreationInputTokens: r.Usage.CacheCreationInputTokens,
	}, nil
}

// --- streaming -----------------------------------------------------------

// SSE event structure from Anthropic streaming responses.
//
// message_start event data:
//
//	{ "type": "message_start", "message": { "usage": { "input_tokens": N, ... } } }
//
// message_delta event data:
//
//	{ "type": "message_delta", "usage": { "output_tokens": N } }
type messageStartData struct {
	Type    string `json:"type"`
	Message struct {
		Usage struct {
			InputTokens              int `json:"input_tokens"`
			OutputTokens             int `json:"output_tokens"`
			CacheReadInputTokens     int `json:"cache_read_input_tokens"`
			CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
		} `json:"usage"`
	} `json:"message"`
}

type messageDeltaData struct {
	Type  string `json:"type"`
	Usage struct {
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

// StreamingInterceptor wraps an SSE response body, transparently forwards
// all bytes to the caller, and accumulates token counts from the stream.
// Call Wait() after the stream is fully consumed to get the final Usage.
type StreamingInterceptor struct {
	src    io.ReadCloser
	pr     *io.PipeReader
	pw     *io.PipeWriter
	logger *slog.Logger
	usage  Usage
	doneCh chan struct{}
}

// NewStreamingInterceptor wraps src and starts a background goroutine that
// tees the stream, parses SSE events, and accumulates token counts.
func NewStreamingInterceptor(src io.ReadCloser, logger *slog.Logger) *StreamingInterceptor {
	pr, pw := io.Pipe()
	s := &StreamingInterceptor{
		src:    src,
		pr:     pr,
		pw:     pw,
		logger: logger,
		doneCh: make(chan struct{}),
	}
	go s.run()
	return s
}

func (s *StreamingInterceptor) run() {
	defer close(s.doneCh)
	defer s.src.Close()

	scanner := bufio.NewScanner(s.src)
	scanner.Buffer(make([]byte, 1<<20), 1<<20)

	done := []byte("[DONE]")
	var eventData bytes.Buffer
	var rawEvent bytes.Buffer

	for scanner.Scan() {
		raw := bytes.TrimSuffix(scanner.Bytes(), []byte{'\r'})

		if _, err := s.pw.Write(raw); err != nil {
			s.logger.Debug("sse pipe write error, client disconnected", "err", err)
			s.pw.CloseWithError(err)
			return
		}
		if _, err := s.pw.Write([]byte{'\n'}); err != nil {
			s.logger.Debug("sse pipe write error, client disconnected", "err", err)
			s.pw.CloseWithError(err)
			return
		}

		rawEvent.Write(raw)
		rawEvent.WriteByte('\n')

		// SSE events are terminated by a blank line. Accumulate all data lines
		// so we handle both `data:...` and multi-line payloads correctly.
		if len(raw) == 0 {
			s.logRawEvent(&rawEvent)
			s.flushEventData(&eventData, done)
			continue
		}

		if data, ok := cutSSEDataLine(raw); ok {
			if eventData.Len() > 0 {
				eventData.WriteByte('\n')
			}
			eventData.Write(data)
		}
	}
	s.logRawEvent(&rawEvent)
	s.flushEventData(&eventData, done)

	if err := scanner.Err(); err != nil {
		s.logger.Warn("sse scanner error", "err", err)
		s.pw.CloseWithError(err)
	} else {
		s.pw.Close()
	}
}

func (s *StreamingInterceptor) logRawEvent(buf *bytes.Buffer) {
	if buf.Len() == 0 {
		return
	}
	raw := strings.TrimSpace(buf.String())
	buf.Reset()
	if raw == "" {
		return
	}
	s.logger.Info("sse: raw event", "event", raw)
}

func (s *StreamingInterceptor) flushEventData(buf *bytes.Buffer, done []byte) {
	if buf.Len() == 0 {
		return
	}
	data := bytes.TrimSpace(buf.Bytes())
	buf.Reset()
	if bytes.Equal(data, done) {
		return
	}
	s.parseEvent(data)
}

func cutSSEDataLine(raw []byte) ([]byte, bool) {
	if !bytes.HasPrefix(raw, []byte("data:")) {
		return nil, false
	}
	data := raw[len("data:"):]
	return []byte(strings.TrimLeft(string(data), " ")), true
}

func (s *StreamingInterceptor) parseEvent(data []byte) {
	s.logger.Debug("sse: raw event", "data", truncateForLog(data))
	// Guard: if full SSE event text was passed (e.g. "event: ...\ndata: {...}"),
	// extract only the JSON object starting at the first '{'.
	if idx := bytes.IndexByte(data, '{'); idx > 0 {
		data = data[idx:]
	}

	var probe struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		s.logger.Warn("sse: failed to parse event type", "err", err, "payload", truncateForLog(data))
		return
	}

	switch probe.Type {
	case "message_start":
		var e messageStartData
		if err := json.Unmarshal(data, &e); err != nil {
			s.logger.Warn("sse: failed to parse message_start event", "err", err, "payload", truncateForLog(data))
			return
		}
		s.usage.InputTokens = e.Message.Usage.InputTokens
		s.usage.OutputTokens = e.Message.Usage.OutputTokens
		s.usage.CacheReadInputTokens = e.Message.Usage.CacheReadInputTokens
		s.usage.CacheCreationInputTokens = e.Message.Usage.CacheCreationInputTokens
		if e.Message.Usage.InputTokens == 0 &&
			e.Message.Usage.OutputTokens == 0 &&
			e.Message.Usage.CacheReadInputTokens == 0 &&
			e.Message.Usage.CacheCreationInputTokens == 0 {
			s.logger.Info("sse: message_start usage parsed as zero", "payload", truncateForLog(data))
		}

	case "message_delta":
		var e messageDeltaData
		if err := json.Unmarshal(data, &e); err != nil {
			s.logger.Warn("sse: failed to parse message_delta event", "err", err, "payload", truncateForLog(data))
			return
		}
		// Anthropic documents message_delta usage as cumulative, so keep the
		// latest snapshot rather than summing across deltas.
		s.usage.OutputTokens = e.Usage.OutputTokens
		if e.Usage.OutputTokens == 0 {
			s.logger.Info("sse: message_delta usage parsed as zero", "payload", truncateForLog(data))
		}
	}
}

func truncateForLog(data []byte) string {
	const max = 512
	if len(data) <= max {
		return string(data)
	}
	return string(data[:max]) + "...(truncated)"
}

// Read implements io.Reader — callers (the reverse proxy) read intercepted
// bytes from here, identical to what Anthropic sent.
func (s *StreamingInterceptor) Read(p []byte) (int, error) {
	return s.pr.Read(p)
}

// Close implements io.Closer.
func (s *StreamingInterceptor) Close() error {
	return s.pr.Close()
}

// Wait blocks until the stream is fully consumed and returns the accumulated
// token usage. Call this in a goroutine after the response is flushed.
func (s *StreamingInterceptor) Wait() Usage {
	<-s.doneCh
	return s.usage
}

// ParseSSEFromBytes is a convenience helper for testing — parses a complete
// SSE byte slice and returns accumulated usage.
func ParseSSEFromBytes(data []byte) Usage {
	si := NewStreamingInterceptor(io.NopCloser(bytes.NewReader(data)), slog.Default())
	io.Copy(io.Discard, si)
	return si.Wait()
}
