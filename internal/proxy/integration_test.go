package proxy_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/fasoulas/claude-proxy/internal/metrics"
	"github.com/fasoulas/claude-proxy/internal/proxy"
)

const (
	testAPIKey       = "test-api-key-abcdefgh" // 21 chars — masked to first 16 + "..."
	maskedTestAPIKey = "test-api-key-abc..."
)

const nonStreamingBody = `{
	"id": "msg_01",
	"type": "message",
	"role": "assistant",
	"usage": {
		"input_tokens": 100,
		"output_tokens": 50,
		"cache_read_input_tokens": 0,
		"cache_creation_input_tokens": 0
	}
}`

const streamingBody = `event: message_start
data: {"type":"message_start","message":{"id":"msg_02","type":"message","role":"assistant","content":[],"model":"claude-haiku-4-5","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":200,"cache_read_input_tokens":10,"cache_creation_input_tokens":5,"output_tokens":0}}}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":75}}

event: message_stop
data: {"type":"message_stop"}

`

// mockAnthropicServer returns a server that mimics Anthropic's /v1/messages.
// Requests with "stream":true in the body get an SSE response; others get JSON.
func mockAnthropicServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, streamingBody)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, nonStreamingBody)
	}))
}

// waitFor polls until counter reaches target or times out.
func waitFor(t *testing.T, c prometheus.Collector, target float64) {
	t.Helper()
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if testutil.ToFloat64(c) >= target {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("metric never reached %.0f, got %.0f", target, testutil.ToFloat64(c))
}

func TestIntegration_BearerAuth_KeyExtracted(t *testing.T) {
	mock := mockAnthropicServer()
	defer mock.Close()

	handler, err := proxy.NewWithTarget(slog.Default(), mock.URL)
	if err != nil {
		t.Fatalf("NewWithTarget: %v", err)
	}
	proxySrv := httptest.NewServer(handler)
	defer proxySrv.Close()

	bearerKey := "Bearer " + testAPIKey
	resp, err := doRequestWithAuth(proxySrv.URL, false, "Authorization", bearerKey)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d, want 200", resp.StatusCode)
	}

	// Key extracted from Bearer header — tokens recorded under same label.
	waitFor(t, metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "false"), 100)
}

func TestIntegration_NonStreaming_TokensRecorded(t *testing.T) {
	mock := mockAnthropicServer()
	defer mock.Close()

	handler, err := proxy.NewWithTarget(slog.Default(), mock.URL)
	if err != nil {
		t.Fatalf("NewWithTarget: %v", err)
	}
	proxySrv := httptest.NewServer(handler)
	defer proxySrv.Close()

	inputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "false"))
	outputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("output", maskedTestAPIKey, "false"))

	resp, err := doRequest(proxySrv.URL, false)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d, want 200", resp.StatusCode)
	}

	waitFor(t, metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "false"), inputBefore+100)
	waitFor(t, metrics.TokensTotal.WithLabelValues("output", maskedTestAPIKey, "false"), outputBefore+50)

	got := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "false"))
	if got != inputBefore+100 {
		t.Errorf("input tokens: got %.0f delta, want 100", got-inputBefore)
	}
	got = testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("output", maskedTestAPIKey, "false"))
	if got != outputBefore+50 {
		t.Errorf("output tokens: got %.0f delta, want 50", got-outputBefore)
	}
}

func TestIntegration_Streaming_TokensRecorded(t *testing.T) {
	mock := mockAnthropicServer()
	defer mock.Close()

	handler, err := proxy.NewWithTarget(slog.Default(), mock.URL)
	if err != nil {
		t.Fatalf("NewWithTarget: %v", err)
	}
	proxySrv := httptest.NewServer(handler)
	defer proxySrv.Close()

	inputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "true"))
	outputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("output", maskedTestAPIKey, "true"))
	cacheReadBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("cache_read", maskedTestAPIKey, "true"))
	cacheWriteBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("cache_write", maskedTestAPIKey, "true"))

	resp, err := doRequest(proxySrv.URL, true)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	// Drain body so the streaming interceptor goroutine finishes.
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d, want 200", resp.StatusCode)
	}

	waitFor(t, metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "true"), inputBefore+200)
	waitFor(t, metrics.TokensTotal.WithLabelValues("output", maskedTestAPIKey, "true"), outputBefore+75)

	cases := []struct {
		label string
		c     prometheus.Collector
		base  float64
		want  float64
	}{
		{"input", metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "true"), inputBefore, 200},
		{"output", metrics.TokensTotal.WithLabelValues("output", maskedTestAPIKey, "true"), outputBefore, 75},
		{"cache_read", metrics.TokensTotal.WithLabelValues("cache_read", maskedTestAPIKey, "true"), cacheReadBefore, 10},
		{"cache_write", metrics.TokensTotal.WithLabelValues("cache_write", maskedTestAPIKey, "true"), cacheWriteBefore, 5},
	}
	for _, tc := range cases {
		delta := testutil.ToFloat64(tc.c) - tc.base
		if delta != tc.want {
			t.Errorf("%s tokens: got %.0f, want %.0f", tc.label, delta, tc.want)
		}
	}
}

// TestIntegration_Streaming_UpstreamStall_TokensRecorded verifies that tokens
// accumulated before an upstream stall are still recorded when the context
// times out — i.e., the goroutine is not leaked permanently.
func TestIntegration_Streaming_UpstreamStall_TokensRecorded(t *testing.T) {
	const stallInputTokens = 42

	stallCh := make(chan struct{})
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		const startEvent = "event: message_start\n" +
			`data: {"type":"message_start","message":{"id":"msg_stall","type":"message","role":"assistant","content":[],"model":"claude-haiku-4-5","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":42,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":0}}}` +
			"\n\n"
		fmt.Fprint(w, startEvent)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		// Stall until context cancelled (proxy timeout) or test cleanup.
		select {
		case <-stallCh:
		case <-r.Context().Done():
		}
	}))
	defer mock.Close()
	defer close(stallCh)

	handler, err := proxy.NewWithTarget(slog.Default(), mock.URL, proxy.WithUpstreamTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatalf("NewWithTarget: %v", err)
	}
	proxySrv := httptest.NewServer(handler)
	defer proxySrv.Close()

	inputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "true"))

	resp, err := doRequest(proxySrv.URL, true)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// message_start tokens must be recorded even though upstream stalled and
	// never sent message_delta.
	waitFor(t, metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "true"), inputBefore+stallInputTokens)
}

func doRequest(proxyURL string, stream bool) (*http.Response, error) {
	return doRequestWithAuth(proxyURL, stream, "x-api-key", testAPIKey)
}

func TestIntegration_NoAPIKey_RecordedAsUnknown(t *testing.T) {
	mock := mockAnthropicServer()
	defer mock.Close()

	handler, err := proxy.NewWithTarget(slog.Default(), mock.URL)
	if err != nil {
		t.Fatalf("NewWithTarget: %v", err)
	}
	proxySrv := httptest.NewServer(handler)
	defer proxySrv.Close()

	inputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", "unknown", "false"))

	req, err := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("anthropic-version", "2023-06-01")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	resp.Body.Close()

	waitFor(t, metrics.TokensTotal.WithLabelValues("input", "unknown", "false"), inputBefore+100)
	got := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", "unknown", "false"))
	if got-inputBefore != 100 {
		t.Errorf("input tokens delta: got %.0f, want 100", got-inputBefore)
	}
}

func TestIntegration_Drain_WaitsForStreaming(t *testing.T) {
	mock := mockAnthropicServer()
	defer mock.Close()

	handler, err := proxy.NewWithTarget(slog.Default(), mock.URL)
	if err != nil {
		t.Fatalf("NewWithTarget: %v", err)
	}
	proxySrv := httptest.NewServer(handler)
	defer proxySrv.Close()

	inputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "true"))

	resp, err := doRequest(proxySrv.URL, true)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// Drain must block until streaming goroutine records tokens.
	if !handler.Drain(context.Background()) {
		t.Fatal("Drain returned false unexpectedly")
	}

	got := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", maskedTestAPIKey, "true"))
	if got-inputBefore != 200 {
		t.Errorf("after Drain: input tokens delta = %.0f, want 200", got-inputBefore)
	}
}

func doRequestWithAuth(proxyURL string, stream bool, authHeader, authValue string) (*http.Response, error) {
	body := `{"model":"claude-haiku-4-5","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`
	if stream {
		body = `{"model":"claude-haiku-4-5","max_tokens":10,"stream":true,"messages":[{"role":"user","content":"hi"}]}`
	}
	req, err := http.NewRequest(http.MethodPost, proxyURL+"/v1/messages", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set(authHeader, authValue)
	req.Header.Set("content-type", "application/json")
	req.Header.Set("anthropic-version", "2023-06-01")
	return http.DefaultClient.Do(req)
}
