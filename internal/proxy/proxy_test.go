package proxy

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/fasoulas/claude-proxy/internal/metrics"
)

func TestRewrite_StripsAcceptEncoding(t *testing.T) {
	handler, err := NewWithTarget(slog.Default(), anthropicAPI)
	if err != nil {
		t.Fatalf("NewWithTarget: %v", err)
	}

	inReq, err := http.NewRequest(http.MethodPost, "http://proxy.local/v1/messages", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	outReq := inReq.Clone(inReq.Context())
	outReq.Header.Set("Accept-Encoding", "gzip, br, zstd")

	pr := &httputil.ProxyRequest{
		In:  inReq,
		Out: outReq,
	}

	handler.proxy.Rewrite(pr)

	if got := pr.Out.Header.Get("Accept-Encoding"); got != "" {
		t.Fatalf("Accept-Encoding: got %q, want empty", got)
	}
}

func TestModifyResponse_NonStreamingBodyRecorded(t *testing.T) {
	const apiKey = "test-api-key-123"
	const body = `{"usage":{"input_tokens":100,"output_tokens":50,"cache_read_input_tokens":10,"cache_creation_input_tokens":5}}`

	handler, err := NewWithTarget(slog.Default(), anthropicAPI)
	if err != nil {
		t.Fatalf("NewWithTarget: %v", err)
	}

	reqURL, err := url.Parse(anthropicAPI + "/v1/messages")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	ctx := context.WithValue(context.Background(), proxyAPIKeyCtxKey, apiKey)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       ioNopCloser{bytes.NewReader([]byte(body))},
		Request: (&http.Request{
			Method: http.MethodPost,
			URL:    reqURL,
		}).WithContext(ctx),
	}

	inputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", apiKey, "false"))
	outputBefore := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("output", apiKey, "false"))

	if err := handler.modifyResponse(resp); err != nil {
		t.Fatalf("modifyResponse: %v", err)
	}

	gotInput := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("input", apiKey, "false"))
	gotOutput := testutil.ToFloat64(metrics.TokensTotal.WithLabelValues("output", apiKey, "false"))

	if gotInput != inputBefore+100 {
		t.Fatalf("input tokens: got %.0f, want %.0f", gotInput-inputBefore, 100.0)
	}
	if gotOutput != outputBefore+50 {
		t.Fatalf("output tokens: got %.0f, want %.0f", gotOutput-outputBefore, 50.0)
	}
}

type ioNopCloser struct {
	*bytes.Reader
}

func (ioNopCloser) Close() error { return nil }
