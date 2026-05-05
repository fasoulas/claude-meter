package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fasoulas/claude-proxy/internal/metrics"
	"github.com/fasoulas/claude-proxy/internal/parser"
)

const (
	anthropicAPI           = "https://api.anthropic.com"
	defaultUpstreamTimeout = 15 * time.Minute
)

type proxyContextKey int

const (
	proxyAPIKeyCtxKey proxyContextKey = iota
	proxyStartNanoCtxKey
	proxyUpstreamCancelCtxKey
)

// Handler is the core reverse proxy handler.
type Handler struct {
	proxy           *httputil.ReverseProxy
	logger          *slog.Logger
	upstreamTimeout time.Duration
	wg              sync.WaitGroup
}

// Drain waits for all in-flight streaming goroutines to finish recording
// tokens, or until ctx is cancelled. Returns false if ctx expired first.
func (h *Handler) Drain(ctx context.Context) bool {
	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// Option configures a Handler.
type Option func(*Handler)

// WithUpstreamTimeout sets the maximum lifetime of an upstream streaming
// connection. Defaults to 15 minutes. Primarily useful in tests.
func WithUpstreamTimeout(d time.Duration) Option {
	return func(h *Handler) { h.upstreamTimeout = d }
}

// New creates a new proxy Handler targeting the Anthropic API.
func New(logger *slog.Logger, opts ...Option) (*Handler, error) {
	return NewWithTarget(logger, anthropicAPI, opts...)
}

// NewWithTarget creates a new proxy Handler targeting targetURL.
// Useful for tests pointing the proxy at a mock server.
func NewWithTarget(logger *slog.Logger, targetURL string, opts ...Option) (*Handler, error) {
	target, err := url.Parse(targetURL)
	if err != nil {
		return nil, fmt.Errorf("parse target: %w", err)
	}

	h := &Handler{
		logger:          logger,
		upstreamTimeout: defaultUpstreamTimeout,
	}
	for _, opt := range opts {
		opt(h)
	}

	rp := &httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.Host = target.Host
			// Let Go's transport negotiate gzip itself so response bodies are
			// transparently decompressed before we inspect Anthropic usage.
			req.Out.Header.Del("Accept-Encoding")

			// Move proxy metadata from headers into context so they are not
			// forwarded to the upstream API.
			apiKey := req.Out.Header.Get("x-proxy-apikey")
			startStr := req.Out.Header.Get("x-proxy-start")
			req.Out.Header.Del("x-proxy-apikey")
			req.Out.Header.Del("x-proxy-start")

			// Decouple from client context with a bounded timeout so goroutines
			// can't leak indefinitely if the upstream stalls.
			ctx, cancel := context.WithTimeout(
				context.WithoutCancel(req.Out.Context()),
				h.upstreamTimeout,
			)
			ctx = context.WithValue(ctx, proxyAPIKeyCtxKey, apiKey)
			ctx = context.WithValue(ctx, proxyStartNanoCtxKey, startStr)
			ctx = context.WithValue(ctx, proxyUpstreamCancelCtxKey, cancel)
			req.Out = req.Out.WithContext(ctx)
		},
		ModifyResponse: h.modifyResponse,
		ErrorHandler:   h.errorHandler,
	}

	h.proxy = rp
	return h, nil
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	apiKey := extractAPIKey(r)

	h.logger.Info("request",
		"method", r.Method,
		"path", r.URL.Path,
		"api_key", apiKey,
	)

	// Store start time and key in request context via header trick.
	r.Header.Set("x-proxy-start", strconv.FormatInt(start.UnixNano(), 10))
	r.Header.Set("x-proxy-apikey", apiKey)

	h.proxy.ServeHTTP(w, r)
}

func (h *Handler) modifyResponse(resp *http.Response) error {
	// Only instrument /v1/messages — pass everything else through untouched.
	if resp.Request.URL.Path != "/v1/messages" {
		return nil
	}

	ctx := resp.Request.Context()
	apiKey, _ := ctx.Value(proxyAPIKeyCtxKey).(string)
	startStr, _ := ctx.Value(proxyStartNanoCtxKey).(string)

	isStreaming := strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream")
	streamingLabel := boolLabel(isStreaming)
	statusLabel := strconv.Itoa(resp.StatusCode)

	h.logger.Info("response classified",
		"api_key", apiKey,
		"path", resp.Request.URL.Path,
		"status", resp.StatusCode,
		"content_type", resp.Header.Get("Content-Type"),
		"content_encoding", resp.Header.Get("Content-Encoding"),
		"streaming", isStreaming,
	)

	metrics.RequestsTotal.WithLabelValues(apiKey, streamingLabel, statusLabel).Inc()

	if resp.StatusCode != http.StatusOK {
		return nil
	}

	if startNano, err := strconv.ParseInt(startStr, 10, 64); err == nil {
		elapsed := time.Since(time.Unix(0, startNano)).Seconds()
		metrics.RequestDuration.WithLabelValues(apiKey, streamingLabel).Observe(elapsed)
	}

	if isStreaming {
		h.interceptStreaming(resp, apiKey)
	} else {
		h.interceptNonStreaming(resp, apiKey)
	}

	return nil
}

// interceptStreaming wraps the response body with a StreamingInterceptor.
// Token counting happens in a background goroutine as the client reads the
// stream — zero added latency on the hot path.
func (h *Handler) interceptStreaming(resp *http.Response, apiKey string) {
	h.logger.Info("intercept streaming response",
		"api_key", apiKey,
		"path", resp.Request.URL.Path,
		"content_type", resp.Header.Get("Content-Type"),
		"content_encoding", resp.Header.Get("Content-Encoding"),
	)

	si := parser.NewStreamingInterceptor(resp.Body, h.logger)
	resp.Body = si

	cancel, _ := resp.Request.Context().Value(proxyUpstreamCancelCtxKey).(context.CancelFunc)

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		defer func() {
			if cancel != nil {
				cancel()
			}
		}()
		usage := si.Wait()
		h.logger.Info("parsed usage from stream",
			"api_key", apiKey,
			"path", resp.Request.URL.Path,
			"input", usage.InputTokens,
			"output", usage.OutputTokens,
			"cache_read", usage.CacheReadInputTokens,
			"cache_write", usage.CacheCreationInputTokens,
			"total", usage.Total(),
		)
		h.recordUsage(usage, apiKey, true)
	}()
}

// interceptNonStreaming reads the full body, records usage, then restores it.
func (h *Handler) interceptNonStreaming(resp *http.Response, apiKey string) {
	cancel, _ := resp.Request.Context().Value(proxyUpstreamCancelCtxKey).(context.CancelFunc)
	if cancel != nil {
		defer cancel()
	}

	path := resp.Request.URL.Path

	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(body))

	if err != nil {
		h.logger.Warn("failed to read response body", "error", err, "api_key", apiKey, "path", path)
		return
	}

	h.logger.Info("intercept non-streaming response",
		"api_key", apiKey,
		"path", path,
		"content_type", resp.Header.Get("Content-Type"),
		"body_bytes", len(body),
	)

	usage, err := parser.ParseBody(body)
	if err != nil {
		h.logger.Warn("failed to parse usage from body", "error", err, "api_key", apiKey, "path", path, "body_preview", previewBytes(body))
		return
	}

	h.logger.Info("parsed usage from body",
		"api_key", apiKey,
		"path", path,
		"input", usage.InputTokens,
		"output", usage.OutputTokens,
		"cache_read", usage.CacheReadInputTokens,
		"cache_write", usage.CacheCreationInputTokens,
		"total", usage.Total(),
	)

	h.recordUsage(usage, apiKey, false)
}

func (h *Handler) recordUsage(u parser.Usage, apiKey string, streaming bool) {
	sl := boolLabel(streaming)

	metrics.TokensTotal.WithLabelValues("input", apiKey, sl).Add(float64(u.InputTokens))
	metrics.TokensTotal.WithLabelValues("output", apiKey, sl).Add(float64(u.OutputTokens))
	metrics.TokensTotal.WithLabelValues("cache_read", apiKey, sl).Add(float64(u.CacheReadInputTokens))
	metrics.TokensTotal.WithLabelValues("cache_write", apiKey, sl).Add(float64(u.CacheCreationInputTokens))

	h.logger.Info("usage",
		"api_key", apiKey,
		"streaming", streaming,
		"input", u.InputTokens,
		"output", u.OutputTokens,
		"cache_read", u.CacheReadInputTokens,
		"cache_write", u.CacheCreationInputTokens,
		"total", u.Total(),
	)
}

func (h *Handler) errorHandler(w http.ResponseWriter, r *http.Request, err error) {
	h.logger.Error("proxy error", "error", err, "path", r.URL.Path)
	http.Error(w, "bad gateway", http.StatusBadGateway)
}

// extractAPIKey returns a masked key from x-api-key or Authorization: Bearer.
func extractAPIKey(r *http.Request) string {
	if key := r.Header.Get("x-api-key"); key != "" {
		return maskKey(key)
	}
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		return maskKey(strings.TrimPrefix(auth, "Bearer "))
	}
	return "unknown"
}

// maskKey returns the first 16 chars of a key followed by "...". For keys
// shorter than 16 chars, shows only the first half to avoid full exposure.
func maskKey(key string) string {
	const show = 16
	if len(key) <= show {
		h := len(key) / 2
		if h == 0 {
			return "..."
		}
		return key[:h] + "..."
	}
	return key[:show] + "..."
}

func boolLabel(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func previewBytes(body []byte) string {
	const max = 256
	if len(body) <= max {
		return string(body)
	}
	return string(body[:max]) + "...(truncated)"
}
