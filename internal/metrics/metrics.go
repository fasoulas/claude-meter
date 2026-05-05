package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// TokensTotal counts every token by type and API key.
	// Labels:
	//   token_type : input | output | cache_read | cache_write
	//   api_key    : first 16 chars of the key (masked suffix)
	//   streaming  : true | false
	TokensTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "claude_proxy",
			Name:      "tokens_total",
			Help:      "Total tokens processed by the Claude proxy, by type and API key.",
		},
		[]string{"token_type", "api_key", "streaming"},
	)

	// RequestsTotal counts API requests.
	RequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "claude_proxy",
			Name:      "requests_total",
			Help:      "Total requests proxied to Anthropic.",
		},
		[]string{"api_key", "streaming", "status"},
	)

	// RequestDuration tracks latency.
	RequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "claude_proxy",
			Name:      "request_duration_seconds",
			Help:      "Latency of proxied requests (time to first byte for streaming).",
			Buckets:   []float64{1, 5, 15, 30, 60, 120, 300, 600},
		},
		[]string{"api_key", "streaming"},
	)
)
