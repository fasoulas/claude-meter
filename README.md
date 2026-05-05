# claude-proxy

A lightweight reverse proxy for the Anthropic API that intercepts token usage
from both streaming (SSE) and non-streaming responses and exports them as
Prometheus metrics.

## Metrics exposed

| Metric | Labels | Description |
|---|---|---|
| `claude_proxy_tokens_total` | `token_type`, `api_key`, `streaming` | Counter of all tokens by type |
| `claude_proxy_requests_total` | `api_key`, `streaming`, `status` | Request count |
| `claude_proxy_request_duration_seconds` | `api_key`, `streaming` | Latency histogram |

`token_type` values: `input`, `output`, `cache_read`, `cache_write`

## Quick start

### Docker Compose (recommended)

```bash
ANTHROPIC_API_KEY=sk-ant-... docker compose up --build
```

| Service    | Address                  |
|------------|--------------------------|
| Proxy      | http://localhost:8080    |
| Metrics    | http://localhost:9090/metrics |
| Prometheus | http://localhost:9091    |
| Grafana    | http://localhost:3000    |

Grafana default credentials: `admin` / `admin`.

The Docker Compose stack provisions Grafana automatically with:

- a default `Prometheus` data source pointed at `http://prometheus:9090`
- a `Claude Meter` dashboard with panels for:
  - total tokens and requests over 24h
  - cache hit rate, p95 latency, and error rate
  - input and output tokens over 24h
  - token rate by type and by API key
  - requests by status
  - request latency percentiles
  - p95 latency split by streaming vs non-streaming traffic

### Go (no Docker)

```bash
go run ./cmd/proxy
# proxy: :8080  metrics: :9090
```

Point Claude Code at the proxy:

```bash
export ANTHROPIC_BASE_URL=http://localhost:8080
claude
```

Check metrics:

```bash
curl -s localhost:9090/metrics | grep claude_proxy_tokens
```

## Configuration (env vars)

| Var | Default | Description |
|---|---|---|
| `PROXY_ADDR` | `:8080` | Proxy listen address |
| `METRICS_ADDR` | `:9090` | Prometheus metrics address |
| `TLS_CERT` | `` | Path to TLS cert (optional) |
| `TLS_KEY` | `` | Path to TLS key (optional) |

## Run tests

```bash
go test ./...
```

## Prometheus queries

These are the PromQL queries used by the provisioned Grafana dashboard in
[`grafana/provisioning/dashboards/claude-meter.json`](./grafana/provisioning/dashboards/claude-meter.json).

### Overview panels

```promql
# Total Tokens (24h)
round(sum(increase(claude_proxy_tokens_total[24h])))

# Total Requests (24h)
round(sum(increase(claude_proxy_requests_total[24h])))

# Cache Hit Rate
sum(rate(claude_proxy_tokens_total{token_type="cache_read"}[5m]))
/
sum(rate(claude_proxy_tokens_total{token_type=~"input|cache_read"}[5m]))

# p95 Latency
histogram_quantile(0.95, sum by (le) (rate(claude_proxy_request_duration_seconds_bucket[5m])))

# Error Rate
sum(rate(claude_proxy_requests_total{status=~"5.."}[5m]))
/
sum(rate(claude_proxy_requests_total[5m]))

# Input Tokens (24h)
round(sum(increase(claude_proxy_tokens_total{token_type="input"}[24h])))

# Output Tokens (24h)
round(sum(increase(claude_proxy_tokens_total{token_type="output"}[24h])))
```

### Token panels

```promql
# Token Rate by Type (stacked)
sum by (token_type) (
  rate(claude_proxy_tokens_total{api_key=~"$api_key"}[$__rate_interval])
)

# Token Rate by API Key
sum by (api_key) (
  rate(claude_proxy_tokens_total{api_key=~"$api_key"}[$__rate_interval])
)

# Cache Hit Ratio
sum(rate(claude_proxy_tokens_total{token_type="cache_read",api_key=~"$api_key"}[$__rate_interval]))
/
sum(rate(claude_proxy_tokens_total{token_type=~"input|cache_read",api_key=~"$api_key"}[$__rate_interval]))
```

### Request panels

```promql
# Requests by Status
sum by (status) (
  rate(claude_proxy_requests_total{api_key=~"$api_key",status!~"5.."}[$__rate_interval])
)

sum by (status) (
  rate(claude_proxy_requests_total{api_key=~"$api_key",status=~"5.."}[$__rate_interval])
)
```

### Latency panels

```promql
# Request Latency Percentiles
histogram_quantile(0.50, sum by (le) (rate(claude_proxy_request_duration_seconds_bucket{api_key=~"$api_key"}[$__rate_interval])))
histogram_quantile(0.90, sum by (le) (rate(claude_proxy_request_duration_seconds_bucket{api_key=~"$api_key"}[$__rate_interval])))
histogram_quantile(0.95, sum by (le) (rate(claude_proxy_request_duration_seconds_bucket{api_key=~"$api_key"}[$__rate_interval])))
histogram_quantile(0.99, sum by (le) (rate(claude_proxy_request_duration_seconds_bucket{api_key=~"$api_key"}[$__rate_interval])))

# p95 Latency: Streaming vs Non-Streaming
histogram_quantile(0.95, sum by (le, streaming) (rate(claude_proxy_request_duration_seconds_bucket{api_key=~"$api_key"}[$__rate_interval])))
```

### Grafana template query

```promql
# API Key variable
label_values(claude_proxy_tokens_total, api_key)
```
