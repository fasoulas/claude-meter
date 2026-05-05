# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
go run ./cmd/proxy          # run proxy (proxy :8080, metrics :9090)
go test ./...               # all tests
go test ./internal/proxy/   # single package
go test -run TestFoo ./...  # single test
go build -o bin/claude-meter ./cmd/proxy

ANTHROPIC_API_KEY=sk-ant-... docker compose up --build  # full stack
```

## Architecture

Reverse proxy that forwards requests to `https://api.anthropic.com` and extracts token usage for Prometheus metrics. Only `/v1/messages` responses are instrumented; all other paths pass through.

**Request flow:**
1. `cmd/proxy/main.go` — configures two HTTP servers (proxy + metrics), graceful shutdown with `Handler.Drain()`
2. `internal/proxy/proxy.go` — `httputil.ReverseProxy` with `ModifyResponse` hook; branches on `Content-Type: text/event-stream`
3. `internal/parser/sse.go` — for streaming: `StreamingInterceptor` tees the pipe (zero-latency), background goroutine parses `message_start` / `message_delta` SSE events; for non-streaming: `ParseBody` reads full JSON body
4. `internal/metrics/metrics.go` — three Prometheus metrics: `claude_proxy_tokens_total`, `claude_proxy_requests_total`, `claude_proxy_request_duration_seconds`

**Key design detail:** API key is masked (first 16 chars + `...`) and passed between `ServeHTTP` → `Rewrite` → `ModifyResponse` via private request headers (`x-proxy-apikey`, `x-proxy-start`) that are stripped before forwarding upstream. The upstream context is intentionally decoupled from the client context (`context.WithoutCancel`) to prevent streaming goroutines from dying when the client disconnects.

**Streaming token counting:** `message_start` event carries input/cache tokens; `message_delta` carries the final output token count (cumulative snapshot, not a delta — always overwrite, never sum).

## Config (env vars)

| Var | Default |
|-----|---------|
| `PROXY_ADDR` | `:8080` |
| `METRICS_ADDR` | `:9090` |
| `TLS_CERT` / `TLS_KEY` | `` |
| `LOG_LEVEL` | `INFO` |

## Docker Compose services

| Service | Address |
|---------|---------|
| Proxy | `localhost:8080` |
| Metrics | `localhost:9090/metrics` |
| Prometheus | `localhost:9091` |
| Grafana | `localhost:3000` (admin/admin) |
