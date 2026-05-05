# ARCHITECTURE.md

## Purpose

`claude-meter` is a transparent reverse proxy that sits between any Anthropic API client and `api.anthropic.com`. It intercepts token usage from both streaming and non-streaming responses and exports them as Prometheus metrics — with zero added latency on the critical path.

---

## Component Map

```
Client
  │  POST /v1/messages
  ▼
┌─────────────────────────────────────────────┐
│  cmd/proxy  (main.go)                       │
│  ├── proxy server     :8080                 │
│  └── metrics server   :9090/metrics         │
└───────────────────┬─────────────────────────┘
                    │
                    ▼
┌─────────────────────────────────────────────┐
│  internal/proxy  (proxy.go)                 │
│  httputil.ReverseProxy                      │
│  ├── Rewrite: strip proxy headers,          │
│  │   inject bounded upstream context        │
│  ├── ModifyResponse: classify stream vs     │
│  │   non-stream, record request metrics     │
│  └── ErrorHandler: 502 on upstream failure  │
└──────────┬───────────────────┬──────────────┘
           │ streaming         │ non-streaming
           ▼                   ▼
┌──────────────────┐  ┌────────────────────────┐
│ parser.           │  │ parser.ParseBody()      │
│ StreamingIntercep│  │ reads full JSON body,   │
│ tor (sse.go)     │  │ extracts usage{}        │
│ pipe tee +        │  └───────────┬────────────┘
│ background gorout│              │
│ ine, Wait()       │              │
└──────────┬───────┘              │
           │ (async)              │ (sync)
           └──────────┬───────────┘
                      ▼
           ┌──────────────────────┐
           │ internal/metrics     │
           │ TokensTotal          │
           │ RequestsTotal        │
           │ RequestDuration      │
           └──────────────────────┘
                      │
                      ▼ scrape
              Prometheus → Grafana
```

---

## Key Design Decisions

### 1. Zero-latency streaming interception

For SSE responses, `StreamingInterceptor` wraps the upstream body with an `io.Pipe`. The reverse proxy reads from the pipe reader (forwarding bytes to the client at full speed); a background goroutine reads from the upstream source, writes to the pipe writer, and parses events simultaneously. Token recording happens *after* the stream ends — no buffering, no latency added to the client.

### 2. Context decoupling

In `Rewrite`, the upstream request context is replaced with `context.WithoutCancel(...)` before adding a bounded timeout. This means client disconnection cannot cancel the upstream read or kill the background token-counting goroutine. Without this, a client that disconnects mid-stream would cause token counts to be silently lost.

### 3. Metadata passing via stripped headers

`ServeHTTP` stores the API key and request start timestamp in private headers (`x-proxy-apikey`, `x-proxy-start`). The `Rewrite` function reads them into the context and deletes them before forwarding to Anthropic. This is the only way to thread request-scoped data from `ServeHTTP` into `ModifyResponse` through `httputil.ReverseProxy`.

### 4. Streaming token semantics: overwrite, never sum

`message_delta` usage fields in Anthropic's SSE protocol are **cumulative snapshots**, not increments. Each `message_delta` event carries the total output tokens up to that point. The parser always overwrites `OutputTokens` with the latest value. If it summed instead, every intermediate delta would double-count.

### 5. `message_start` carries input tokens; `message_delta` carries output tokens

Token parsing is split across two SSE event types:
- `message_start` → `input_tokens`, `cache_read_input_tokens`, `cache_creation_input_tokens`
- `message_delta` (final event before `message_stop`) → `output_tokens`

The parser handles all four fields correctly even when events arrive partially or out of expected order.

### 6. `Accept-Encoding` stripped

The proxy deletes `Accept-Encoding` from outbound requests so Go's HTTP transport negotiates compression. This ensures response bodies are transparently decompressed before `ModifyResponse` inspects them. Without this, a gzip-compressed body would be parsed as JSON and fail silently.

### 7. API key masking

Keys are truncated to the first 16 characters + `"..."` before use as Prometheus label values. This prevents the full secret from appearing in metrics endpoints or logs. Keys shorter than 16 chars show only the first half.

### 8. Graceful shutdown with `Drain`

On `SIGTERM`/`SIGINT`, the proxy stops accepting new connections but calls `Handler.Drain(ctx)` before exiting. `Drain` waits on a `sync.WaitGroup` that tracks all in-flight streaming goroutines. This ensures token counts from long-running streams are not lost during deployment restarts.

### 9. Selective instrumentation

Only `/v1/messages` responses are instrumented. All other paths (e.g., `/v1/models`) are forwarded unchanged. Non-200 responses increment `RequestsTotal` but do not attempt to parse a body.

### 10. `cache_creation_input_tokens` is a total

Anthropic's API returns both a flat `cache_creation_input_tokens` field (aggregate) and a nested `cache_creation` object with per-TTL breakdowns. The proxy uses only the flat total, which is backward-compatible and simpler to track.

---

## Metrics Reference

| Metric | Type | Labels |
|--------|------|--------|
| `claude_proxy_tokens_total` | Counter | `token_type` (`input`\|`output`\|`cache_read`\|`cache_write`), `api_key`, `streaming` |
| `claude_proxy_requests_total` | Counter | `api_key`, `streaming`, `status` (HTTP status code) |
| `claude_proxy_request_duration_seconds` | Histogram | `api_key`, `streaming` |

Latency is measured as **time to first byte** for streaming responses (i.e., proxy response start, not stream end).

---

## Docker Compose Stack

```
proxy      :8080 (proxy), :9090 (metrics)
prometheus :9091 → scrapes proxy:9090 every 15s
grafana    :3000 → pre-provisioned dashboard + Prometheus datasource
```

The Docker image uses a two-stage build (`golang:1.22-alpine` → `scratch`). The final image is ~7MB: a single static binary plus CA certificates (required for TLS to `api.anthropic.com`).

---

## Test Strategy

- **`internal/parser`** — pure unit tests; cover happy path, edge cases (no space after `data:`, multiline data lines, malformed JSON, multiple `message_delta` events, empty stream)
- **`internal/proxy` (white-box)** — test `Rewrite` and `modifyResponse` directly via internal package access
- **`internal/proxy` (integration)** — `httptest.Server` mocks Anthropic; tests cover non-streaming, streaming, stalled upstream, `Drain`, no-key fallback to `"unknown"`, `Authorization: Bearer` extraction. Prometheus metrics verified with `prometheus/testutil.ToFloat64`.
