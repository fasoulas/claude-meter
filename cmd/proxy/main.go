package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/fasoulas/claude-proxy/internal/proxy"
)

func main() {
	cfg := configFromEnv()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.logLevel,
	}))

	// ── Proxy server ──────────────────────────────────────────────────────────

	handler, err := proxy.New(logger)
	if err != nil {
		logger.Error("failed to create proxy", "error", err)
		os.Exit(1)
	}

	proxySrv := &http.Server{
		Addr:         cfg.proxyAddr,
		Handler:      handler,
		ReadTimeout:  5 * time.Minute, // long — streaming responses can run for minutes
		WriteTimeout: 10 * time.Minute,
		IdleTimeout:  120 * time.Second,
	}

	// ── Metrics server ────────────────────────────────────────────────────────

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})

	metricsSrv := &http.Server{
		Addr:         cfg.metricsAddr,
		Handler:      metricsMux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// ── Start ─────────────────────────────────────────────────────────────────

	go func() {
		logger.Info("metrics server listening", "addr", cfg.metricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server error", "error", err)
		}
	}()

	serverErr := make(chan error, 1)
	go func() {
		logger.Info("proxy server listening", "addr", cfg.proxyAddr)

		var err error
		if cfg.tlsCert != "" && cfg.tlsKey != "" {
			logger.Info("TLS enabled", "cert", cfg.tlsCert)
			err = proxySrv.ListenAndServeTLS(cfg.tlsCert, cfg.tlsKey)
		} else {
			logger.Warn("TLS disabled — use TLS in production")
			err = proxySrv.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			serverErr <- err
		}
	}()

	// ── Graceful shutdown ─────────────────────────────────────────────────────

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	select {
	case <-quit:
	case err := <-serverErr:
		logger.Error("proxy server failed", "error", err)
		os.Exit(1)
	}

	logger.Info("shutting down...")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := proxySrv.Shutdown(ctx); err != nil {
		logger.Error("proxy shutdown error", "error", err)
	}
	if !handler.Drain(ctx) { // wait for in-flight streaming goroutines to record tokens
		logger.Warn("drain timed out — some token counts may be lost")
	}
	if err := metricsSrv.Shutdown(ctx); err != nil {
		logger.Error("metrics shutdown error", "error", err)
	}
	logger.Info("shutdown complete")
}

type config struct {
	proxyAddr   string
	metricsAddr string
	tlsCert     string
	tlsKey      string
	logLevel    slog.Level
}

func configFromEnv() config {
	getEnv := func(key, def string) string {
		if v := os.Getenv(key); v != "" {
			return v
		}
		return def
	}
	level := slog.LevelInfo
	if raw := os.Getenv("LOG_LEVEL"); raw != "" {
		if err := level.UnmarshalText([]byte(raw)); err != nil {
			fmt.Fprintf(os.Stderr, "invalid LOG_LEVEL %q, defaulting to INFO\n", raw)
			level = slog.LevelInfo
		}
	}
	return config{
		proxyAddr:   getEnv("PROXY_ADDR", ":8080"),
		metricsAddr: getEnv("METRICS_ADDR", ":9090"),
		tlsCert:     getEnv("TLS_CERT", ""),
		tlsKey:      getEnv("TLS_KEY", ""),
		logLevel:    level,
	}
}
