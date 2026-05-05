package main

import (
	"log/slog"
	"testing"
)

func TestConfigFromEnv_LogLevel(t *testing.T) {
	t.Setenv("LOG_LEVEL", "debug")
	cfg := configFromEnv()
	if cfg.logLevel != slog.LevelDebug {
		t.Errorf("logLevel: got %v, want debug", cfg.logLevel)
	}
}

func TestConfigFromEnv_LogLevel_Default(t *testing.T) {
	cfg := configFromEnv()
	if cfg.logLevel != slog.LevelInfo {
		t.Errorf("logLevel: got %v, want info", cfg.logLevel)
	}
}

func TestConfigFromEnv_LogLevel_Invalid(t *testing.T) {
	t.Setenv("LOG_LEVEL", "garbage")
	cfg := configFromEnv()
	if cfg.logLevel != slog.LevelInfo {
		t.Errorf("logLevel: got %v, want info (fallback on invalid)", cfg.logLevel)
	}
}
