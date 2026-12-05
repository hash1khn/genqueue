package config

import (
	"log/slog"
	"os"
	"testing"
	"time"
)

func TestLoad(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr bool
		check   func(t *testing.T, cfg Config)
	}{
		{
			name: "defaults apply when only required vars are set",
			env: map[string]string{
				"DATABASE_URL": "postgres://localhost/genqueue",
				"REDIS_URL":    "redis://localhost:6379",
			},
			check: func(t *testing.T, cfg Config) {
				if cfg.HTTPAddr != ":8080" {
					t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
				}
				if cfg.DBSchema != "genqueue" {
					t.Errorf("DBSchema = %q, want genqueue", cfg.DBSchema)
				}
				if cfg.LogLevel != slog.LevelInfo {
					t.Errorf("LogLevel = %v, want INFO", cfg.LogLevel)
				}
				if cfg.ShutdownTimeout != 10*time.Second {
					t.Errorf("ShutdownTimeout = %v, want 10s", cfg.ShutdownTimeout)
				}
			},
		},
		{
			name: "explicit values override defaults",
			env: map[string]string{
				"DATABASE_URL":     "postgres://localhost/genqueue",
				"REDIS_URL":        "redis://localhost:6379",
				"HTTP_ADDR":        ":9090",
				"LOG_LEVEL":        "debug",
				"SHUTDOWN_TIMEOUT": "30s",
			},
			check: func(t *testing.T, cfg Config) {
				if cfg.HTTPAddr != ":9090" {
					t.Errorf("HTTPAddr = %q, want :9090", cfg.HTTPAddr)
				}
				if cfg.LogLevel != slog.LevelDebug {
					t.Errorf("LogLevel = %v, want DEBUG", cfg.LogLevel)
				}
				if cfg.ShutdownTimeout != 30*time.Second {
					t.Errorf("ShutdownTimeout = %v, want 30s", cfg.ShutdownTimeout)
				}
			},
		},
		{
			name:    "missing DATABASE_URL is an error",
			env:     map[string]string{"REDIS_URL": "redis://localhost:6379"},
			wantErr: true,
		},
		{
			name: "empty DATABASE_URL is an error",
			env: map[string]string{
				"DATABASE_URL": "",
				"REDIS_URL":    "redis://localhost:6379",
			},
			wantErr: true,
		},
		{
			name: "invalid duration is an error",
			env: map[string]string{
				"DATABASE_URL":     "postgres://localhost/genqueue",
				"REDIS_URL":        "redis://localhost:6379",
				"SHUTDOWN_TIMEOUT": "soon",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Unset anything inherited from the real environment (e.g. your shell),
			// then set this case's values. t.Setenv registers a cleanup that restores
			// the original value, so calling it before Unsetenv makes the unset safe.
			for _, k := range []string{"HTTP_ADDR", "DATABASE_URL", "DB_SCHEMA", "REDIS_URL", "LOG_LEVEL", "SHUTDOWN_TIMEOUT"} {
				t.Setenv(k, "")
				os.Unsetenv(k)
			}
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			cfg, err := Load()
			if tt.wantErr {
				if err == nil {
					t.Fatal("Load() succeeded, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			tt.check(t, cfg)
		})
	}
}
