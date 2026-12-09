package config

import (
	"os"
	"strings"
	"testing"
)

func TestLoadDefaults(t *testing.T) {
	for _, key := range []string{"GRANJA_ADDR", "GRANJA_DB_PATH", "GRANJA_WORKER_IMAGE", "GRANJA_PI_MODEL", "GRANJA_PI_THINKING"} {
		t.Setenv(key, "")
	}

	cfg := Load()

	if cfg.Addr != ":3000" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, ":3000")
	}
	if cfg.DBPath != "granja.db" {
		t.Errorf("DBPath = %q, want %q", cfg.DBPath, "granja.db")
	}
	if cfg.DockerWorkerImage != "granja-worker:latest" {
		t.Errorf("DockerWorkerImage = %q, want %q", cfg.DockerWorkerImage, "granja-worker:latest")
	}
	if cfg.PiModel != "openai-codex/gpt-5.3" {
		t.Errorf("PiModel = %q, want %q", cfg.PiModel, "openai-codex/gpt-5.3")
	}
	if cfg.PiThinking != "high" {
		t.Errorf("PiThinking = %q, want %q", cfg.PiThinking, "high")
	}
}

func TestMaxAgentsFromEnvNotConfigured(t *testing.T) {
	t.Run("unset", func(t *testing.T) {
		t.Setenv("GRANJA_MAX_AGENTS", "")
		if err := os.Unsetenv("GRANJA_MAX_AGENTS"); err != nil {
			t.Fatal(err)
		}
		requireNotConfigured(t)
	})
	t.Run("empty", func(t *testing.T) {
		t.Setenv("GRANJA_MAX_AGENTS", "")
		requireNotConfigured(t)
	})
}

func requireNotConfigured(t *testing.T) {
	t.Helper()
	got, err := MaxAgentsFromEnv()
	if err != nil {
		t.Fatalf("MaxAgentsFromEnv() error = %v, want nil", err)
	}
	if got != (MaxAgents{}) {
		t.Fatalf("MaxAgentsFromEnv() = %+v, want not configured (Configured=false, Value=0)", got)
	}
}

func TestMaxAgentsFromEnvAccepted(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int
	}{
		{"1", 1},
		{"3", 3},
		{"64", 64},
		{"2147483647", 2147483647},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			t.Setenv("GRANJA_MAX_AGENTS", tc.raw)
			got, err := MaxAgentsFromEnv()
			if err != nil {
				t.Fatalf("MaxAgentsFromEnv() error = %v, want nil", err)
			}
			if got != (MaxAgents{Value: tc.want, Configured: true}) {
				t.Fatalf("MaxAgentsFromEnv() = %+v, want Configured=true Value=%d", got, tc.want)
			}
		})
	}
}

func TestMaxAgentsFromEnvRejected(t *testing.T) {
	for _, raw := range []string{
		"0",
		"00",
		"-1",
		"-3",
		"+3",
		" 3",
		"3 ",
		" ",
		"3.5",
		"1e2",
		"0x10",
		"1_000",
		"1,000",
		"abc",
		"9223372036854775808",
		"18446744073709551617",
		"99999999999999999999",
	} {
		t.Run(raw, func(t *testing.T) {
			t.Setenv("GRANJA_MAX_AGENTS", raw)
			got, err := MaxAgentsFromEnv()
			if err == nil {
				t.Fatalf("MaxAgentsFromEnv() = %+v, want an error", got)
			}
			if got != (MaxAgents{}) {
				t.Errorf("MaxAgentsFromEnv() = %+v on error, want Configured=false, Value=0", got)
			}
			for _, part := range []string{"GRANJA_MAX_AGENTS", `"` + raw + `"`, "positive base-10 integer"} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not mention %s", err, part)
				}
			}
		})
	}
}

func TestLoadReadsEnvironment(t *testing.T) {
	t.Setenv("GRANJA_ADDR", "127.0.0.1:4000")
	t.Setenv("GRANJA_DB_PATH", "/tmp/other.db")
	t.Setenv("GRANJA_WORKER_IMAGE", "worker:test")
	t.Setenv("GRANJA_PI_MODEL", "provider/model")
	t.Setenv("GRANJA_PI_THINKING", "low")

	cfg := Load()

	if cfg.Addr != "127.0.0.1:4000" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, "127.0.0.1:4000")
	}
	if cfg.DBPath != "/tmp/other.db" {
		t.Errorf("DBPath = %q, want %q", cfg.DBPath, "/tmp/other.db")
	}
	if cfg.DockerWorkerImage != "worker:test" {
		t.Errorf("DockerWorkerImage = %q, want %q", cfg.DockerWorkerImage, "worker:test")
	}
	if cfg.PiModel != "provider/model" {
		t.Errorf("PiModel = %q, want %q", cfg.PiModel, "provider/model")
	}
	if cfg.PiThinking != "low" {
		t.Errorf("PiThinking = %q, want %q", cfg.PiThinking, "low")
	}
}
