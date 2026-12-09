package config

import (
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	Addr              string
	DBPath            string
	DockerWorkerImage string
	PiModel           string
	PiThinking        string
}

func Load() Config {
	return Config{
		Addr:              getEnv("GRANJA_ADDR", ":3000"),
		DBPath:            getEnv("GRANJA_DB_PATH", "granja.db"),
		DockerWorkerImage: getEnv("GRANJA_WORKER_IMAGE", "granja-worker:latest"),
		PiModel:           getEnv("GRANJA_PI_MODEL", "openai-codex/gpt-5.3"),
		PiThinking:        getEnv("GRANJA_PI_THINKING", "high"),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

const maxAgentsEnv = "GRANJA_MAX_AGENTS"

// MaxAgents is the factory-wide cap on concurrent agent invocations.
// There is no default: when Configured is false the dispatcher must refuse to dispatch.
type MaxAgents struct {
	Value      int
	Configured bool
}

// MaxAgentsFromEnv reads GRANJA_MAX_AGENTS. Unset or empty means not configured
// (no error). Any other value must be a positive base-10 integer written with
// digits only that fits in int; anything else is an error and not configured.
func MaxAgentsFromEnv() (MaxAgents, error) {
	raw := os.Getenv(maxAgentsEnv)
	if raw == "" {
		return MaxAgents{}, nil
	}
	invalid := fmt.Errorf("%s=%q is invalid: it must be a positive base-10 integer (digits only, no sign, spaces, separators or fraction) that fits in int", maxAgentsEnv, raw)
	for _, c := range raw {
		if c < '0' || c > '9' {
			return MaxAgents{}, invalid
		}
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return MaxAgents{}, invalid
	}
	return MaxAgents{Value: n, Configured: true}, nil
}
