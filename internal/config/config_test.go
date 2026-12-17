package config

import (
	"testing"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
)

func TestNewEnvReadsEnvContents(t *testing.T) {
	t.Setenv("ENV_CONTENTS", "[Basic]\nEnv = \"release\"\nLogLevel = \"warn\"\n")
	if cfg := NewEnv(); cfg.Basic.Env != "release" || cfg.Basic.LogLevel != "warn" {
		t.Fatalf("ENV_CONTENTS not loaded: %+v", cfg.Basic)
	}
	if level, format := log.Effective(); level != "warn" || format != "json" {
		t.Fatalf("logger not configured from [Basic]: %s %s", level, format)
	}
}

func TestConfigureLoggingEnvOverrides(t *testing.T) {
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("LOG_FORMAT", "console")
	ConfigureLogging(Basic{Env: "release", LogLevel: "error", LogFormat: "json"})
	if level, format := log.Effective(); level != "debug" || format != "console" {
		t.Fatalf("LOG_LEVEL / LOG_FORMAT did not override: %s %s", level, format)
	}
	t.Setenv("LOG_LEVEL", "loud")
	t.Setenv("LOG_FORMAT", "")
	ConfigureLogging(Basic{Env: "release"})
	if level, format := log.Effective(); level != "info" || format != "json" {
		t.Fatalf("an invalid LOG_LEVEL must fall back to info: %s %s", level, format)
	}
}

func TestNewEnvHttpAddress(t *testing.T) {
	for _, tc := range []struct{ name, toml, want string }{
		{"empty defaults to loopback", "[Basic]\nEnv = \"release\"\n", "127.0.0.1:8017"},
		{"explicit address kept", "[Basic]\nEnv = \"release\"\nHttpAddress = \"0.0.0.0:8017\"\n", "0.0.0.0:8017"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			EnvConfig = Env{}
			t.Setenv("ENV_CONTENTS", tc.toml)
			if got := NewEnv().Basic.HttpAddress; got != tc.want {
				t.Fatalf("HttpAddress = %q, want %q", got, tc.want)
			}
		})
	}
}
