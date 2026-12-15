package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const validMinimalYAML = `
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
    api_key: sk-secret-123
models:
  - name: gpt-4o
    strategy: weighted
    targets:
      - provider: p1
        upstream_model: gpt-4o
        weight: 100
        input_price_per_mtok_usd: 2.5
        output_price_per_mtok_usd: 10.0
`

func TestLoadBytesValidAndDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := LoadBytes([]byte(validMinimalYAML))
	if err != nil {
		t.Fatalf("LoadBytes failed: %v", err)
	}

	if cfg.Server.Listen != ":8080" {
		t.Errorf("Listen = %q, want :8080", cfg.Server.Listen)
	}
	if cfg.Server.ReadHeaderTimeout != 10*time.Second {
		t.Errorf("ReadHeaderTimeout = %v, want 10s", cfg.Server.ReadHeaderTimeout)
	}
	if cfg.Providers[0].Timeout != 60*time.Second {
		t.Errorf("Provider.Timeout = %v, want 60s", cfg.Providers[0].Timeout)
	}
	if cfg.Telemetry.QueueSize != 10000 {
		t.Errorf("QueueSize = %d, want 10000", cfg.Telemetry.QueueSize)
	}
	if cfg.Log.Level != "info" || cfg.Log.Format != "json" {
		t.Errorf("Log = %+v, want info/json", cfg.Log)
	}

	target := cfg.Models[0].Targets[0]
	if target.InputPriceMicroUSD != 2_500_000 {
		t.Errorf("InputPriceMicroUSD = %d, want 2500000", target.InputPriceMicroUSD)
	}
	if target.OutputPriceMicroUSD != 10_000_000 {
		t.Errorf("OutputPriceMicroUSD = %d, want 10000000", target.OutputPriceMicroUSD)
	}
}

func TestLoadBytesValidationErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		yaml        string
		wantSubstrs []string
	}{
		{
			name: "invalid listen",
			yaml: `
server:
  listen: "bad-listen"
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
models:
  - name: m1
    targets:
      - provider: p1
        upstream_model: gpt-4o
        weight: 1
`,
			wantSubstrs: []string{"server.listen"},
		},
		{
			name: "duplicate provider and unknown type",
			yaml: `
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
  - name: p1
    type: bogus
    base_url: "not-a-url"
models:
  - name: m1
    targets:
      - provider: p1
        upstream_model: gpt-4o
        weight: 1
`,
			wantSubstrs: []string{"duplicate provider name", "unsupported type", "invalid base_url"},
		},
		{
			name: "duplicate model and invalid strategy",
			yaml: `
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
models:
  - name: m1
    strategy: round_robin
    targets:
      - provider: p1
        upstream_model: gpt-4o
        weight: 1
  - name: m1
    targets:
      - provider: p1
        upstream_model: gpt-4o
        weight: 1
`,
			wantSubstrs: []string{"unsupported strategy", "duplicate model name"},
		},
		{
			name: "unknown target provider and zero weights and negative price",
			yaml: `
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
models:
  - name: m1
    strategy: weighted
    targets:
      - provider: missing
        upstream_model: gpt-4o
        weight: 0
        input_price_per_mtok_usd: -1
`,
			wantSubstrs: []string{"unknown provider", "input_price_per_mtok_usd", "weight > 0"},
		},
		{
			name: "negative weight",
			yaml: `
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
models:
  - name: m1
    strategy: priority
    targets:
      - provider: p1
        upstream_model: gpt-4o
        weight: -5
`,
			wantSubstrs: []string{"weight must be >= 0"},
		},
		{
			name: "unknown yaml field rejected",
			yaml: `
unknown_top_level: true
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
`,
			wantSubstrs: []string{"field unknown_top_level not found"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := LoadBytes([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			msg := err.Error()
			for _, sub := range tc.wantSubstrs {
				if !strings.Contains(msg, sub) {
					t.Errorf("error %q missing substring %q", msg, sub)
				}
			}
		})
	}
}

func TestLoadBytesEnvExpansion(t *testing.T) {
	t.Setenv("TACHYON_TEST_KEY", "sk-live-999")
	t.Setenv("TACHYON_TEST_PASS", "p@ss$word!123")

	yamlData := `
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
    api_key: "${TACHYON_TEST_KEY}"
redis:
  addr: "${TACHYON_UNSET_ADDR:-localhost:6379}"
  password: "${TACHYON_TEST_PASS}"
admin:
  bootstrap_token: "bare$dollar"
models:
  - name: m1
    targets:
      - provider: p1
        upstream_model: gpt-4o
        weight: 1
`
	cfg, err := LoadBytes([]byte(yamlData))
	if err != nil {
		t.Fatalf("LoadBytes failed: %v", err)
	}
	if cfg.Providers[0].APIKey != "sk-live-999" {
		t.Errorf("APIKey = %q, want sk-live-999", cfg.Providers[0].APIKey)
	}
	if cfg.Redis.Addr != "localhost:6379" {
		t.Errorf("Redis.Addr = %q, want localhost:6379", cfg.Redis.Addr)
	}
	if cfg.Redis.Password != "p@ss$word!123" {
		t.Errorf("Redis.Password = %q, want p@ss$word!123", cfg.Redis.Password)
	}
	if cfg.Admin.BootstrapToken != "bare$dollar" {
		t.Errorf("BootstrapToken = %q, want bare$dollar", cfg.Admin.BootstrapToken)
	}
}

func TestLoadBytesEnvMissingVarFails(t *testing.T) {
	yamlData := `
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
    api_key: "${TACHYON_DEFINITELY_UNSET_VAR}"
`
	_, err := LoadBytes([]byte(yamlData))
	if err == nil {
		t.Fatal("expected error for unset env var, got nil")
	}
	if !strings.Contains(err.Error(), "TACHYON_DEFINITELY_UNSET_VAR") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestConfigRedacted(t *testing.T) {
	t.Parallel()

	yamlData := `
providers:
  - name: p1
    type: openai
    base_url: https://api.openai.com/v1
    api_key: "sk-super-secret"
redis:
  addr: "localhost:6379"
  password: "redis-secret-password"
postgres:
  dsn: "postgres://tachyon:pg-secret-password@localhost:5432/tachyon?sslmode=disable"
admin:
  enabled: true
  bootstrap_token: "admin-secret-token"
models:
  - name: m1
    targets:
      - provider: p1
        upstream_model: gpt-4o
        weight: 1
`
	cfg, err := LoadBytes([]byte(yamlData))
	if err != nil {
		t.Fatalf("LoadBytes failed: %v", err)
	}
	red := cfg.Redacted()

	if red.Providers[0].APIKey != "***" {
		t.Errorf("redacted APIKey = %q, want ***", red.Providers[0].APIKey)
	}
	if red.Redis.Password != "***" {
		t.Errorf("redacted Redis.Password = %q, want ***", red.Redis.Password)
	}
	if strings.Contains(red.Postgres.DSN, "pg-secret-password") {
		t.Errorf("redacted DSN leaked password: %q", red.Postgres.DSN)
	}
	if !strings.Contains(red.Postgres.DSN, "***") {
		t.Errorf("redacted DSN missing ***: %q", red.Postgres.DSN)
	}
	if red.Admin.BootstrapToken != "***" {
		t.Errorf("redacted BootstrapToken = %q, want ***", red.Admin.BootstrapToken)
	}
	if cfg.Providers[0].APIKey != "sk-super-secret" {
		t.Errorf("original config mutated")
	}
}

func TestExampleConfigLoads(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "sk-example-key")

	path := filepath.Join("..", "..", "tachyon.example.yaml")
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load(%s) failed: %v", path, err)
	}
	if len(cfg.Providers) == 0 || len(cfg.Models) == 0 {
		t.Fatalf("expected providers and models in example config")
	}
}

func FuzzLoad(f *testing.F) {
	f.Add([]byte(validMinimalYAML))
	f.Add([]byte(`{}`))
	f.Add([]byte(`providers: [`))
	f.Add([]byte(`server: {listen: ":8080"}`))

	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = LoadBytes(data)
	})
}
