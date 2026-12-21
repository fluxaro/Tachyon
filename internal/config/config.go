// Package config loads, expands, validates, and redacts Tachyon YAML configuration.
package config

import (
	"bytes"
	"fmt"
	"math"
	"net/url"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const redactedValue = "***"

// Config holds the full Tachyon gateway configuration.
type Config struct {
	Server       ServerConfig       `yaml:"server"`
	Providers    []ProviderConfig   `yaml:"providers"`
	Models       []ModelConfig      `yaml:"models"`
	Redis        RedisConfig        `yaml:"redis"`
	Postgres     PostgresConfig     `yaml:"postgres"`
	Limits       LimitsConfig       `yaml:"limits"`
	Privacy      PrivacyConfig      `yaml:"privacy"`
	Guardrails   GuardrailsConfig   `yaml:"guardrails"`
	Cache        CacheConfig        `yaml:"cache"`
	Telemetry    TelemetryConfig    `yaml:"telemetry"`
	Alerts       AlertConfig        `yaml:"alerts"`
	SmartRouting SmartRoutingConfig `yaml:"smart_routing"`
	Admin        AdminConfig        `yaml:"admin"`
	Log          LogConfig          `yaml:"log"`
}

// SmartRoutingConfig configures rule-based cost/complexity prompt routing.
type SmartRoutingConfig struct {
	Enabled bool               `yaml:"enabled"`
	Rules   []SmartRoutingRule `yaml:"rules"`
}

// SmartRoutingRule matches a prompt by token bounds or regex and routes it to TargetModel.
type SmartRoutingRule struct {
	Name        string `yaml:"name"`
	SourceModel string `yaml:"source_model"`
	MaxTokens   int    `yaml:"max_tokens"`
	MinTokens   int    `yaml:"min_tokens"`
	Regex       string `yaml:"regex"`
	TargetModel string `yaml:"target_model"`
}

// AlertConfig configures outbound webhook alerting for budget thresholds and
// provider circuit breaker state transitions.
type AlertConfig struct {
	Enabled          bool   `yaml:"enabled"`
	WebhookURL       string `yaml:"webhook_url"`
	Format           string `yaml:"format"` // "json" (default), "slack", "discord"
	BudgetThresholds []int  `yaml:"budget_thresholds"`
	Secret           string `yaml:"secret"`
}

// ServerConfig configures the HTTP server.
type ServerConfig struct {
	Listen            string        `yaml:"listen"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	MaxBodyBytes      int64         `yaml:"max_body_bytes"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
	DrainDelay        time.Duration `yaml:"drain_delay"`
}

// ProviderConfig configures an upstream LLM provider.
type ProviderConfig struct {
	Name         string            `yaml:"name"`
	Type         string            `yaml:"type"`
	BaseURL      string            `yaml:"base_url"`
	APIKey       string            `yaml:"api_key"`
	Timeout      time.Duration     `yaml:"timeout"`
	TTFTTimeout  time.Duration     `yaml:"ttft_timeout"`
	Headers      map[string]string `yaml:"headers"`
	MaxIdleConns int               `yaml:"max_idle_conns"`
}

// ShadowConfig configures asynchronous traffic mirroring for a model alias.
type ShadowConfig struct {
	Provider      string  `yaml:"provider"`
	UpstreamModel string  `yaml:"upstream_model"`
	Percent       float64 `yaml:"percent"`
	MaxConcurrent int     `yaml:"max_concurrent"`
}

// ModelConfig configures a public model alias and its routing targets.
type ModelConfig struct {
	Name     string         `yaml:"name"`
	Strategy string         `yaml:"strategy"`
	Targets  []TargetConfig `yaml:"targets"`
	Shadow   *ShadowConfig  `yaml:"shadow,omitempty"`
}

// TargetConfig configures a single upstream model target for a model alias.
type TargetConfig struct {
	Provider              string  `yaml:"provider"`
	UpstreamModel         string  `yaml:"upstream_model"`
	Weight                int     `yaml:"weight"`
	Priority              int     `yaml:"priority"`
	InputPricePerMTokUSD  float64 `yaml:"input_price_per_mtok_usd"`
	OutputPricePerMTokUSD float64 `yaml:"output_price_per_mtok_usd"`
	InputPriceMicroUSD    int64   `yaml:"-"`
	OutputPriceMicroUSD   int64   `yaml:"-"`
}

// RedisConfig configures the Redis connection.
type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

// PostgresConfig configures the Postgres connection.
type PostgresConfig struct {
	DSN string `yaml:"dsn"`
}

// LimitsConfig configures default rate and budget limits.
type LimitsConfig struct {
	DefaultRPM            int     `yaml:"default_rpm"`
	DefaultTPM            int     `yaml:"default_tpm"`
	DefaultBudgetUSD      float64 `yaml:"default_budget_usd"`
	DefaultBudgetMicroUSD int64   `yaml:"-"`
}

// PrivacyConfig configures PII/secret redaction.
type PrivacyConfig struct {
	Enabled   bool     `yaml:"enabled"`
	Detectors []string `yaml:"detectors"`
}

// GuardrailsConfig configures pre-upstream prompt-injection, keyword/pattern,
// and external moderation policy checks.
type GuardrailsConfig struct {
	Enabled              bool     `yaml:"enabled"`
	BlockPromptInjection bool     `yaml:"block_prompt_injection"`
	BlockedKeywords      []string `yaml:"blocked_keywords"`
	BlockedPatterns      []string `yaml:"blocked_patterns"`
	ExternalWebhookURL   string   `yaml:"external_webhook_url"`
	FailOpen             bool     `yaml:"fail_open"`
}

// CacheConfig configures L1 (Redis) and L2 (pgvector) caching.
type CacheConfig struct {
	L1Enabled        bool          `yaml:"l1_enabled"`
	L1TTL            time.Duration `yaml:"l1_ttl"`
	L2Enabled        bool          `yaml:"l2_enabled"`
	L2Threshold      float64       `yaml:"l2_threshold"`
	L2EmbeddingModel string        `yaml:"l2_embedding_model"`
}

// TelemetryConfig configures async telemetry batching and OTLP export.
type TelemetryConfig struct {
	QueueSize     int           `yaml:"queue_size"`
	BatchSize     int           `yaml:"batch_size"`
	FlushInterval time.Duration `yaml:"flush_interval"`
	OTLPEndpoint  string        `yaml:"otlp_endpoint"`
}

// AdminConfig configures the admin API and dashboard.
type AdminConfig struct {
	Enabled        bool       `yaml:"enabled"`
	BootstrapToken string     `yaml:"bootstrap_token"`
	MetricsToken   string     `yaml:"metrics_token"`
	ChaosEnabled   bool       `yaml:"chaos_enabled"`
	OIDC           OIDCConfig `yaml:"oidc"`
}

// OIDCConfig configures OIDC/SSO login for the Admin UI.
type OIDCConfig struct {
	Enabled      bool     `yaml:"enabled"`
	IssuerURL    string   `yaml:"issuer_url"`
	ClientID     string   `yaml:"client_id"`
	ClientSecret string   `yaml:"client_secret"`
	RedirectURL  string   `yaml:"redirect_url"`
	AllowedUsers []string `yaml:"allowed_users"`
	CookieSecret string   `yaml:"cookie_secret"`
}

// LogConfig configures structured logging.
type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// Load reads, expands, decodes, applies defaults, and validates the config file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path) //nolint:gosec // path is caller-provided config file path
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	return LoadBytes(data)
}

// LoadBytes parses YAML configuration bytes, expanding ${VAR} and ${VAR:-default}
// in string values before strict YAML decoding, then applies defaults and validates.
func LoadBytes(data []byte) (*Config, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("config: parse yaml: %w", err)
	}

	var cfg Config
	if doc.Kind != 0 {
		if err := expandNode(&doc); err != nil {
			return nil, err
		}
		expanded, err := yaml.Marshal(&doc)
		if err != nil {
			return nil, fmt.Errorf("config: marshal expanded yaml: %w", err)
		}
		dec := yaml.NewDecoder(bytes.NewReader(expanded))
		dec.KnownFields(true)
		if err := dec.Decode(&cfg); err != nil {
			return nil, fmt.Errorf("config: decode yaml: %w", err)
		}
	}

	applyDefaults(&cfg)
	convertPrices(&cfg)

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func expandNode(n *yaml.Node) error {
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range n.Content {
			if err := expandNode(child); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		for i := 1; i < len(n.Content); i += 2 {
			if err := expandNode(n.Content[i]); err != nil {
				return err
			}
		}
	case yaml.ScalarNode:
		if n.Tag == "!!str" || n.Tag == "" {
			expanded, err := expandEnvString(n.Value)
			if err != nil {
				return err
			}
			if expanded != n.Value {
				n.Value = expanded
				if n.Style == 0 {
					n.Tag = ""
				}
			}
		}
	}
	return nil
}

// expandEnvString expands ${VAR} and ${VAR:-default} while leaving bare $
// characters (such as those in passwords) untouched.
func expandEnvString(s string) (string, error) {
	if !strings.Contains(s, "${") {
		return s, nil
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		if i+1 < len(s) && s[i] == '$' && s[i+1] == '{' {
			end := strings.IndexByte(s[i+2:], '}')
			if end < 0 {
				return "", fmt.Errorf("config: unclosed env var reference in %q", s)
			}
			expr := s[i+2 : i+2+end]
			name, defVal, hasDefault := strings.Cut(expr, ":-")
			if name == "" {
				return "", fmt.Errorf("config: empty env var name in %q", s)
			}
			val, ok := os.LookupEnv(name)
			if hasDefault {
				if !ok || val == "" {
					b.WriteString(defVal)
				} else {
					b.WriteString(val)
				}
			} else {
				if !ok {
					return "", fmt.Errorf("config: environment variable %q is not set", name)
				}
				b.WriteString(val)
			}
			i += 2 + end + 1
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String(), nil
}

func applyDefaults(cfg *Config) {
	if cfg.Server.Listen == "" {
		cfg.Server.Listen = ":8080"
	}
	if cfg.Server.ReadHeaderTimeout <= 0 {
		cfg.Server.ReadHeaderTimeout = 10 * time.Second
	}
	if cfg.Server.IdleTimeout <= 0 {
		cfg.Server.IdleTimeout = 120 * time.Second
	}
	if cfg.Server.MaxBodyBytes <= 0 {
		cfg.Server.MaxBodyBytes = 10 << 20
	}
	if cfg.Server.ShutdownTimeout <= 0 {
		cfg.Server.ShutdownTimeout = 15 * time.Second
	}

	for i := range cfg.Providers {
		p := &cfg.Providers[i]
		if p.Timeout <= 0 {
			p.Timeout = 60 * time.Second
		}
		if p.TTFTTimeout <= 0 {
			p.TTFTTimeout = 15 * time.Second
		}
		if p.MaxIdleConns <= 0 {
			p.MaxIdleConns = 100
		}
	}

	for i := range cfg.Models {
		if cfg.Models[i].Strategy == "" {
			cfg.Models[i].Strategy = "weighted"
		}
		if cfg.Models[i].Shadow != nil && cfg.Models[i].Shadow.MaxConcurrent <= 0 {
			cfg.Models[i].Shadow.MaxConcurrent = 8
		}
	}

	if cfg.Cache.L1TTL <= 0 {
		cfg.Cache.L1TTL = 5 * time.Minute
	}
	if cfg.Cache.L2Threshold <= 0 {
		cfg.Cache.L2Threshold = 0.95
	}

	if cfg.Telemetry.QueueSize <= 0 {
		cfg.Telemetry.QueueSize = 10000
	}
	if cfg.Telemetry.BatchSize <= 0 {
		cfg.Telemetry.BatchSize = 100
	}
	if cfg.Telemetry.FlushInterval <= 0 {
		cfg.Telemetry.FlushInterval = 2 * time.Second
	}

	if cfg.Log.Level == "" {
		cfg.Log.Level = "info"
	}
	if cfg.Log.Format == "" {
		cfg.Log.Format = "json"
	}
}

func convertPrices(cfg *Config) {
	for i := range cfg.Models {
		for j := range cfg.Models[i].Targets {
			t := &cfg.Models[i].Targets[j]
			t.InputPriceMicroUSD = usdToMicroUSD(t.InputPricePerMTokUSD)
			t.OutputPriceMicroUSD = usdToMicroUSD(t.OutputPricePerMTokUSD)
		}
	}
	cfg.Limits.DefaultBudgetMicroUSD = usdToMicroUSD(cfg.Limits.DefaultBudgetUSD)
}

func usdToMicroUSD(usd float64) int64 {
	return int64(math.Round(usd * 1_000_000))
}

// Redacted returns a deep copy of the configuration with secrets replaced by "***".
func (c *Config) Redacted() *Config {
	if c == nil {
		return nil
	}
	cp := *c

	if len(c.Providers) > 0 {
		cp.Providers = make([]ProviderConfig, len(c.Providers))
		for i, p := range c.Providers {
			if p.APIKey != "" {
				p.APIKey = redactedValue
			}
			if len(p.Headers) > 0 {
				hdrs := make(map[string]string, len(p.Headers))
				for k, v := range p.Headers {
					hdrs[k] = v
				}
				p.Headers = hdrs
			}
			cp.Providers[i] = p
		}
	}

	if len(c.Models) > 0 {
		cp.Models = make([]ModelConfig, len(c.Models))
		for i, m := range c.Models {
			if len(m.Targets) > 0 {
				targets := make([]TargetConfig, len(m.Targets))
				copy(targets, m.Targets)
				m.Targets = targets
			}
			cp.Models[i] = m
		}
	}

	if len(c.Privacy.Detectors) > 0 {
		cp.Privacy.Detectors = make([]string, len(c.Privacy.Detectors))
		copy(cp.Privacy.Detectors, c.Privacy.Detectors)
	}

	if cp.Redis.Password != "" {
		cp.Redis.Password = redactedValue
	}
	if cp.Postgres.DSN != "" {
		cp.Postgres.DSN = redactDSN(cp.Postgres.DSN)
	}
	if cp.Admin.BootstrapToken != "" {
		cp.Admin.BootstrapToken = redactedValue
	}
	if cp.Admin.MetricsToken != "" {
		cp.Admin.MetricsToken = redactedValue
	}
	if cp.Alerts.Secret != "" {
		cp.Alerts.Secret = redactedValue
	}
	if cp.Admin.OIDC.ClientSecret != "" {
		cp.Admin.OIDC.ClientSecret = redactedValue
	}
	if cp.Admin.OIDC.CookieSecret != "" {
		cp.Admin.OIDC.CookieSecret = redactedValue
	}

	return &cp
}

func redactDSN(dsn string) string {
	u, err := url.Parse(dsn)
	if err == nil && u.Scheme != "" && u.User != nil {
		if pass, hasPass := u.User.Password(); hasPass && pass != "" {
			u.User = url.UserPassword(u.User.Username(), "REDACTED_PLACEHOLDER")
			return strings.Replace(u.String(), "REDACTED_PLACEHOLDER", redactedValue, 1)
		}
		return dsn
	}
	fields := strings.Fields(dsn)
	changed := false
	for i, f := range fields {
		if strings.HasPrefix(strings.ToLower(f), "password=") {
			fields[i] = f[:len("password=")] + redactedValue
			changed = true
		}
	}
	if changed {
		return strings.Join(fields, " ")
	}
	return dsn
}
