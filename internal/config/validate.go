package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
)

var validProviderTypes = map[string]bool{
	"openai":        true,
	"anthropic":     true,
	"gemini":        true,
	"deepseek":      true,
	"ollama":        true,
	"openai_compat": true,
}

var validStrategies = map[string]bool{
	"weighted": true,
	"priority": true,
}

// Validate checks the configuration for structural and semantic errors,
// returning all discovered problems joined via errors.Join.
func (c *Config) Validate() error {
	var errs []error

	if err := validateListen(c.Server.Listen); err != nil {
		errs = append(errs, err)
	}

	providerNames := make(map[string]bool, len(c.Providers))
	for i, p := range c.Providers {
		errs = append(errs, validateProvider(i, p, providerNames)...)
	}

	modelNames := make(map[string]bool, len(c.Models))
	for i, m := range c.Models {
		errs = append(errs, validateModel(i, m, modelNames, providerNames)...)
	}

	if c.Limits.DefaultBudgetUSD < 0 {
		errs = append(errs, errors.New("config: limits.default_budget_usd must be >= 0"))
	}

	return errors.Join(errs...)
}

func validateListen(listen string) error {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("config: server.listen %q invalid: %w", listen, err)
	}
	if port == "" {
		return fmt.Errorf("config: server.listen %q missing port", listen)
	}
	_ = host
	return nil
}

func validateProvider(idx int, p ProviderConfig, seen map[string]bool) []error {
	var errs []error
	prefix := fmt.Sprintf("config: providers[%d]", idx)

	switch {
	case p.Name == "":
		errs = append(errs, fmt.Errorf("%s: name is required", prefix))
	case seen[p.Name]:
		errs = append(errs, fmt.Errorf("%s: duplicate provider name %q", prefix, p.Name))
	default:
		seen[p.Name] = true
	}

	if !validProviderTypes[p.Type] {
		errs = append(errs, fmt.Errorf("%s (%s): unsupported type %q", prefix, p.Name, p.Type))
	}

	if p.BaseURL != "" {
		u, err := url.Parse(p.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("%s (%s): invalid base_url %q", prefix, p.Name, p.BaseURL))
		}
	} else if p.Type == "openai_compat" {
		errs = append(errs, fmt.Errorf("%s (%s): base_url is required for type %q", prefix, p.Name, p.Type))
	}

	return errs
}

func validateModel(idx int, m ModelConfig, seen map[string]bool, providers map[string]bool) []error {
	var errs []error
	prefix := fmt.Sprintf("config: models[%d]", idx)

	switch {
	case m.Name == "":
		errs = append(errs, fmt.Errorf("%s: name is required", prefix))
	case seen[m.Name]:
		errs = append(errs, fmt.Errorf("%s: duplicate model name %q", prefix, m.Name))
	default:
		seen[m.Name] = true
	}

	if !validStrategies[m.Strategy] {
		errs = append(errs, fmt.Errorf("%s (%s): unsupported strategy %q", prefix, m.Name, m.Strategy))
	}

	if len(m.Targets) == 0 {
		errs = append(errs, fmt.Errorf("%s (%s): at least one target is required", prefix, m.Name))
		return errs
	}

	hasPositiveWeight := false
	for j, t := range m.Targets {
		tPrefix := fmt.Sprintf("%s (%s).targets[%d]", prefix, m.Name, j)
		if t.Provider == "" || !providers[t.Provider] {
			errs = append(errs, fmt.Errorf("%s: unknown provider %q", tPrefix, t.Provider))
		}
		if t.UpstreamModel == "" {
			errs = append(errs, fmt.Errorf("%s: upstream_model is required", tPrefix))
		}
		if t.Weight < 0 {
			errs = append(errs, fmt.Errorf("%s: weight must be >= 0", tPrefix))
		}
		if t.Weight > 0 {
			hasPositiveWeight = true
		}
		if t.InputPricePerMTokUSD < 0 {
			errs = append(errs, fmt.Errorf("%s: input_price_per_mtok_usd must be >= 0", tPrefix))
		}
		if t.OutputPricePerMTokUSD < 0 {
			errs = append(errs, fmt.Errorf("%s: output_price_per_mtok_usd must be >= 0", tPrefix))
		}
	}

	if m.Strategy == "weighted" && !hasPositiveWeight {
		errs = append(errs, fmt.Errorf("%s (%s): weighted strategy requires at least one target with weight > 0", prefix, m.Name))
	}

	if m.Shadow != nil {
		sPrefix := fmt.Sprintf("%s (%s).shadow", prefix, m.Name)
		if m.Shadow.Provider == "" || !providers[m.Shadow.Provider] {
			errs = append(errs, fmt.Errorf("%s: unknown provider %q", sPrefix, m.Shadow.Provider))
		}
		if m.Shadow.UpstreamModel == "" {
			errs = append(errs, fmt.Errorf("%s: upstream_model is required", sPrefix))
		}
		if m.Shadow.Percent < 0 || m.Shadow.Percent > 100 {
			errs = append(errs, fmt.Errorf("%s: percent must be between 0 and 100", sPrefix))
		}
		if m.Shadow.MaxConcurrent < 0 {
			errs = append(errs, fmt.Errorf("%s: max_concurrent must be >= 0", sPrefix))
		}
	}

	return errs
}
