package gateway

import (
	"fmt"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
)

const (
	defaultOpenAIBaseURL   = "https://api.openai.com/v1"
	defaultDeepSeekBaseURL = "https://api.deepseek.com/v1"
)

// BuildProviders constructs configured upstream Provider adapters keyed by
// provider name.
func BuildProviders(cfgs []config.ProviderConfig, version string) (map[string]provider.Provider, error) {
	out := make(map[string]provider.Provider, len(cfgs))
	for _, c := range cfgs {
		switch c.Type {
		case "openai", "deepseek", "openai_compat":
			baseURL := c.BaseURL
			if baseURL == "" {
				if c.Type == "deepseek" {
					baseURL = defaultDeepSeekBaseURL
				} else {
					baseURL = defaultOpenAIBaseURL
				}
			}
			out[c.Name] = provider.NewOpenAI(provider.OpenAIOptions{
				Name:              c.Name,
				BaseURL:           baseURL,
				APIKey:            c.APIKey,
				Headers:           c.Headers,
				Timeout:           c.Timeout,
				TTFTTimeout:       c.TTFTTimeout,
				MaxIdleConns:      c.MaxIdleConns,
				ForceIncludeUsage: true,
				Version:           version,
			})
		case "ollama":
			out[c.Name] = provider.NewOllama(provider.OllamaOptions{
				Name:         c.Name,
				BaseURL:      c.BaseURL,
				Headers:      c.Headers,
				Timeout:      c.Timeout,
				TTFTTimeout:  c.TTFTTimeout,
				MaxIdleConns: c.MaxIdleConns,
				Version:      version,
			})
		default:
			return nil, fmt.Errorf("gateway: provider %q type %q is not supported yet", c.Name, c.Type)
		}
	}
	return out, nil
}

type routerAdapter struct {
	r *router.Router
}

// NewRouterAdapter wraps a *router.Router to satisfy gateway.Router.
func NewRouterAdapter(r *router.Router) Router {
	return &routerAdapter{r: r}
}

func (a *routerAdapter) Plan(model string) ([]Target, error) {
	cands, err := a.r.Plan(model, nil)
	if err != nil {
		return nil, err
	}
	targets := make([]Target, len(cands))
	for i, c := range cands {
		targets[i] = Target{
			Provider:      c.Provider,
			UpstreamModel: c.UpstreamModel,
			Prices:        c.Prices,
		}
	}
	return targets, nil
}
