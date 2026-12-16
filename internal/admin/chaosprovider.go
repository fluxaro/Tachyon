package admin

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/fluxaro/tachyon/internal/provider"
)

type chaosProvider struct {
	inner provider.Provider
	reg   *ChaosRegistry
}

// Wrap decorates inner with fault injection driven by reg.
func Wrap(inner provider.Provider, reg *ChaosRegistry) provider.Provider {
	if inner == nil || reg == nil {
		return inner
	}
	return &chaosProvider{inner: inner, reg: reg}
}

func (c *chaosProvider) Name() string {
	return c.inner.Name()
}

func (c *chaosProvider) Chat(ctx context.Context, req *provider.ChatRequest) (*provider.ChatResponse, error) {
	if err := c.maybeInject(ctx); err != nil {
		return nil, err
	}
	return c.inner.Chat(ctx, req)
}

func (c *chaosProvider) ChatStream(ctx context.Context, req *provider.ChatRequest) (provider.Stream, error) {
	if err := c.maybeInject(ctx); err != nil {
		return nil, err
	}
	return c.inner.ChatStream(ctx, req)
}

func (c *chaosProvider) Embed(ctx context.Context, req *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	if err := c.maybeInject(ctx); err != nil {
		return nil, err
	}
	return c.inner.Embed(ctx, req)
}

func (c *chaosProvider) CloseIdleConnections() {
	if ic, ok := c.inner.(interface{ CloseIdleConnections() }); ok {
		ic.CloseIdleConnections()
	}
}

func (c *chaosProvider) maybeInject(ctx context.Context) error {
	rule, ok := c.reg.Match(c.inner.Name())
	if !ok {
		return nil
	}

	name := c.inner.Name()
	switch rule.Mode {
	case ChaosModeError429:
		return &provider.ProviderError{
			Provider:  name,
			Status:    http.StatusTooManyRequests,
			Retryable: true,
			Err:       fmt.Errorf("%w: 429 rate limited", ErrChaosInjected),
		}
	case ChaosModeError500:
		return &provider.ProviderError{
			Provider:  name,
			Status:    http.StatusInternalServerError,
			Retryable: true,
			Err:       fmt.Errorf("%w: 500 internal error", ErrChaosInjected),
		}
	case ChaosModeDrop:
		return &provider.ProviderError{
			Provider:  name,
			Status:    http.StatusBadGateway,
			Retryable: true,
			Err:       fmt.Errorf("%w: %w", ErrChaosInjected, io.ErrUnexpectedEOF),
		}
	case ChaosModeLatency:
		timer := time.NewTimer(time.Duration(rule.LatencyMs) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	case ChaosModeHang:
		<-ctx.Done()
		return &provider.ProviderError{
			Provider:  name,
			Status:    http.StatusGatewayTimeout,
			Retryable: true,
			Err:       fmt.Errorf("%w: %w", ErrChaosInjected, ctx.Err()),
		}
	default:
		return nil
	}
}
