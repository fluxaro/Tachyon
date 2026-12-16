// Package provider defines canonical LLM request/response types, the
// Provider/Stream interfaces, and upstream provider adapters.
package provider

import (
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	defaultMaxIdleConnsPerHost = 100
	defaultIdleConnTimeout     = 90 * time.Second
	defaultResponseHeaderWait  = 30 * time.Second
)

// TransportOptions configures the shared HTTP transport for a provider.
type TransportOptions struct {
	MaxIdleConnsPerHost int
	TTFTTimeout         time.Duration
}

// NewTransport builds a tuned *http.Transport for upstream provider requests.
func NewTransport(opts TransportOptions) *http.Transport {
	perHost := opts.MaxIdleConnsPerHost
	if perHost <= 0 {
		perHost = defaultMaxIdleConnsPerHost
	}
	maxIdle := perHost * 2
	if maxIdle < defaultMaxIdleConnsPerHost {
		maxIdle = defaultMaxIdleConnsPerHost
	}
	respHeaderTimeout := opts.TTFTTimeout
	if respHeaderTimeout <= 0 {
		respHeaderTimeout = defaultResponseHeaderWait
	}

	return &http.Transport{
		MaxIdleConns:          maxIdle,
		MaxIdleConnsPerHost:   perHost,
		IdleConnTimeout:       defaultIdleConnTimeout,
		ResponseHeaderTimeout: respHeaderTimeout,
		ForceAttemptHTTP2:     true,
		DisableCompression:    false,
	}
}

type idleClosingTransport struct {
	http.RoundTripper
	base *http.Transport
}

func (t *idleClosingTransport) CloseIdleConnections() {
	t.base.CloseIdleConnections()
}

// NewHTTPClient returns a shared *http.Client using NewTransport(opts) wrapped
// with OpenTelemetry traceparent propagation.
// Client.Timeout is intentionally left unset so streaming responses are not
// terminated prematurely; callers enforce deadlines via request contexts.
func NewHTTPClient(opts TransportOptions) *http.Client {
	base := NewTransport(opts)
	return &http.Client{
		Transport: &idleClosingTransport{
			RoundTripper: otelhttp.NewTransport(base),
			base:         base,
		},
	}
}
