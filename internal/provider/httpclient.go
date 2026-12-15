// Package provider defines canonical LLM request/response types, the
// Provider/Stream interfaces, and upstream provider adapters.
package provider

import (
	"net/http"
	"time"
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

// NewHTTPClient returns a shared *http.Client using NewTransport(opts).
// Client.Timeout is intentionally left unset so streaming responses are not
// terminated prematurely; callers enforce deadlines via request contexts.
func NewHTTPClient(opts TransportOptions) *http.Client {
	return &http.Client{
		Transport: NewTransport(opts),
	}
}
