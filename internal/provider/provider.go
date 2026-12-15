package provider

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrTTFTTimeout is returned when an upstream stream fails to produce a
// non-empty chunk within the configured TTFT timeout.
var ErrTTFTTimeout = errors.New("provider: ttft timeout")

// Provider defines the interface implemented by upstream LLM providers.
type Provider interface {
	Name() string
	Chat(ctx context.Context, req *ChatRequest) (*ChatResponse, error)
	ChatStream(ctx context.Context, req *ChatRequest) (Stream, error)
	Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error)
}

// Stream is a pull-based stream of chat completion chunks.
type Stream interface {
	Recv() (*Chunk, error) // io.EOF at normal end
	Usage() *Usage         // valid after EOF, nil if upstream gave none
	Close() error
}

// ProviderError represents an error returned by an upstream provider.
type ProviderError struct { //nolint:revive // name specified by project spec
	Provider   string
	Status     int
	Retryable  bool
	RetryAfter time.Duration
	Err        error
}

// Error implements the error interface.
func (e *ProviderError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("provider %s (status %d): %v", e.Provider, e.Status, e.Err)
	}
	return fmt.Sprintf("provider %s (status %d)", e.Provider, e.Status)
}

// Unwrap returns the underlying error.
func (e *ProviderError) Unwrap() error {
	return e.Err
}

// IsRetryable reports whether err (or any wrapped error in its chain) is a
// retryable *ProviderError.
func IsRetryable(err error) bool {
	var pe *ProviderError
	if errors.As(err, &pe) {
		return pe.Retryable
	}
	return false
}

// ClassifyStatus reports whether an HTTP status code from an upstream provider
// is retryable.
func ClassifyStatus(status int) bool {
	switch status {
	case 429, 500, 502, 503, 504:
		return true
	default:
		return false
	}
}
