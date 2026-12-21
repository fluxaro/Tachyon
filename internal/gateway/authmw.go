package gateway

import (
	"context"
	"net/http"
	"strings"

	"github.com/fluxaro/tachyon/internal/auth"
)

type ctxKeyPrincipal struct{}

// PrincipalFromContext returns the authenticated Principal stored in ctx, if any.
func PrincipalFromContext(ctx context.Context) (*auth.Principal, bool) {
	p, ok := ctx.Value(ctxKeyPrincipal{}).(*auth.Principal)
	return p, ok && p != nil
}

// WithPrincipal returns a child context carrying principal p.
func WithPrincipal(ctx context.Context, p *auth.Principal) context.Context {
	return context.WithValue(ctx, ctxKeyPrincipal{}, p)
}

// TokenVerifier verifies bearer tokens and authorizes model access.
type TokenVerifier interface {
	Verify(ctx context.Context, authHeader string) (*auth.Principal, error)
	AuthorizeModel(p *auth.Principal, model string) error
}

// AuthMiddleware enforces virtual-key authentication on API routes while
// excluding /healthz, /readyz, /metrics, and /admin. When authN is nil,
// requests pass through (single-user M1 mode without Postgres/static keys).
func AuthMiddleware(authN TokenVerifier) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if authN == nil || isAuthExcluded(r.URL.Path) {
				next.ServeHTTP(w, r)
				return
			}

			authHeader := r.Header.Get("Authorization")
			if authHeader == "" {
				if xKey := strings.TrimSpace(r.Header.Get("x-api-key")); xKey != "" {
					authHeader = "Bearer " + xKey
				}
			}

			p, err := authN.Verify(r.Context(), authHeader)
			if err != nil {
				WriteError(w, http.StatusUnauthorized, ErrTypeAuthentication, "invalid_api_key", "invalid API key")
				return
			}

			ctx := WithPrincipal(r.Context(), p)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func isAuthExcluded(path string) bool {
	if path == "/" || path == "/healthz" || path == "/readyz" || path == "/metrics" || path == "/admin" || path == "/ui" {
		return true
	}
	return strings.HasPrefix(path, "/admin/") || strings.HasPrefix(path, "/ui/")
}
