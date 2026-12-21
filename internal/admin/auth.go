// Package admin implements the Tachyon admin REST API, live SSE trace feed,
// and chaos fault-injection controls under /admin/api/*.
package admin

import (
	"crypto/subtle"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const adminRateLimitPerMin = 60

type ipBucket struct {
	minute int64
	count  int
}

type ipRateLimiter struct {
	mu      sync.Mutex
	clock   func() time.Time
	limit   int
	buckets map[string]ipBucket
}

func newIPRateLimiter(clock func() time.Time, limit int) *ipRateLimiter {
	if clock == nil {
		clock = time.Now
	}
	if limit <= 0 {
		limit = adminRateLimitPerMin
	}
	return &ipRateLimiter{
		clock:   clock,
		limit:   limit,
		buckets: make(map[string]ipBucket),
	}
}

func (l *ipRateLimiter) allow(remoteAddr string) bool {
	ip := extractIP(remoteAddr)
	nowMin := l.clock().Unix() / 60

	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.buckets) > 10000 {
		for k, b := range l.buckets {
			if b.minute < nowMin {
				delete(l.buckets, k)
			}
		}
	}

	b := l.buckets[ip]
	if b.minute != nowMin {
		b = ipBucket{minute: nowMin, count: 0}
	}
	if b.count >= l.limit {
		return false
	}
	b.count++
	l.buckets[ip] = b
	return true
}

func extractIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddr))
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(remoteAddr)
}

// authMiddleware enforces per-IP rate limiting (60 req/min) and constant-time
// bearer token authentication against bootstrapToken.
func authMiddleware(token string, oidc *OIDCHandler, rl *ipRateLimiter, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rl != nil && !rl.allow(r.RemoteAddr) {
				writeError(w, http.StatusTooManyRequests, "rate_limit_error", "admin_rate_limited", "too many admin requests")
				return
			}

			if strings.HasPrefix(r.URL.Path, "/admin/api/auth/oidc/") || r.URL.Path == "/admin/api/auth/logout" {
				next.ServeHTTP(w, r)
				return
			}

			if _, ok := oidc.verifySessionCookie(r); ok {
				next.ServeHTTP(w, r)
				return
			}

			got := extractBearer(r.Header.Get("Authorization"))
			if token == "" || len(got) == 0 || subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
				if logger != nil {
					logger.Warn("admin auth rejected", "remote_ip", extractIP(r.RemoteAddr), "path", r.URL.Path)
				}
				writeError(w, http.StatusUnauthorized, "authentication_error", "invalid_admin_token", "invalid admin token")
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func extractBearer(header string) string {
	header = strings.TrimSpace(header)
	if len(header) < 7 || !strings.EqualFold(header[:7], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(header[7:])
}
