package auth

import (
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/fluxaro/tachyon/internal/store"
)

var (
	// ErrMissingKey is returned when no bearer token is provided.
	ErrMissingKey = errors.New("auth: missing api key")
	// ErrInvalidKey is returned when the provided API key is unknown or malformed.
	ErrInvalidKey = errors.New("auth: invalid api key")
	// ErrExpired is returned when the virtual key has passed its expiration time.
	ErrExpired = errors.New("auth: api key expired")
	// ErrRevoked is returned when the virtual key has been revoked.
	ErrRevoked = errors.New("auth: api key revoked")
	// ErrModelNotAllowed is returned when the key is not permitted to use the requested model.
	ErrModelNotAllowed = errors.New("auth: model not allowed")
)

// Principal represents an authenticated virtual API key.
type Principal struct {
	KeyID          string
	Name           string
	KeyPrefix      string
	AllowedModels  []string
	RPM            int
	TPM            int
	BudgetMicroUSD int64
	SystemPrompt   string
	CacheNamespace string
	AuditEnabled   bool
	TeamID         string
	ExpiresAt      *time.Time
	Metadata       map[string]any
}

// KeyLookup is the consumer-side store interface used by Authenticator.
type KeyLookup interface {
	GetByHash(ctx context.Context, keyHash []byte) (*store.VirtualKey, error)
}

// Options configures an Authenticator.
type Options struct {
	CacheTTL     time.Duration
	CacheMaxSize int
	Clock        func() time.Time
	Logger       *slog.Logger
	StaticKeys   []store.VirtualKey
}

// Authenticator verifies virtual API keys using an in-memory TTL cache,
// singleflight miss coalescing, and a Postgres store (or static fallback keys).
type Authenticator struct {
	store      KeyLookup
	cache      *keyCache
	sf         singleflight.Group
	clock      func() time.Time
	logger     *slog.Logger
	staticKeys []store.VirtualKey
}

// NewAuthenticator creates an Authenticator backed by lookup (may be nil when
// using StaticKeys).
func NewAuthenticator(lookup KeyLookup, opts Options) *Authenticator {
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	static := make([]store.VirtualKey, len(opts.StaticKeys))
	copy(static, opts.StaticKeys)

	return &Authenticator{
		store:      lookup,
		cache:      newKeyCache(opts.CacheTTL, opts.CacheMaxSize, clock),
		clock:      clock,
		logger:     logger,
		staticKeys: static,
	}
}

// Verify authenticates a raw Authorization header value (e.g. "Bearer tch-live-...").
func (a *Authenticator) Verify(ctx context.Context, authHeader string) (*Principal, error) {
	token := extractBearer(authHeader)
	if token == "" {
		return nil, ErrMissingKey
	}

	prefix := PrefixOf(token)
	hashSlice := HashKey(token)
	var hashArr [32]byte
	copy(hashArr[:], hashSlice)

	vk, err := a.resolveKey(ctx, hashArr, hashSlice, prefix)
	if err != nil {
		return nil, err
	}

	if subtle.ConstantTimeCompare(vk.KeyHash, hashSlice) != 1 {
		a.logger.Warn("api key hash mismatch", "key_prefix", prefix)
		return nil, ErrInvalidKey
	}
	if vk.RevokedAt != nil {
		a.logger.Warn("api key rejected", "reason", "revoked", "key_prefix", vk.KeyPrefix)
		return nil, ErrRevoked
	}
	if vk.ExpiresAt != nil && !a.clock().Before(*vk.ExpiresAt) {
		a.logger.Warn("api key rejected", "reason", "expired", "key_prefix", vk.KeyPrefix)
		return nil, ErrExpired
	}

	var meta map[string]any
	if len(vk.Metadata) > 0 {
		_ = json.Unmarshal(vk.Metadata, &meta)
	}

	return &Principal{
		KeyID:          vk.ID,
		Name:           vk.Name,
		KeyPrefix:      vk.KeyPrefix,
		AllowedModels:  append([]string(nil), vk.AllowedModels...),
		RPM:            vk.RPMLimit,
		TPM:            vk.TPMLimit,
		BudgetMicroUSD: vk.BudgetMicroUSD,
		SystemPrompt:   vk.SystemPrompt,
		CacheNamespace: vk.CacheNamespace,
		AuditEnabled:   vk.AuditEnabled,
		TeamID:         vk.TeamID,
		ExpiresAt:      vk.ExpiresAt,
		Metadata:       meta,
	}, nil
}

func (a *Authenticator) resolveKey(ctx context.Context, hashArr [32]byte, hashSlice []byte, prefix string) (*store.VirtualKey, error) {
	if a.store == nil {
		for i := range a.staticKeys {
			if subtle.ConstantTimeCompare(a.staticKeys[i].KeyHash, hashSlice) == 1 {
				k := a.staticKeys[i]
				return &k, nil
			}
		}
		a.logger.Warn("api key rejected", "reason", "not_found", "key_prefix", prefix)
		return nil, ErrInvalidKey
	}

	if ent, ok := a.cache.get(hashArr); ok {
		if ent.notFound {
			a.logger.Warn("api key rejected", "reason", "not_found_cached", "key_prefix", prefix)
			return nil, ErrInvalidKey
		}
		return ent.key, nil
	}

	sfKey := hex.EncodeToString(hashSlice)
	v, err, _ := a.sf.Do(sfKey, func() (any, error) {
		vk, lookupErr := a.store.GetByHash(ctx, hashSlice)
		if lookupErr != nil {
			if errors.Is(lookupErr, store.ErrNotFound) {
				a.cache.setNegative(hashArr)
				return nil, ErrInvalidKey
			}
			return nil, lookupErr
		}
		a.cache.setPositive(hashArr, vk)
		return vk, nil
	})
	if err != nil {
		if errors.Is(err, ErrInvalidKey) {
			a.logger.Warn("api key rejected", "reason", "not_found", "key_prefix", prefix)
		}
		return nil, err
	}
	return v.(*store.VirtualKey), nil
}

// AuthorizeModel checks whether p is permitted to call model.
func (a *Authenticator) AuthorizeModel(p *Principal, model string) error {
	if p == nil || !MatchModel(p.AllowedModels, model) {
		prefix := ""
		if p != nil {
			prefix = p.KeyPrefix
		}
		a.logger.Warn("api key model denied", "key_prefix", prefix, "model", model)
		return ErrModelNotAllowed
	}
	return nil
}

// Invalidate removes any cached entries for keyID.
func (a *Authenticator) Invalidate(keyID string) {
	a.cache.invalidateByID(keyID)
}

func extractBearer(header string) string {
	header = strings.TrimSpace(header)
	if len(header) < 7 {
		return ""
	}
	if !strings.EqualFold(header[:7], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(header[7:])
}
