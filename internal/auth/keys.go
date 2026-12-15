// Package auth implements virtual API key generation, SHA-256 hashing,
// cached verification, model allowlist matching, and system-prompt injection.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"path"
	"strings"

	"github.com/fluxaro/tachyon/internal/provider"
)

const (
	keyPrefixTag    = "tch-live-"
	keyRandomLen    = 32
	storedPrefixLen = 12
	base62Alphabet  = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	// maxValidByte is the largest multiple of 62 <= 256 (248) for rejection sampling.
	maxValidByte = 256 - (256 % len(base62Alphabet))
)

// GenerateKey creates a new virtual API key ("tch-live-" + 32 base62 chars),
// returning the plaintext key (to be shown once), its 12-char prefix, and its
// 32-byte SHA-256 hash.
func GenerateKey() (raw, prefix string, hash []byte, err error) {
	var out [keyRandomLen]byte
	var buf [64]byte
	filled := 0
	for filled < keyRandomLen {
		if _, err := rand.Read(buf[:]); err != nil {
			return "", "", nil, fmt.Errorf("auth: generate random key: %w", err)
		}
		for _, b := range buf {
			if int(b) >= maxValidByte {
				continue
			}
			out[filled] = base62Alphabet[int(b)%len(base62Alphabet)]
			filled++
			if filled == keyRandomLen {
				break
			}
		}
	}

	raw = keyPrefixTag + string(out[:])
	prefix = PrefixOf(raw)
	hash = HashKey(raw)
	return raw, prefix, hash, nil
}

// HashKey returns the SHA-256 digest of raw.
func HashKey(raw string) []byte {
	sum := sha256.Sum256([]byte(raw))
	return sum[:]
}

// PrefixOf returns the safe-to-log prefix (up to 12 characters) of a key.
func PrefixOf(raw string) string {
	if len(raw) <= storedPrefixLen {
		return raw
	}
	return raw[:storedPrefixLen]
}

// MatchModel reports whether model matches any glob pattern in allowed.
// An empty allowlist denies all models.
func MatchModel(allowed []string, model string) bool {
	if len(allowed) == 0 || model == "" {
		return false
	}
	for _, pat := range allowed {
		if pat == "*" {
			return true
		}
		if ok, err := path.Match(pat, model); err == nil && ok {
			return true
		}
	}
	return false
}

// InjectSystemPrompt prepends systemPrompt as the first system message while
// preserving any client-supplied system and conversation messages after it.
func InjectSystemPrompt(messages []provider.Message, systemPrompt string) []provider.Message {
	if strings.TrimSpace(systemPrompt) == "" {
		return messages
	}
	out := make([]provider.Message, 0, len(messages)+1)
	out = append(out, provider.Message{
		Role:    "system",
		Content: provider.NewTextContent(systemPrompt),
	})
	out = append(out, messages...)
	return out
}
