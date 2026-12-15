package auth

import (
	"sync"
	"time"

	"github.com/fluxaro/tachyon/internal/store"
)

const (
	defaultCacheTTL     = 30 * time.Second
	defaultCacheMaxSize = 10_000
)

type cacheEntry struct {
	key       *store.VirtualKey
	notFound  bool
	expiresAt time.Time
}

type keyCache struct {
	mu      sync.RWMutex
	entries map[[32]byte]cacheEntry
	ttl     time.Duration
	maxSize int
	clock   func() time.Time
}

func newKeyCache(ttl time.Duration, maxSize int, clock func() time.Time) *keyCache {
	if ttl <= 0 {
		ttl = defaultCacheTTL
	}
	if maxSize <= 0 {
		maxSize = defaultCacheMaxSize
	}
	if clock == nil {
		clock = time.Now
	}
	return &keyCache{
		entries: make(map[[32]byte]cacheEntry),
		ttl:     ttl,
		maxSize: maxSize,
		clock:   clock,
	}
}

func (c *keyCache) get(hash [32]byte) (cacheEntry, bool) {
	now := c.clock()
	c.mu.RLock()
	ent, ok := c.entries[hash]
	c.mu.RUnlock()
	if !ok {
		return cacheEntry{}, false
	}
	if !now.Before(ent.expiresAt) {
		c.mu.Lock()
		delete(c.entries, hash)
		c.mu.Unlock()
		return cacheEntry{}, false
	}
	return ent, true
}

func (c *keyCache) setPositive(hash [32]byte, k *store.VirtualKey) {
	c.set(hash, cacheEntry{key: k, expiresAt: c.clock().Add(c.ttl)})
}

func (c *keyCache) setNegative(hash [32]byte) {
	c.set(hash, cacheEntry{notFound: true, expiresAt: c.clock().Add(c.ttl)})
}

func (c *keyCache) set(hash [32]byte, ent cacheEntry) {
	now := c.clock()
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.entries) >= c.maxSize {
		for k, v := range c.entries {
			if !now.Before(v.expiresAt) {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= c.maxSize {
			for k := range c.entries {
				delete(c.entries, k)
				break
			}
		}
	}
	c.entries[hash] = ent
}

func (c *keyCache) invalidateByID(keyID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, v := range c.entries {
		if v.key != nil && v.key.ID == keyID {
			delete(c.entries, k)
		}
	}
}
