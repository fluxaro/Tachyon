package auth

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/store"
)

type fakeKeyStore struct {
	mu    sync.Mutex
	byKey map[string]*store.VirtualKey
	calls atomic.Int32
	delay time.Duration
}

func (f *fakeKeyStore) GetByHash(_ context.Context, keyHash []byte) (*store.VirtualKey, error) {
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	f.calls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	vk, ok := f.byKey[string(keyHash)]
	if !ok {
		return nil, store.ErrNotFound
	}
	cp := *vk
	return &cp, nil
}

func TestGenerateKeyFormatAndUniqueness(t *testing.T) {
	t.Parallel()

	re := regexp.MustCompile(`^tch-live-[0-9A-Za-z]{32}$`)
	seen := make(map[string]bool, 100)
	for range 100 {
		raw, prefix, hash, err := GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		if !re.MatchString(raw) {
			t.Fatalf("invalid key format: %q", raw)
		}
		if prefix != raw[:12] || len(hash) != 32 {
			t.Fatalf("unexpected prefix=%q or hash len=%d", prefix, len(hash))
		}
		if seen[raw] {
			t.Fatalf("duplicate key generated: %q", raw)
		}
		seen[raw] = true
	}
}

func TestVerifyAllErrorKindsExpiryRevokeAndLogRedaction(t *testing.T) {
	t.Parallel()

	rawValid, prefixValid, hashValid, _ := GenerateKey()
	rawExpired, _, hashExpired, _ := GenerateKey()
	rawRevoked, _, hashRevoked, _ := GenerateKey()
	rawUnknown, _, _, _ := GenerateKey()

	now := time.Unix(1_700_000_000, 0)
	past := now.Add(-1 * time.Minute)
	revokedAt := now.Add(-5 * time.Minute)

	fs := &fakeKeyStore{
		byKey: map[string]*store.VirtualKey{
			string(hashValid): {
				ID:            "id-1",
				Name:          "valid",
				KeyPrefix:     prefixValid,
				KeyHash:       hashValid,
				AllowedModels: []string{"gpt-*"},
				SystemPrompt:  "be helpful",
			},
			string(hashExpired): {
				ID:        "id-2",
				Name:      "expired",
				KeyPrefix: PrefixOf(rawExpired),
				KeyHash:   hashExpired,
				ExpiresAt: &past,
			},
			string(hashRevoked): {
				ID:        "id-3",
				Name:      "revoked",
				KeyPrefix: PrefixOf(rawRevoked),
				KeyHash:   hashRevoked,
				RevokedAt: &revokedAt,
			},
		},
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	a := NewAuthenticator(fs, Options{
		Clock:  func() time.Time { return now },
		Logger: logger,
	})

	tests := []struct {
		name    string
		header  string
		wantErr error
	}{
		{"missing header", "", ErrMissingKey},
		{"non-bearer header", "Basic abc", ErrMissingKey},
		{"unknown key", "Bearer " + rawUnknown, ErrInvalidKey},
		{"expired key", "Bearer " + rawExpired, ErrExpired},
		{"revoked key", "Bearer " + rawRevoked, ErrRevoked},
		{"valid key", "Bearer " + rawValid, nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := a.Verify(context.Background(), tc.header)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Verify(%s) err = %v, want %v", tc.name, err, tc.wantErr)
				}
				return
			}
			if err != nil || p.KeyID != "id-1" {
				t.Fatalf("Verify valid failed: p=%+v err=%v", p, err)
			}
		})
	}

	// Revoke valid key + Invalidate cache -> Verify returns ErrRevoked.
	fs.mu.Lock()
	fs.byKey[string(hashValid)].RevokedAt = &now
	fs.mu.Unlock()
	a.Invalidate("id-1")
	if _, err := a.Verify(context.Background(), "Bearer "+rawValid); !errors.Is(err, ErrRevoked) {
		t.Fatalf("expected ErrRevoked after Invalidate, got %v", err)
	}

	// Ensure secret key suffixes never appear in logs.
	logs := logBuf.String()
	for _, secret := range []string{rawValid[12:], rawExpired[12:], rawRevoked[12:], rawUnknown[12:]} {
		if strings.Contains(logs, secret) {
			t.Fatalf("secret key suffix leaked in logs: %s", logs)
		}
	}
}

func TestSingleflightCollapses100ConcurrentMisses(t *testing.T) {
	t.Parallel()

	raw, prefix, hash, _ := GenerateKey()
	fs := &fakeKeyStore{
		delay: 30 * time.Millisecond,
		byKey: map[string]*store.VirtualKey{
			string(hash): {
				ID:            "id-sf",
				KeyPrefix:     prefix,
				KeyHash:       hash,
				AllowedModels: []string{"*"},
			},
		},
	}
	a := NewAuthenticator(fs, Options{})

	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := a.Verify(context.Background(), "Bearer "+raw)
			if err != nil || p.KeyID != "id-sf" {
				t.Errorf("Verify failed: p=%+v err=%v", p, err)
			}
		}()
	}
	wg.Wait()

	if got := fs.calls.Load(); got != 1 {
		t.Fatalf("store GetByHash calls = %d, want 1", got)
	}
}

func TestModelAllowlistSystemPromptAndStaticKeys(t *testing.T) {
	t.Parallel()

	// Allowlist globs.
	if MatchModel(nil, "gpt-4o") {
		t.Fatal("empty allowlist must deny all")
	}
	if !MatchModel([]string{"gpt-*", "claude-3-*"}, "gpt-4o-mini") {
		t.Fatal("expected gpt-* to match gpt-4o-mini")
	}
	if MatchModel([]string{"gpt-*"}, "claude-3-sonnet") {
		t.Fatal("expected gpt-* not to match claude-3-sonnet")
	}

	// System prompt injection ordering.
	msgs := []provider.Message{
		{Role: "system", Content: provider.NewTextContent("client-sys")},
		{Role: "user", Content: provider.NewTextContent("hi")},
	}
	injected := InjectSystemPrompt(msgs, "mandatory-sys")
	if len(injected) != 3 || injected[0].Content.Text() != "mandatory-sys" || injected[1].Content.Text() != "client-sys" {
		t.Fatalf("unexpected injected messages: %+v", injected)
	}

	// Static bootstrap mode (store == nil).
	raw, prefix, hash, _ := GenerateKey()
	a := NewAuthenticator(nil, Options{
		StaticKeys: []store.VirtualKey{{
			ID:            "static-1",
			KeyPrefix:     prefix,
			KeyHash:       hash,
			AllowedModels: []string{"*"},
		}},
	})
	p, err := a.Verify(context.Background(), "Bearer "+raw)
	if err != nil || p.KeyID != "static-1" {
		t.Fatalf("static Verify failed: p=%+v err=%v", p, err)
	}
}
