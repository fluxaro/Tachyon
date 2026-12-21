package telemetry

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestAlertDispatcherBudgetAndBreaker(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var gotBodies [][]byte
	var gotSigs []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotBodies = append(gotBodies, b)
		gotSigs = append(gotSigs, r.Header.Get("X-Tachyon-Signature"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	d := NewAlertDispatcher(context.Background(), AlertOptions{
		WebhookURL:       srv.URL,
		Format:           "json",
		BudgetThresholds: []int{80, 100},
		Secret:           "topsecret",
	})

	// 50% -> no alert.
	d.RecordSpend("vk-1", 500, 1000)
	// +30% -> 80% alert.
	d.RecordSpend("vk-1", 300, 1000)
	// +10% -> still < 100%, and 80% deduplicated.
	d.RecordSpend("vk-1", 100, 1000)
	// Breaker trips open -> alert; repeated open -> deduplicated; recovers -> closed alert.
	d.NotifyBreakerState("openai", 1, 1)
	d.NotifyBreakerState("openai", 1, 1)
	d.NotifyBreakerState("openai", 0, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := d.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotBodies) != 3 {
		t.Fatalf("got %d webhooks, want 3", len(gotBodies))
	}

	// Verify HMAC signature on first payload.
	mac := hmac.New(sha256.New, []byte("topsecret"))
	mac.Write(gotBodies[0])
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if gotSigs[0] != wantSig {
		t.Fatalf("sig = %q, want %q", gotSigs[0], wantSig)
	}

	var ev0, ev1, ev2 AlertEvent
	_ = json.Unmarshal(gotBodies[0], &ev0)
	_ = json.Unmarshal(gotBodies[1], &ev1)
	_ = json.Unmarshal(gotBodies[2], &ev2)
	if ev0.Type != "budget_threshold" || ev0.ThresholdPct != 80 {
		t.Fatalf("ev0 = %+v", ev0)
	}
	if ev1.Type != "breaker_open" || ev1.Provider != "openai" {
		t.Fatalf("ev1 = %+v", ev1)
	}
	if ev2.Type != "breaker_closed" || ev2.Provider != "openai" {
		t.Fatalf("ev2 = %+v", ev2)
	}
}
