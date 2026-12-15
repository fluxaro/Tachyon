//go:build integration

package limiter

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/fluxaro/tachyon/internal/auth"
)

func startRedis(t *testing.T) *redis.Client {
	t.Helper()
	ctx := context.Background()
	ctr, err := tcredis.Run(ctx, "redis:7")
	if err != nil {
		t.Fatalf("start redis container: %v", err)
	}
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(ctr)
	})
	ep, err := ctr.Endpoint(ctx, "")
	if err != nil {
		t.Fatalf("redis endpoint: %v", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: ep})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestNoBudgetLeak(t *testing.T) {
	ctx := context.Background()
	rdb := startRedis(t)

	lim := New(rdb, Options{
		Clock: func() time.Time { return time.Unix(1_700_000_040, 0) },
	})

	p := auth.Principal{
		KeyID:          "budget-key",
		KeyPrefix:      "tch-live-bud",
		BudgetMicroUSD: 1000, // allows exactly 100 requests of cost 10
	}

	const goroutines = 500
	var okCount atomic.Int32
	var denyCount atomic.Int32
	resvCh := make(chan Reservation, goroutines)

	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resv, denial, err := lim.Reserve(ctx, p, 10, 10)
			if err != nil {
				t.Errorf("Reserve error: %v", err)
				return
			}
			if denial != nil {
				denyCount.Add(1)
				return
			}
			okCount.Add(1)
			resvCh <- resv
		}()
	}
	wg.Wait()
	close(resvCh)

	if okCount.Load() != 100 || denyCount.Load() != 400 {
		t.Fatalf("ok=%d deny=%d, want 100/400", okCount.Load(), denyCount.Load())
	}

	spentStr, err := rdb.Get(ctx, keyBudget(p.KeyID)).Result()
	if err != nil {
		t.Fatal(err)
	}
	spent, _ := strconv.ParseInt(spentStr, 10, 64)
	if spent != 1000 {
		t.Fatalf("spent = %d, want 1000", spent)
	}

	// Reconcile all 100 with actual cost 4 (refunding 600).
	for resv := range resvCh {
		if err := lim.Reconcile(ctx, resv, 4, 4); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
	}

	spentStr, _ = rdb.Get(ctx, keyBudget(p.KeyID)).Result()
	spent, _ = strconv.ParseInt(spentStr, 10, 64)
	if spent != 400 {
		t.Fatalf("spent after reconcile = %d, want 400", spent)
	}
}

func TestLimiterReconcileReleaseSweepAndDenials(t *testing.T) {
	ctx := context.Background()
	rdb := startRedis(t)

	now := time.Unix(1_700_000_020, 0) // 20s until next minute
	lim := New(rdb, Options{Clock: func() time.Time { return now }})

	// 1. SeedBudget SETNX does not overwrite existing spend.
	if err := lim.SeedBudget(ctx, "k-seed", 500); err != nil {
		t.Fatal(err)
	}
	if err := lim.SeedBudget(ctx, "k-seed", 999); err != nil {
		t.Fatal(err)
	}
	v, _ := rdb.Get(ctx, keyBudget("k-seed")).Int64()
	if v != 500 {
		t.Fatalf("SeedBudget = %d, want 500", v)
	}

	// 2. RPM & TPM denials and RetryAfter.
	pRPM := auth.Principal{KeyID: "k-rpm", RPM: 1, TPM: 100, BudgetMicroUSD: 1000}
	resv, den, err := lim.Reserve(ctx, pRPM, 50, 100)
	if err != nil || den != nil {
		t.Fatalf("first reserve failed: den=%+v err=%v", den, err)
	}
	// Release refunds cost and TPM, keeps RPM.
	if err := lim.Release(ctx, resv); err != nil {
		t.Fatal(err)
	}
	// Second reserve hits RPM=1!
	_, den, err = lim.Reserve(ctx, pRPM, 10, 10)
	if err != nil || den == nil || den.Reason != "rpm" || den.Code != "rate_limit_exceeded" || den.RetryAfter != 20*time.Second {
		t.Fatalf("expected RPM denial with 20s RetryAfter, got den=%+v err=%v", den, err)
	}
	// Budget was refunded by Release (0).
	bVal, _ := rdb.Get(ctx, keyBudget("k-rpm")).Int64()
	if bVal != 0 {
		t.Fatalf("budget after Release = %d, want 0", bVal)
	}

	// 3. Double Reconcile is idempotent no-op.
	pRec := auth.Principal{KeyID: "k-rec", BudgetMicroUSD: 1000}
	r2, _, _ := lim.Reserve(ctx, pRec, 100, 300)
	if err := lim.Reconcile(ctx, r2, 50, 100); err != nil {
		t.Fatal(err)
	}
	if err := lim.Reconcile(ctx, r2, 50, 100); err != nil {
		t.Fatal(err)
	}
	bRec, _ := rdb.Get(ctx, keyBudget("k-rec")).Int64()
	if bRec != 100 {
		t.Fatalf("budget after double reconcile = %d, want 100", bRec)
	}

	// 4. Crash simulation: abandoned reservation swept after TTL.
	pSweep := auth.Principal{KeyID: "k-sweep", BudgetMicroUSD: 1000}
	_, _, err = lim.Reserve(ctx, pSweep, 100, 450)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(20 * time.Minute)
	swept, err := lim.SweepExpired(ctx, "k-sweep", 15*time.Minute)
	if err != nil || swept != 1 {
		t.Fatalf("SweepExpired = %d, err=%v; want 1", swept, err)
	}
	bSweep, _ := rdb.Get(ctx, keyBudget("k-sweep")).Int64()
	if bSweep != 0 {
		t.Fatalf("budget after SweepExpired = %d, want 0", bSweep)
	}
}
