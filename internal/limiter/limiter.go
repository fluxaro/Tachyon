package limiter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/fluxaro/tachyon/internal/auth"
)

// FailMode controls limiter behavior when Redis is unreachable.
type FailMode string

const (
	// FailClosed rejects requests with 503 when Redis is unavailable (default).
	FailClosed FailMode = "closed"
	// FailOpen allows requests through when Redis is unavailable.
	FailOpen FailMode = "open"
)

// ErrBackendUnavailable is returned when Redis is unreachable and FailMode is FailClosed.
var ErrBackendUnavailable = errors.New("limiter: redis backend unavailable")

// Denial describes why a request was rejected by the rate/budget limiter.
type Denial struct {
	Reason     string
	RetryAfter time.Duration
	Code       string
	Message    string
}

// Reservation represents an in-flight atomic rate/budget reservation.
type Reservation struct {
	ID              string
	KeyID           string
	Minute          int64
	EstTokens       int
	EstCostMicroUSD int64
	Bypassed        bool
}

// Options configures the Limiter.
type Options struct {
	FailMode FailMode
	Clock    func() time.Time
	Logger   *slog.Logger
}

// Limiter enforces RPM, TPM, and micro-USD budget limits atomically in Redis.
type Limiter struct {
	client   redis.UniversalClient
	failMode FailMode
	clock    func() time.Time
	logger   *slog.Logger
}

// New creates a Limiter backed by client.
func New(client redis.UniversalClient, opts Options) *Limiter {
	mode := opts.FailMode
	if mode == "" {
		mode = FailClosed
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Limiter{
		client:   client,
		failMode: mode,
		clock:    clock,
		logger:   logger,
	}
}

func keyRPM(keyID string, minute int64) string {
	return fmt.Sprintf("{%s}:rpm:%d", keyID, minute)
}

func keyTPM(keyID string, minute int64) string {
	return fmt.Sprintf("{%s}:tpm:%d", keyID, minute)
}

func keyBudget(keyID string) string {
	return fmt.Sprintf("{%s}:budget", keyID)
}

func keyResv(keyID, resvID string) string {
	return fmt.Sprintf("{%s}:resv:%s", keyID, resvID)
}

func keyResvs(keyID string) string {
	return fmt.Sprintf("{%s}:resvs", keyID)
}

// SeedBudget initializes the Redis budget counter from Postgres spent_micro_usd
// using SETNX so existing in-flight or newer spend is never overwritten.
func (l *Limiter) SeedBudget(ctx context.Context, keyID string, spentMicroUSD int64) error {
	if l.client == nil {
		return nil
	}
	return l.client.SetNX(ctx, keyBudget(keyID), spentMicroUSD, 0).Err()
}

// Reserve atomically checks and reserves RPM, estimated TPM, and estimated cost.
func (l *Limiter) Reserve(ctx context.Context, p auth.Principal, estTokens int, estCostMicro int64) (Reservation, *Denial, error) {
	if estTokens < 0 {
		estTokens = 0
	}
	if estCostMicro < 0 {
		estCostMicro = 0
	}
	if l.client == nil {
		if l.failMode == FailOpen {
			return Reservation{KeyID: p.KeyID, Bypassed: true}, nil, nil
		}
		return Reservation{}, nil, ErrBackendUnavailable
	}

	now := l.clock()
	nowUnix := now.Unix()
	nowMinute := nowUnix / 60
	retryAfterSec := 60 - (nowUnix % 60)
	if retryAfterSec <= 0 {
		retryAfterSec = 1
	}

	resvID := newReservationID()
	keys := []string{
		keyRPM(p.KeyID, nowMinute),
		keyTPM(p.KeyID, nowMinute),
		keyBudget(p.KeyID),
		keyResv(p.KeyID, resvID),
		keyResvs(p.KeyID),
	}

	res, err := reserveScript.Run(ctx, l.client, keys,
		p.RPM,
		p.TPM,
		p.BudgetMicroUSD,
		estTokens,
		estCostMicro,
		resvID,
		strconv.FormatInt(nowMinute, 10),
		nowUnix,
		retryAfterSec,
	).Slice()
	if err != nil {
		if l.failMode == FailOpen {
			l.logger.Warn("redis limiter unreachable, failing open", "key_prefix", p.KeyPrefix, "error", err.Error())
			return Reservation{KeyID: p.KeyID, Bypassed: true}, nil, nil
		}
		return Reservation{}, nil, fmt.Errorf("%w: %w", ErrBackendUnavailable, err)
	}

	ok, _ := toInt64(res[0])
	if ok == 1 {
		return Reservation{
			ID:              resvID,
			KeyID:           p.KeyID,
			Minute:          nowMinute,
			EstTokens:       estTokens,
			EstCostMicroUSD: estCostMicro,
		}, nil, nil
	}

	reason, _ := res[1].(string)
	retrySec, _ := toInt64(res[2])
	code := "rate_limit_exceeded"
	msg := "rate limit exceeded"
	if reason == "budget" {
		code = "insufficient_quota"
		msg = "virtual key budget exceeded"
	}

	return Reservation{}, &Denial{
		Reason:     reason,
		RetryAfter: time.Duration(retrySec) * time.Second,
		Code:       code,
		Message:    msg,
	}, nil
}

// Reconcile adjusts the TPM window and budget counter for actual usage and
// deletes the reservation. Double calls are idempotent no-ops.
func (l *Limiter) Reconcile(ctx context.Context, r Reservation, actualTokens int, actualCostMicro int64) error {
	return l.finishReservation(ctx, r, actualTokens, actualCostMicro, "reconcile")
}

// Release refunds reserved tokens and cost (e.g. on cache hit or pre-first-byte
// failure) while keeping the RPM count.
func (l *Limiter) Release(ctx context.Context, r Reservation) error {
	return l.finishReservation(ctx, r, 0, 0, "release")
}

func (l *Limiter) finishReservation(ctx context.Context, r Reservation, actualTokens int, actualCostMicro int64, mode string) error {
	if l.client == nil || r.Bypassed || r.ID == "" {
		return nil
	}
	if actualTokens < 0 {
		actualTokens = 0
	}
	if actualCostMicro < 0 {
		actualCostMicro = 0
	}
	keys := []string{
		keyTPM(r.KeyID, r.Minute),
		keyBudget(r.KeyID),
		keyResv(r.KeyID, r.ID),
		keyResvs(r.KeyID),
	}
	return reconcileScript.Run(ctx, l.client, keys, r.ID, actualTokens, actualCostMicro, mode).Err()
}

// SweepExpired refunds and deletes any reservations for keyID older than maxAge.
func (l *Limiter) SweepExpired(ctx context.Context, keyID string, maxAge time.Duration) (int, error) {
	if l.client == nil {
		return 0, nil
	}
	cutoff := l.clock().Add(-maxAge).Unix()
	keys := []string{
		keyBudget(keyID),
		keyResvs(keyID),
	}
	prefix := fmt.Sprintf("{%s}:resv:", keyID)
	n, err := sweepScript.Run(ctx, l.client, keys, cutoff, prefix).Int()
	if err != nil {
		return 0, fmt.Errorf("limiter: sweep expired: %w", err)
	}
	return n, nil
}

func newReservationID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}
