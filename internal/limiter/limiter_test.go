package limiter

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/provider"
)

func TestEstimateTokensGoldenAndFallback(t *testing.T) {
	t.Parallel()

	maxOut := 100
	req := &provider.ChatRequest{
		Model: "gpt-4o",
		Messages: []provider.Message{
			{Role: "user", Content: provider.NewTextContent("hello world")},
		},
		MaxTokens: &maxOut,
	}

	prompt := CountPromptTokens(req)
	// "hello world" (2) + "user" (1) + 4 framing + 2 priming = 9 tokens.
	if prompt != 9 {
		t.Fatalf("CountPromptTokens(gpt-4o) = %d, want 9", prompt)
	}
	if est := EstimateTokens(req); est != 109 {
		t.Fatalf("EstimateTokens = %d, want 109", est)
	}

	// Default max_tokens = 4096 when unset.
	req.MaxTokens = nil
	if est := EstimateTokens(req); est != 9+4096 {
		t.Fatalf("EstimateTokens(unset max_tokens) = %d, want %d", est, 9+4096)
	}

	// Unknown model falls back to len/4.
	unk := &provider.ChatRequest{
		Model: "my-custom-local-model",
		Messages: []provider.Message{
			{Role: "user", Content: provider.NewTextContent("12345678")},
		},
	}
	if got := CountPromptTokens(unk); got <= 0 {
		t.Fatalf("fallback CountPromptTokens = %d, want > 0", got)
	}
}

func TestEstimateCostRoundingAndOverflow(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		inTok     int
		outTok    int
		inPrice   int64
		outPrice  int64
		wantMicro int64
	}{
		{"zero", 0, 0, 2_500_000, 10_000_000, 0},
		{"negative clamped", -5, -1, 2_500_000, 10_000_000, 0},
		{"exact 1M", 1_000_000, 1_000_000, 2_500_000, 10_000_000, 12_500_000},
		{"ceiling rounding", 1, 1, 1, 1, 2},
		{"ceiling partial", 3, 0, 1_000_000, 0, 3},
		{"overflow clamped", math.MaxInt, math.MaxInt, math.MaxInt64, math.MaxInt64, math.MaxInt64},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := EstimateCost(tc.inTok, tc.outTok, tc.inPrice, tc.outPrice)
			if got != tc.wantMicro {
				t.Fatalf("EstimateCost = %d, want %d", got, tc.wantMicro)
			}
			if got < 0 {
				t.Fatalf("EstimateCost returned negative: %d", got)
			}
		})
	}
}

func TestLimiterFailModesNilClient(t *testing.T) {
	t.Parallel()

	p := auth.Principal{KeyID: "k1"}
	closed := New(nil, Options{FailMode: FailClosed})
	if _, _, err := closed.Reserve(context.Background(), p, 10, 100); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatalf("FailClosed err = %v, want ErrBackendUnavailable", err)
	}

	open := New(nil, Options{FailMode: FailOpen})
	resv, denial, err := open.Reserve(context.Background(), p, 10, 100)
	if err != nil || denial != nil || !resv.Bypassed {
		t.Fatalf("FailOpen unexpected: resv=%+v denial=%+v err=%v", resv, denial, err)
	}
}
