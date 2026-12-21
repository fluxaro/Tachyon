package limiter

import (
	"math"
	"math/bits"
	"sync"

	"github.com/pkoukk/tiktoken-go"
	tiktoken_loader "github.com/pkoukk/tiktoken-go-loader"
	"golang.org/x/sync/singleflight"

	"github.com/fluxaro/tachyon/internal/provider"
)

const (
	defaultCompletionReserveTokens = 4096
	microPerMillion                = 1_000_000
)

var (
	initTiktokenOnce sync.Once
	encCache         sync.Map
	encSF            singleflight.Group
)

func ensureOfflineBPE() {
	initTiktokenOnce.Do(func() {
		tiktoken.SetBpeLoader(tiktoken_loader.NewOfflineLoader())
	})
}

func getEncoding(model string) *tiktoken.Tiktoken {
	if v, ok := encCache.Load(model); ok {
		enc, _ := v.(*tiktoken.Tiktoken)
		return enc
	}
	v, _, _ := encSF.Do(model, func() (any, error) {
		ensureOfflineBPE()
		enc, err := tiktoken.EncodingForModel(model)
		if err != nil {
			encCache.Store(model, (*tiktoken.Tiktoken)(nil))
			return nil, nil
		}
		encCache.Store(model, enc)
		return enc, nil
	})
	enc, _ := v.(*tiktoken.Tiktoken)
	return enc
}

// CountPromptTokens estimates the prompt token count for req using offline
// tiktoken BPE, falling back to len/4 when the model encoding is unknown.
func CountPromptTokens(req *provider.ChatRequest) int {
	if req == nil {
		return 0
	}

	enc := getEncoding(req.Model)
	if enc == nil {
		chars := 0
		for _, m := range req.Messages {
			chars += len(m.Role) + len(m.Content.Text()) + 4
		}
		return (chars + 3) / 4
	}

	tokens := 0
	for _, m := range req.Messages {
		tokens += 4 // per-message framing overhead
		tokens += len(enc.Encode(m.Role, nil, nil))
		tokens += len(enc.Encode(m.Content.Text(), nil, nil))
	}
	tokens += 2 // reply priming
	return tokens
}

// CountEmbedTokens estimates the input token count for embedding inputs using
// offline tiktoken BPE, falling back to len/4 when the model encoding is unknown.
func CountEmbedTokens(model string, inputs []string) int {
	if len(inputs) == 0 {
		return 0
	}
	enc := getEncoding(model)
	if enc == nil {
		chars := 0
		for _, in := range inputs {
			chars += len(in)
		}
		return (chars + 3) / 4
	}
	tokens := 0
	for _, in := range inputs {
		tokens += len(enc.Encode(in, nil, nil))
	}
	return tokens
}

// EstimateTokens returns the worst-case token count (prompt + max_tokens, or
// defaultCompletionReserveTokens when max_tokens is unset).
func EstimateTokens(req *provider.ChatRequest) int {
	if req == nil {
		return 0
	}
	prompt := CountPromptTokens(req)
	maxOut := defaultCompletionReserveTokens
	if req.MaxTokens != nil && *req.MaxTokens > 0 {
		maxOut = *req.MaxTokens
	}
	if prompt > math.MaxInt-maxOut {
		return math.MaxInt
	}
	return prompt + maxOut
}

// EstimateCost computes total cost in integer micro-USD using ceiling rounding
// and overflow-safe 64-bit arithmetic.
func EstimateCost(promptTokens, completionTokens int, inputPriceMicroUSD, outputPriceMicroUSD int64) int64 {
	inCost := ceilTokenCost(promptTokens, inputPriceMicroUSD)
	outCost := ceilTokenCost(completionTokens, outputPriceMicroUSD)
	if inCost > math.MaxInt64-outCost {
		return math.MaxInt64
	}
	return inCost + outCost
}

func ceilTokenCost(tokens int, pricePerMTokMicroUSD int64) int64 {
	if tokens <= 0 || pricePerMTokMicroUSD <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(tokens), uint64(pricePerMTokMicroUSD))
	// Add (microPerMillion - 1) for ceiling division.
	lo2, carry := bits.Add64(lo, microPerMillion-1, 0)
	hi += carry

	if hi >= microPerMillion {
		return math.MaxInt64
	}
	q, _ := bits.Div64(hi, lo2, microPerMillion)
	if q > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(q)
}
