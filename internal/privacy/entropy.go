package privacy

import (
	"math"
	"regexp"
	"strings"
)

// highEntropyMinLen is the minimum token length considered for entropy detection.
const highEntropyMinLen = 24

// highEntropyThreshold is the minimum Shannon entropy (bits/char) to flag a token.
// Tradeoff: 4.0 bits/char catches random API secrets/hex/base64 keys of >= 24 chars,
// but can false-positive on long base64-encoded benign payloads, UUIDs, or hashes.
// Off by default; enable explicitly in privacy.detectors.
const highEntropyThreshold = 4.0

var entropyTokenRe = regexp.MustCompile(`[A-Za-z0-9_\-+/=]{24,}`)

func shannonEntropy(s string) float64 {
	if len(s) == 0 {
		return 0
	}
	var counts [256]int
	for i := 0; i < len(s); i++ {
		counts[s[i]]++
	}
	n := float64(len(s))
	var entropy float64
	for _, c := range counts {
		if c == 0 {
			continue
		}
		p := float64(c) / n
		entropy -= p * math.Log2(p)
	}
	return entropy
}

func findHighEntropyMatches(s string, prio int) []matchSpan {
	locs := entropyTokenRe.FindAllStringIndex(s, -1)
	if len(locs) == 0 {
		return nil
	}
	var out []matchSpan
	for _, loc := range locs {
		start, end := loc[0], loc[1]
		tok := s[start:end]
		if len(tok) < highEntropyMinLen {
			continue
		}
		// Skip URL path segments like /api/v1/some-long-resource-name.
		if start > 0 && s[start-1] == '/' && strings.ContainsRune(tok, '/') {
			continue
		}
		if start >= 3 && s[start-3:start] == "://" {
			continue
		}
		// Skip pure lowercase/uppercase alphabetic identifiers (e.g. camelCase/snake_case words).
		if !hasMixedSecretClasses(tok) {
			continue
		}
		if shannonEntropy(tok) >= highEntropyThreshold {
			out = append(out, matchSpan{
				start:    start,
				end:      end,
				typ:      "HIGH_ENTROPY",
				priority: prio,
			})
		}
	}
	return out
}

func hasMixedSecretClasses(s string) bool {
	hasUpper, hasLower, hasDigit, hasSym := false, false, false, false
	for i := 0; i < len(s); i++ {
		b := s[i]
		switch {
		case b >= 'A' && b <= 'Z':
			hasUpper = true
		case b >= 'a' && b <= 'z':
			hasLower = true
		case b >= '0' && b <= '9':
			hasDigit = true
		default:
			hasSym = true
		}
	}
	classes := 0
	if hasUpper {
		classes++
	}
	if hasLower {
		classes++
	}
	if hasDigit {
		classes++
	}
	if hasSym {
		classes++
	}
	return classes >= 2
}
