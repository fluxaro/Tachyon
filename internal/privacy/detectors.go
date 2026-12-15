package privacy

import (
	"regexp"
	"strings"
)

type matchSpan struct {
	start    int
	end      int
	typ      string
	priority int
}

type detector struct {
	name     string
	typ      string
	priority int
	re       *regexp.Regexp
	validate func(s string, start, end int) bool
}

var (
	rePrivateKey = regexp.MustCompile(`-----BEGIN (?:[A-Z0-9 ]+ )?PRIVATE KEY-----[\s\S]*?-----END (?:[A-Z0-9 ]+ )?PRIVATE KEY-----`)
	reJWT        = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\b`)
	reAPIKey     = regexp.MustCompile(
		`\bsk-(?:proj-|ant-)?[A-Za-z0-9_-]{20,}\b` +
			`|\bAKIA[0-9A-Z]{16}\b` +
			`|\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b` +
			`|\bgithub_pat_[A-Za-z0-9_]{20,}\b` +
			`|\bxox[baprs]-[A-Za-z0-9-]{10,}\b` +
			`|\bAIza[0-9A-Za-z_-]{35}\b` +
			`|\bBearer\s+[A-Za-z0-9._~+/-]{16,}=*`,
	)
	reCreditCard = regexp.MustCompile(`\b(?:\d[ -]?){12,18}\d\b`)
	reEmail      = regexp.MustCompile(`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`)
	reUSSSN      = regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
	rePhone      = regexp.MustCompile(`(?:\+\d{1,3}[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]?\d{3}[-.\s]?\d{4}\b`)
)

var allDetectors = []detector{
	{name: "private_key", typ: "PRIVATE_KEY", priority: 1, re: rePrivateKey},
	{name: "jwt", typ: "JWT", priority: 2, re: reJWT},
	{name: "api_key", typ: "API_KEY", priority: 3, re: reAPIKey},
	{name: "credit_card", typ: "CREDIT_CARD", priority: 4, re: reCreditCard, validate: validateCreditCard},
	{name: "email", typ: "EMAIL", priority: 5, re: reEmail, validate: validateEmail},
	{name: "us_ssn", typ: "US_SSN", priority: 6, re: reUSSSN, validate: validateUSSSN},
	{name: "phone", typ: "PHONE", priority: 7, re: rePhone},
}

// DefaultDetectors returns the default enabled detector names.
func DefaultDetectors() []string {
	return []string{"private_key", "jwt", "api_key", "credit_card", "email"}
}

func validateCreditCard(s string, start, end int) bool {
	if start > 0 && s[start-1] == '-' {
		return false
	}
	if end < len(s) && s[end] == '-' {
		return false
	}
	sub := s[start:end]
	var digits [19]int
	n := 0
	for i := 0; i < len(sub); i++ {
		b := sub[i]
		if b >= '0' && b <= '9' {
			if n >= 19 {
				return false
			}
			digits[n] = int(b - '0')
			n++
		}
	}
	if n < 13 || n > 19 {
		return false
	}
	allSame := true
	for i := 1; i < n; i++ {
		if digits[i] != digits[0] {
			allSame = false
			break
		}
	}
	if allSame {
		return false
	}
	sum := 0
	double := false
	for i := n - 1; i >= 0; i-- {
		d := digits[i]
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

func validateEmail(s string, start, _ int) bool {
	// Reject URL userinfo like https://user@example.com/path.
	if start >= 3 && s[start-3:start] == "://" {
		return false
	}
	return true
}

func validateUSSSN(s string, start, end int) bool {
	sub := s[start:end]
	area := sub[0:3]
	group := sub[4:6]
	serial := sub[7:11]
	if area == "000" || area == "666" || strings.HasPrefix(area, "9") {
		return false
	}
	if group == "00" || serial == "0000" {
		return false
	}
	return true
}
