// Package limiter implements atomic Redis+Lua rate limiting (RPM, TPM) and
// integer micro-USD budget reservation/reconciliation.
package limiter

import (
	_ "embed"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/reserve.lua
var reserveLua string

//go:embed scripts/reconcile.lua
var reconcileLua string

//go:embed scripts/sweep.lua
var sweepLua string

var (
	reserveScript   = redis.NewScript(reserveLua)
	reconcileScript = redis.NewScript(reconcileLua)
	sweepScript     = redis.NewScript(sweepLua)
)
