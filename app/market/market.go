// Package market is the market data domain: what Twelve Data says about a symbol.
package market

import (
	"strings"
	"time"
)

// EvalPrefix marks symbols that exist only for POST /eval/ticks: they are never
// subscribed to the feed and never warmed up from the API.
const EvalPrefix = "EVAL:"

// Tick is one price of a symbol at a time given by its source.
type Tick struct {
	Symbol string
	Price  float64
	Time   time.Time
}

// Candle is one closed candle. Time is the start of its interval; for a daily
// candle it is midnight UTC of the candle's date.
type Candle struct {
	Time  time.Time
	Close float64
}

// IsEval reports whether the symbol gets ticks only from POST /eval/ticks.
func IsEval(symbol string) bool {
	return strings.HasPrefix(symbol, EvalPrefix)
}
