// Package market is the market data domain: what Twelve Data says about a symbol.
package market

import (
	"strings"
	"time"
)

// EvalPrefix marks symbols that exist only for POST /eval/ticks: they are never
// subscribed to the feed and never warmed up from the API.
const EvalPrefix = "EVAL:"

// Tick is one price of a symbol. Time orders the ticks of a symbol and finds
// their candles. The feed stamps a price with the minute it belongs to, not
// with its moment, so a feed tick also says when it arrived.
type Tick struct {
	Symbol  string
	Price   float64
	Time    time.Time
	Arrived time.Time // zero for an eval tick: Time is its moment
}

// Moment is when the price happened: the triggered_at of what the tick fires.
func (t Tick) Moment() time.Time {
	if t.Arrived.IsZero() {
		return t.Time
	}
	return t.Arrived
}

// Candle is one closed candle. Time is the start of its interval; for a daily
// candle it is midnight UTC of the candle's date.
type Candle struct {
	Time  time.Time
	Close float64
}

// NewsItem is one news item of a symbol. ID is unique within the symbol.
type NewsItem struct {
	ID    string
	Time  time.Time
	Title string
}

// IsEval reports whether the symbol gets ticks only from POST /eval/ticks.
func IsEval(symbol string) bool {
	return strings.HasPrefix(symbol, EvalPrefix)
}
