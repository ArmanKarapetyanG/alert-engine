// Package stream is the rule engine's domain: stream rules are evaluated on
// every tick of their symbol, daily rules on every daily step, and both share
// the firing state.
package stream

import (
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

// RuleState is what firing remembers for one rule on one symbol.
type RuleState struct {
	RuleID int64
	Symbol string
	Active bool  // the condition held at the last step
	Firing int64 // how many times the rule has fired on this symbol
}

// SymbolState is the last tick of a symbol: the previous step of its next tick.
type SymbolState struct {
	Symbol    string
	LastTime  time.Time
	LastPrice float64
}

// Series names the candles of one symbol at one interval.
type Series struct {
	Symbol   string
	Interval string // "1min" ... "4h"
}

// Candle is one closed candle of a series.
type Candle struct {
	Series
	Time  time.Time // start of the interval
	Close float64
}

// NewsState is the newest news item of a symbol its rules have already seen.
type NewsState struct {
	Symbol   string
	LastID   string
	LastTime time.Time
}

// DailyStep is the daily data of one symbol: one step of its daily rules.
type DailyStep struct {
	Symbol string
	At     time.Time         // date of the latest closed daily candle, midnight UTC
	Prev   condition.Values  // the candle before it; nil when there is none
	Cur    condition.Values  // the latest closed candle; nil when the symbol's rules read only news
	News   []market.NewsItem // the latest news of the symbol in any order; nil when no rule reads news
}

// State is everything the engine keeps between restarts.
type State struct {
	Rules   []RuleState
	Symbols []SymbolState
	Candles []Candle // the latest closed candles of every series, oldest first within a series
	News    []NewsState
}

// Forgotten is stored state that no rule reads any more. It is deleted, not
// kept: a later rule on the same symbol starts clean, also after a restart.
type Forgotten struct {
	Ticks  []string // live symbols without a stream rule: their last tick
	News   []string // symbols without a news rule: their newest item
	Series []Series // series without a reader: their candles
}

// Empty reports that nothing was forgotten.
func (f Forgotten) Empty() bool {
	return len(f.Ticks) == 0 && len(f.News) == 0 && len(f.Series) == 0
}

// Commit is what one event changed. It is stored in one transaction: an alert
// and the state that produced it exist together or not at all.
type Commit struct {
	Alerts    []alert.Alert
	Rules     []RuleState
	Symbols   []SymbolState
	Candles   []Candle // candles closed by this event
	News      []NewsState
	Forgotten Forgotten
}
