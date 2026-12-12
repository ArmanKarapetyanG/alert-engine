// Package stream is the stream domain: rules evaluated on every tick of their symbol.
package stream

import (
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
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

// State is everything the tick path keeps between restarts.
type State struct {
	Rules   []RuleState
	Symbols []SymbolState
}

// Commit is what one event changed. It is stored in one transaction: an alert
// and the rule state that produced it exist together or not at all.
type Commit struct {
	Alerts  []alert.Alert
	Rules   []RuleState
	Symbols []SymbolState
}
