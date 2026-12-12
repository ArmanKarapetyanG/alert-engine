// Package alert is the alerts domain: one alert per firing of a rule on a symbol.
package alert

import "time"

// Alert records one firing. (RuleID, Symbol, Firing) identifies it: storing the
// same firing twice keeps one alert.
type Alert struct {
	ID          int64 // assigned by the store
	UserID      string
	RuleID      int64
	Symbol      string
	Firing      int64              // ordinal of this firing for the rule and symbol, from 1
	TriggeredAt time.Time          // time of the tick or candle
	DetectedAt  time.Time          // wall clock at detection
	Values      map[string]float64 // operand values at the firing
}
