package service

import (
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

// indicatorSeries holds each indicator's values by candle time.
type indicatorSeries map[condition.Indicator]map[time.Time]float64

// day is one closed daily candle as the condition sees it.
type day struct {
	candle market.Candle
	series indicatorSeries
	fields map[string]float64
}

func (d day) Price() (float64, bool) { return d.candle.Close, true }

func (d day) Indicator(spec condition.Indicator) (float64, bool) {
	v, ok := d.series[spec][d.candle.Time]
	return v, ok
}

func (d day) Field(path string) (float64, bool) {
	v, ok := d.fields[path]
	return v, ok
}

// News is never present in history: a backtest has no news steps.
func (d day) News() (float64, bool) { return 0, false }

// Day is a closed daily candle as a condition sees it: its close as the price,
// the indicator values at its time, and the current fields of the symbol.
func Day(candle market.Candle, series map[condition.Indicator]map[time.Time]float64, fields map[string]float64) condition.Values {
	return day{candle: candle, series: series, fields: fields}
}

// replay runs the firing rule over one symbol's candles, oldest first, and
// returns the firings of the last days candles. The candle before the window
// only sets the starting state; fields hold the current value of each path
// that exists for the symbol.
func replay(cond *condition.Condition, candles []market.Candle, series indicatorSeries, fields map[string]float64, days int) []Firing {
	windowStart := max(len(candles)-days, 0)
	start := max(windowStart-1, 0)

	var firings []Firing
	var prev condition.Values
	if start > 0 {
		prev = day{candle: candles[start-1], series: series, fields: fields}
	}
	active := false
	for i := start; i < len(candles); i++ {
		cur := day{candle: candles[i], series: series, fields: fields}
		holds := cond.Holds(prev, cur)
		if condition.Fires(active, holds) && i >= windowStart {
			firings = append(firings, Firing{Date: candles[i].Time, Values: cond.Observe(cur)})
		}
		active = holds
		prev = cur
	}
	return firings
}
