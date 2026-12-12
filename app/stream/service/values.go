package service

import "github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"

// values is what a symbol offers at one tick: the tick price and the
// indicators of its series. prev reads the indicators as they were at the
// previous tick, before the candles this tick closed.
type values struct {
	price  float64
	series []*series
	prev   bool
}

var _ condition.Values = values{}

func (v values) Price() (float64, bool) { return v.price, true }

func (v values) Indicator(spec condition.Indicator) (float64, bool) {
	for _, sr := range v.series {
		if sr.key.Interval == spec.Interval {
			return sr.value(spec, v.prev)
		}
	}
	return 0, false
}

func (v values) Field(string) (float64, bool) { return 0, false }

func (v values) News() (float64, bool) { return 0, false }
