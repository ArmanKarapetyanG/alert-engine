package service

import "github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"

// values is what a symbol offers at one tick. Levels 4 and 6 add indicators and fields here.
type values struct {
	price float64
}

var _ condition.Values = values{}

func (v values) Price() (float64, bool) { return v.price, true }

func (v values) Indicator(condition.Indicator) (float64, bool) { return 0, false }

func (v values) Field(string) (float64, bool) { return 0, false }
