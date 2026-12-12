// Package condition is the rule language: the condition tree, its operands and
// operators, and the firing rule. It does no I/O: callers supply the values.
package condition

import (
	"bytes"
	"encoding/json"
	"slices"
)

// IntervalDaily is the interval of daily data; every other interval is built from ticks.
const IntervalDaily = "1day"

// Values is what one symbol offers at one step: a tick on the stream, a closed
// candle in daily data. A false second result means the value does not exist
// at this step, which makes every comparison with it false.
type Values interface {
	Price() (float64, bool)
	Indicator(spec Indicator) (float64, bool)
	Field(path string) (float64, bool)
	News() (float64, bool)
}

// Indicator names an indicator series. It is comparable, so it can key a map.
type Indicator struct {
	Name     string // API name: "rsi", "sma", ...
	Interval string // "1min" ... "1day"
	Params   string // the other parameters in canonical form: "k=v&k=v", sorted by key
}

// Needs lists what a condition reads, so that callers can provision the data.
type Needs struct {
	Price      bool
	Indicators []Indicator
	Fields     []string
	News       bool
}

// Condition is a validated condition tree. It marshals to the JSON it was parsed from.
type Condition struct {
	raw  json.RawMessage
	root node
}

// Parse validates a condition and builds its tree. An error names the JSON path
// and says what to fix.
func Parse(raw []byte) (*Condition, error) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return nil, pathError(rootPath, "invalid JSON: %v", err)
	}

	p := &parser{}
	root, err := p.node(compact.Bytes(), rootPath, 1)
	if err != nil {
		return nil, err
	}
	return &Condition{raw: compact.Bytes(), root: root}, nil
}

// Holds reports whether the condition is true at the current step. prev is the
// previous step of the same symbol, nil when there was none: a crossing is then false.
func (c *Condition) Holds(prev, cur Values) bool {
	return c.root.holds(prev, cur)
}

// Fires applies the firing rule: a rule fires when its condition becomes true,
// and again only after it has been false. active is whether it held at the previous step.
func Fires(active, holds bool) bool {
	return holds && !active
}

// Needs lists the data the condition reads, each item once.
func (c *Condition) Needs() Needs {
	var n Needs
	c.root.operands(func(o operand) {
		o.need(&n)
	})
	return n
}

// Observe returns the operand values at the current step, keyed by operand
// label, for the alert. Constants and missing values are left out.
func (c *Condition) Observe(cur Values) map[string]float64 {
	out := map[string]float64{}
	c.root.operands(func(o operand) {
		label := o.label()
		if label == "" {
			return
		}
		if v, ok := o.value(cur); ok {
			out[label] = v
		}
	})
	return out
}

// MarshalJSON returns the condition as it was parsed, compacted.
func (c *Condition) MarshalJSON() ([]byte, error) {
	return c.raw, nil
}

func (n *Needs) addIndicator(i Indicator) {
	if !slices.Contains(n.Indicators, i) {
		n.Indicators = append(n.Indicators, i)
	}
}

func (n *Needs) addField(path string) {
	if !slices.Contains(n.Fields, path) {
		n.Fields = append(n.Fields, path)
	}
}
