package condition

import (
	"encoding/json"
	"regexp"
)

var fieldPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)+$`)

type field string

func parseField(raw json.RawMessage, path string) (operand, error) {
	var s string
	if json.Unmarshal(raw, &s) != nil || !fieldPattern.MatchString(s) {
		return nil, pathError(path, "must be a dotted path that starts with the endpoint, for example \"statistics.valuations_metrics.trailing_pe\"")
	}
	return field(s), nil
}

func (f field) value(v Values) (float64, bool) { return v.Field(string(f)) }
func (f field) label() string                  { return string(f) }
func (f field) need(n *Needs)                  { n.addField(string(f)) }
