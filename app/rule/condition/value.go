package condition

import "encoding/json"

type constant float64

func parseValue(raw json.RawMessage, path string) (operand, error) {
	f, ok := number(raw)
	if !ok {
		return nil, pathError(path, "must be a finite number, for example 1.085")
	}
	return constant(f), nil
}

func (c constant) value(Values) (float64, bool) { return float64(c), true }
func (c constant) label() string                { return "" }
func (c constant) need(*Needs)                  {}
