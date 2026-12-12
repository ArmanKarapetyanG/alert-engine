package condition

import (
	"encoding/json"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// operand is one side of a comparison.
type operand interface {
	value(v Values) (float64, bool)
	// label keys the operand in an alert's values; empty for a constant.
	label() string
	need(n *Needs)
}

// operandParsers is the operand registry: a new operand is one file and one line here.
var operandParsers = map[string]func(raw json.RawMessage, path string) (operand, error){
	"value":     parseValue,
	"price":     parsePrice,
	"indicator": parseIndicator,
	"field":     parseField,
	"news":      parseNews,
}

func parseOperand(raw json.RawMessage, path string) (operand, error) {
	kinds := strings.Join(slices.Sorted(maps.Keys(operandParsers)), ", ")

	obj, err := object(raw, path)
	if err != nil {
		return nil, pathError(path, "an operand must be an object with one key: use one of %s", kinds)
	}
	if len(obj) != 1 {
		return nil, pathError(path, "an operand must have exactly one key, found %d: use one of %s", len(obj), kinds)
	}

	for kind, body := range obj {
		parse, ok := operandParsers[kind]
		if !ok {
			return nil, pathError(path, "unknown operand %q: use one of %s", kind, kinds)
		}
		return parse(body, path+"."+kind)
	}
	return nil, nil
}

// number decodes a finite JSON number; strings, null and the rest are rejected.
func number(raw json.RawMessage) (float64, bool) {
	if len(raw) == 0 || raw[0] != '-' && (raw[0] < '0' || raw[0] > '9') {
		return 0, false
	}
	var f float64
	if json.Unmarshal(raw, &f) != nil || math.IsInf(f, 0) || math.IsNaN(f) {
		return 0, false
	}
	return f, true
}

func formatNumber(f float64) string {
	return strconv.FormatFloat(f, 'g', -1, 64)
}
