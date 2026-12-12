package condition

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// The bounds keep a hostile rule from costing unbounded memory or time per tick.
const (
	maxDepth = 32
	maxNodes = 256
)

const rootPath = "condition"

// node is one element of the tree: all, any or a comparison.
type node interface {
	holds(prev, cur Values) bool
	operands(visit func(operand))
}

type parser struct {
	nodes int
}

func (p *parser) node(raw json.RawMessage, path string, depth int) (node, error) {
	if depth > maxDepth {
		return nil, pathError(path, "nesting is deeper than %d levels: flatten the condition", maxDepth)
	}
	p.nodes++
	if p.nodes > maxNodes {
		return nil, pathError(path, "more than %d nodes: split the rule", maxNodes)
	}

	obj, err := object(raw, path)
	if err != nil {
		return nil, err
	}

	for _, k := range slices.Sorted(maps.Keys(obj)) {
		switch k {
		case "all", "any", "left", "op", "right":
		default:
			return nil, pathError(path, "unknown key %q: a condition is {\"all\": [...]}, {\"any\": [...]} or {\"left\", \"op\", \"right\"}", k)
		}
	}

	_, hasAll := obj["all"]
	_, hasAny := obj["any"]
	switch {
	case hasAll && len(obj) > 1, hasAny && len(obj) > 1:
		return nil, pathError(path, "a group must have only one key, \"all\" or \"any\", found %s", quoteKeys(obj))
	case hasAll:
		children, err := p.group(obj["all"], path+".all", depth)
		return allNode(children), err
	case hasAny:
		children, err := p.group(obj["any"], path+".any", depth)
		return anyNode(children), err
	}

	for _, k := range []string{"left", "op", "right"} {
		if _, ok := obj[k]; !ok {
			return nil, pathError(path, "%q is missing", k)
		}
	}

	left, err := parseOperand(obj["left"], path+".left")
	if err != nil {
		return nil, err
	}

	var opName string
	if err := json.Unmarshal(obj["op"], &opName); err != nil {
		return nil, pathError(path+".op", "must be a string: use one of %s", strings.Join(slices.Sorted(maps.Keys(operators)), ", "))
	}
	op, ok := operators[opName]
	if !ok {
		return nil, pathError(path+".op", "unknown operator %q: use one of %s", opName, strings.Join(slices.Sorted(maps.Keys(operators)), ", "))
	}

	right, err := parseOperand(obj["right"], path+".right")
	if err != nil {
		return nil, err
	}
	return &comparison{left: left, op: op, right: right}, nil
}

func (p *parser) group(raw json.RawMessage, path string, depth int) ([]node, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil || len(items) == 0 {
		return nil, pathError(path, "must be a non-empty array of conditions")
	}

	children := make([]node, 0, len(items))
	for i, item := range items {
		child, err := p.node(item, fmt.Sprintf("%s[%d]", path, i), depth+1)
		if err != nil {
			return nil, err
		}
		children = append(children, child)
	}
	return children, nil
}

type allNode []node

func (a allNode) holds(prev, cur Values) bool {
	for _, n := range a {
		if !n.holds(prev, cur) {
			return false
		}
	}
	return true
}

func (a allNode) operands(visit func(operand)) {
	for _, n := range a {
		n.operands(visit)
	}
}

type anyNode []node

func (a anyNode) holds(prev, cur Values) bool {
	for _, n := range a {
		if n.holds(prev, cur) {
			return true
		}
	}
	return false
}

func (a anyNode) operands(visit func(operand)) {
	for _, n := range a {
		n.operands(visit)
	}
}

type comparison struct {
	left, right operand
	op          operator
}

func (c *comparison) holds(prev, cur Values) bool {
	now := c.sides(cur)
	if !now.ok {
		return false
	}

	before := sides{}
	if prev != nil {
		before = c.sides(prev)
	}
	return c.op(before, now)
}

func (c *comparison) sides(v Values) sides {
	l, lok := c.left.value(v)
	r, rok := c.right.value(v)
	return sides{left: l, right: r, ok: lok && rok}
}

func (c *comparison) operands(visit func(operand)) {
	visit(c.left)
	visit(c.right)
}

// object decodes a JSON object; null, arrays and scalars are errors.
func object(raw json.RawMessage, path string) (map[string]json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, &obj) != nil {
		return nil, pathError(path, "must be a JSON object")
	}
	return obj, nil
}

func quoteKeys(obj map[string]json.RawMessage) string {
	keys := slices.Sorted(maps.Keys(obj))
	for i, k := range keys {
		keys[i] = fmt.Sprintf("%q", k)
	}
	return strings.Join(keys, ", ")
}

func pathError(path, format string, args ...any) error {
	return fmt.Errorf("%s: %s", path, fmt.Sprintf(format, args...))
}
