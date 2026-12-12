package condition

// sides are the two operand values at one step; ok is false when either is missing.
type sides struct {
	left, right float64
	ok          bool
}

// operator decides a comparison from the previous step and the current one.
// cur.ok is always true; prev.ok is false without a usable previous step.
type operator func(prev, cur sides) bool

// operators is the operator registry: a new operator is one function and one line here.
var operators = map[string]operator{
	"gt":            func(_, c sides) bool { return c.left > c.right },
	"gte":           func(_, c sides) bool { return c.left >= c.right },
	"lt":            func(_, c sides) bool { return c.left < c.right },
	"lte":           func(_, c sides) bool { return c.left <= c.right },
	"crosses_above": func(p, c sides) bool { return p.ok && p.left <= p.right && c.left > c.right },
	"crosses_below": func(p, c sides) bool { return p.ok && p.left >= p.right && c.left < c.right },
}
