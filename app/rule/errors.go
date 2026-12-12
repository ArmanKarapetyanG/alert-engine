package rule

import "errors"

// ErrNotFound means the rule does not exist or belongs to another user.
var ErrNotFound = errors.New("rule not found")

// InvalidError is a rule the caller must fix; Reason says what to fix.
type InvalidError struct {
	Reason string
}

func (e *InvalidError) Error() string {
	return e.Reason
}
