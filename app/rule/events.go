package rule

// Created is published after a rule is stored. A subscriber returns once it watches the rule.
type Created struct {
	Rule *Rule
}

// Deleted is published after a rule is removed from the store.
type Deleted struct {
	RuleID int64
}
