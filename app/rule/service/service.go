// Package service validates rules, stores them and announces the change to the engines.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/ArmanKarapetyanG/alert-engine/app/market/indicator"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/event"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/httpx"
)

// Bounds of one rule and of one user (docs/DESIGN.md "Bounds").
const (
	MaxRulesPerUser = 10_000
	maxSymbols      = 500
	maxSymbolLen    = 64
	maxNameLen      = 200
)

// Store keeps rules. Get and Delete return rule.ErrNotFound for a rule the user does not own.
type Store interface {
	Create(ctx context.Context, r *rule.Rule) error // sets r.ID
	List(ctx context.Context, userID string) ([]rule.Rule, error)
	Get(ctx context.Context, userID string, id int64) (*rule.Rule, error)
	Delete(ctx context.Context, userID string, id int64) error
	Count(ctx context.Context, userID string) (int, error)
}

// Service is the rules use cases.
type Service struct {
	store   Store
	created *event.Topic[rule.Created]
	deleted *event.Topic[rule.Deleted]
}

// New returns a service that publishes rule changes on created and deleted.
func New(store Store, created *event.Topic[rule.Created], deleted *event.Topic[rule.Deleted]) *Service {
	return &Service{store: store, created: created, deleted: deleted}
}

// Create validates a rule body, stores it and returns once every engine watches it.
func (s *Service) Create(ctx context.Context, userID string, body []byte) (*rule.Rule, error) {
	var in struct {
		Name      json.RawMessage `json:"name"`
		Symbols   json.RawMessage `json:"symbols"`
		Condition json.RawMessage `json:"condition"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, invalid("body: must be a JSON object with symbols and condition: %s", httpx.BodyFault(err))
	}

	r := &rule.Rule{UserID: userID}
	if len(in.Name) > 0 && string(in.Name) != "null" {
		if err := json.Unmarshal(in.Name, &r.Name); err != nil || utf8.RuneCountInString(r.Name) > maxNameLen {
			return nil, invalid("name: must be a string of at most %d characters", maxNameLen)
		}
	}

	var symbols []json.RawMessage
	if err := json.Unmarshal(in.Symbols, &symbols); err != nil || len(symbols) == 0 {
		return nil, invalid(`symbols: must be a non-empty array of strings, e.g. ["EUR/USD"]`)
	}
	if len(symbols) > maxSymbols {
		return nil, invalid("symbols: at most %d symbols in one rule, got %d", maxSymbols, len(symbols))
	}
	seen := make(map[string]bool, len(symbols))
	for i, raw := range symbols {
		var symbol string
		if err := json.Unmarshal(raw, &symbol); err != nil {
			return nil, invalid(`symbols[%d]: must be a string, e.g. "EUR/USD"`, i)
		}
		if symbol == "" || utf8.RuneCountInString(symbol) > maxSymbolLen ||
			strings.ContainsFunc(symbol, func(c rune) bool { return unicode.IsSpace(c) || unicode.IsControl(c) || c == ',' }) {
			return nil, invalid("symbols[%d]: must be 1 to %d characters without spaces, control characters or commas, got %q", i, maxSymbolLen, symbol)
		}
		if !seen[symbol] {
			seen[symbol] = true
			r.Symbols = append(r.Symbols, symbol)
		}
	}

	if len(in.Condition) == 0 || string(in.Condition) == "null" {
		return nil, invalid(`condition: required, e.g. {"left": {"price": {}}, "op": "gt", "right": {"value": 1.085}}`)
	}
	cond, err := condition.Parse(in.Condition)
	if err != nil {
		return nil, &rule.InvalidError{Reason: err.Error()}
	}
	r.Condition = cond

	// The engine computes intraday indicators itself, so only the ones it knows;
	// a 1day indicator comes from the API: any name it offers, of its lines one that exists.
	needs := cond.Needs()
	var onStream, daily string
	for _, spec := range needs.Indicators {
		params, err := url.ParseQuery(spec.Params)
		switch {
		case err != nil:
		case spec.Interval == condition.IntervalDaily:
			daily = spec.String()
			err = indicator.CheckDaily(spec.Name, params.Get("output"))
		default:
			onStream = spec.String()
			_, err = indicator.New(spec.Name, params)
		}
		if err != nil {
			return nil, invalid("condition: indicator %s: %v", spec, err)
		}
	}

	// A rule runs on ticks or on daily data. One that reads both would never see
	// its stream indicators on a daily candle: refused, not accepted to stay silent.
	switch {
	case daily != "":
	case len(needs.Fields) > 0:
		daily = "field " + needs.Fields[0]
	case needs.News:
		daily = "news"
	}
	if onStream != "" && daily != "" {
		return nil, invalid("condition: %s is computed on ticks and %s is daily data: a rule runs on one of them, so make two rules", onStream, daily)
	}

	count, err := s.store.Count(ctx, userID)
	if err != nil {
		return nil, err
	}
	if count >= MaxRulesPerUser {
		return nil, invalid("user %s already has %d rules, the limit: delete some first", userID, MaxRulesPerUser)
	}

	if err := s.store.Create(ctx, r); err != nil {
		return nil, err
	}

	if err := s.created.Publish(ctx, rule.Created{Rule: r}); err != nil {
		// Some subscribers may already watch the rule: take it back everywhere.
		cleanup := context.WithoutCancel(ctx)
		return nil, errors.Join(fmt.Errorf("publish rule %d: %w", r.ID, err),
			s.store.Delete(cleanup, userID, r.ID), s.deleted.Publish(cleanup, rule.Deleted{RuleID: r.ID}))
	}

	return r, nil
}

// List returns the rules of a user ordered by id.
func (s *Service) List(ctx context.Context, userID string) ([]rule.Rule, error) {
	return s.store.List(ctx, userID)
}

// Get returns one rule of a user or rule.ErrNotFound.
func (s *Service) Get(ctx context.Context, userID string, id int64) (*rule.Rule, error) {
	return s.store.Get(ctx, userID, id)
}

// Delete removes a rule of a user, then tells the engines to stop watching it.
func (s *Service) Delete(ctx context.Context, userID string, id int64) error {
	if err := s.store.Delete(ctx, userID, id); err != nil {
		return err
	}

	// The row is gone: the engines must hear it even when the client has already hung up.
	return s.deleted.Publish(context.WithoutCancel(ctx), rule.Deleted{RuleID: id})
}

func invalid(format string, args ...any) error {
	return &rule.InvalidError{Reason: fmt.Sprintf(format, args...)}
}
