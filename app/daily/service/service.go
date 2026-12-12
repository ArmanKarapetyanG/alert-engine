// Package service backtests rules on daily candles: it replays the stream's
// condition and firing rule over the closed daily candles of each symbol.
package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

// Bounds of a backtest (docs/DESIGN.md "Bounds").
const (
	maxDays         = 365
	symbolsInFlight = 8
)

// ErrMarket wraps a market data failure that is not a symbol the API lacks.
var ErrMarket = errors.New("market data is unavailable")

// Market is the daily data of a symbol.
type Market interface {
	Daily(ctx context.Context, symbol string) ([]market.Candle, error) // closed daily candles, oldest first
	Indicator(ctx context.Context, symbol string, spec condition.Indicator) (map[time.Time]float64, error)
	Field(ctx context.Context, symbol, path string) (float64, bool, error) // false: the path does not exist for the symbol
}

// Rules finds a user's rule.
type Rules interface {
	Get(ctx context.Context, userID string, id int64) (*rule.Rule, error)
}

// Firing is one day on which a rule would have fired for a symbol.
type Firing struct {
	Symbol string
	Date   time.Time // the candle's date, midnight UTC
	Values map[string]float64
}

// Result is a backtest: firings ordered by date, then by the rule's symbol order.
type Result struct {
	Firings  []Firing
	Warnings []string // "SYMBOL: reason" for each symbol skipped
}

// notFound is how the market says it has no data for a symbol.
type notFound interface {
	NotFound() bool
}

// Service runs backtests.
type Service struct {
	market Market
	rules  Rules
}

// New returns a service that reads rules from rules and data from market.
func New(market Market, rules Rules) *Service {
	return &Service{market: market, rules: rules}
}

// Backtest reports what the rule would have fired over the last days daily candles of each symbol.
func (s *Service) Backtest(ctx context.Context, userID string, ruleID int64, days int) (Result, error) {
	if days < 1 || days > maxDays {
		return Result{}, &rule.InvalidError{Reason: fmt.Sprintf("days: must be 1..%d", maxDays)}
	}

	r, err := s.rules.Get(ctx, userID, ruleID)
	if err != nil {
		return Result{}, err
	}
	needs := r.Condition.Needs()
	for _, spec := range needs.Indicators {
		if spec.Interval != condition.IntervalDaily {
			return Result{}, &rule.InvalidError{Reason: fmt.Sprintf(
				"condition: indicator %s cannot be backtested: only %s indicators run on daily candles", spec, condition.IntervalDaily)}
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	firings := make([][]Firing, len(r.Symbols))
	warnings := make([]string, len(r.Symbols))
	errs := make([]error, len(r.Symbols))
	slots := make(chan struct{}, symbolsInFlight)
	var wg sync.WaitGroup
	for i, symbol := range r.Symbols {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			firings[i], errs[i] = s.symbol(ctx, r.Condition, needs, symbol, days)
			var nf notFound
			if errors.As(errs[i], &nf) && nf.NotFound() {
				warnings[i], errs[i] = symbol+": "+errs[i].Error(), nil
			}
			if errs[i] != nil {
				cancel()
			}
		})
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil && !errors.Is(err, context.Canceled) {
			return Result{}, fmt.Errorf("%w: %s: %w", ErrMarket, r.Symbols[i], err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return Result{}, err // only cancellations: the caller went away
	}

	var result Result
	for i := range r.Symbols {
		if warnings[i] != "" {
			result.Warnings = append(result.Warnings, warnings[i])
		}
		result.Firings = append(result.Firings, firings[i]...)
	}
	slices.SortStableFunc(result.Firings, func(a, b Firing) int { return a.Date.Compare(b.Date) })
	return result, nil
}

func (s *Service) symbol(ctx context.Context, cond *condition.Condition, needs condition.Needs, symbol string, days int) ([]Firing, error) {
	candles, err := s.market.Daily(ctx, symbol)
	if err != nil {
		return nil, err
	}

	series := indicatorSeries{}
	for _, spec := range needs.Indicators {
		if series[spec], err = s.market.Indicator(ctx, symbol, spec); err != nil {
			return nil, err
		}
	}

	fields := map[string]float64{}
	for _, path := range needs.Fields {
		v, ok, err := s.market.Field(ctx, symbol, path)
		if err != nil {
			return nil, err
		}
		if ok {
			fields[path] = v
		}
	}

	firings := replay(cond, candles, series, fields, days)
	for i := range firings {
		firings[i].Symbol = symbol
	}
	return firings, nil
}
