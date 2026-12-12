// Package service is the alerts use cases.
package service

import (
	"context"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
)

// MaxLimit is the most alerts one response carries, and the default.
const MaxLimit = 100_000

// Store reads alerts.
type Store interface {
	List(ctx context.Context, userID string, since time.Time, limit int) ([]alert.Alert, error)
}

// Service reads the alerts of a user.
type Service struct {
	store Store
}

// New returns a service on store.
func New(store Store) *Service {
	return &Service{store: store}
}

// List returns alerts of a user detected at or after since, oldest first. A limit
// outside 1..MaxLimit means MaxLimit; a zero since means from the beginning.
func (s *Service) List(ctx context.Context, userID string, since time.Time, limit int) ([]alert.Alert, error) {
	if limit < 1 || limit > MaxLimit {
		limit = MaxLimit
	}

	return s.store.List(ctx, userID, since, limit)
}
