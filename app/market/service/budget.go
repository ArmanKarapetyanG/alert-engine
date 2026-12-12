package service

import (
	"context"
	"sync"
	"time"
)

const (
	// window is the span the credit limit applies to. It slides: no minute-long
	// span holds more requests than the limit, wherever Twelve Data starts its minutes.
	window = time.Minute
	// minuteSlack is added to every wait, so that a clock a little ahead of
	// Twelve Data's does not send the request into the minute that is still full.
	minuteSlack = 250 * time.Millisecond
	// reserveShare of the window's credits is kept for interactive requests: background ones never spend it.
	reserveShare = 0.2
)

// budget hands out the credits: one per request, at most len(sent) in any window.
type budget struct {
	mu      sync.Mutex
	sent    []time.Time // ring of the latest requests, one slot per credit of the limit
	next    int         // the slot of the oldest of them
	reserve int         // credits a background request must leave free
	blocked time.Time   // after a 429 nothing is sent before this
	now     func() time.Time
	sleep   func(ctx context.Context, d time.Duration) error
}

func newBudget(limit int) *budget {
	return &budget{sent: make([]time.Time, limit), reserve: int(float64(limit) * reserveShare), now: time.Now, sleep: sleepContext}
}

// take spends one credit, waiting while the window is full or a 429 blocks the minute.
// A background request also waits while spending would eat into the reserve.
func (b *budget) take(ctx context.Context, background bool) error {
	for {
		wait := b.spend(background)
		if wait == 0 {
			return nil
		}

		creditWaits.Inc()
		if err := b.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// spend spends one credit and returns 0, or returns how long to wait for one.
func (b *budget) spend(background bool) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	// The ring is ordered from the oldest request: the credit reserve slots
	// ahead of it is free only when reserve+1 credits are.
	slot := b.next
	if background {
		slot = (b.next + b.reserve) % len(b.sent)
	}
	now := b.now()
	free := b.sent[slot].Add(window + minuteSlack)
	if b.blocked.After(free) {
		free = b.blocked
	}
	if now.Before(free) {
		return free.Sub(now)
	}

	b.sent[b.next] = now
	b.next = (b.next + 1) % len(b.sent)

	return 0
}

// exhaust blocks every request until the next calendar minute: the API answered 429.
func (b *budget) exhaust() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.blocked = b.now().Truncate(time.Minute).Add(time.Minute + minuteSlack)
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
