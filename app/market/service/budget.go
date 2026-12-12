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
)

// budget hands out the credits: one per request, at most len(sent) in any window.
type budget struct {
	mu      sync.Mutex
	sent    []time.Time // ring of the latest requests, one slot per credit of the limit
	next    int         // the slot of the oldest of them
	blocked time.Time   // after a 429 nothing is sent before this
	now     func() time.Time
	sleep   func(ctx context.Context, d time.Duration) error
}

func newBudget(limit int) *budget {
	return &budget{sent: make([]time.Time, limit), now: time.Now, sleep: sleepContext}
}

// take spends one credit, waiting while the window is full or a 429 blocks the minute.
func (b *budget) take(ctx context.Context) error {
	for {
		wait := b.reserve()
		if wait == 0 {
			return nil
		}

		creditWaits.Inc()
		if err := b.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// reserve spends one credit and returns 0, or returns how long to wait for one.
func (b *budget) reserve() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.now()
	free := b.sent[b.next].Add(window + minuteSlack)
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
