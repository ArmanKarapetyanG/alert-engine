// Package event is the in-process publish/subscribe primitive that connects the
// domains: a domain announces what happened and does not know who reacts.
package event

import (
	"context"
	"errors"
	"sync"
)

// Topic delivers events of one type to its subscribers. The zero value is ready to use.
type Topic[T any] struct {
	mu          sync.RWMutex // guards subscribers
	subscribers []func(context.Context, T) error
}

// Subscribe adds a subscriber; subscribers are called in the order they subscribed.
func (t *Topic[T]) Subscribe(handle func(context.Context, T) error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// A full slice expression copies on append: a Publish in progress keeps its own list.
	t.subscribers = append(t.subscribers[:len(t.subscribers):len(t.subscribers)], handle)
}

// Publish hands e to every subscriber and returns once all of them have handled
// it, so the publisher can answer its caller knowing the event took effect.
// A failing subscriber does not hide the event from the others.
func (t *Topic[T]) Publish(ctx context.Context, e T) error {
	t.mu.RLock()
	subscribers := t.subscribers
	t.mu.RUnlock()

	var errs []error
	for _, handle := range subscribers {
		errs = append(errs, handle(ctx, e))
	}

	return errors.Join(errs...)
}
