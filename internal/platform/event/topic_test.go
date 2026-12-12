package event

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestTopicPublish(t *testing.T) {
	errFirst := errors.New("first failed")
	errThird := errors.New("third failed")
	var calls []string
	var topic Topic[int]
	topic.Subscribe(func(context.Context, int) error {
		calls = append(calls, "first")
		return errFirst
	})
	topic.Subscribe(func(context.Context, int) error {
		calls = append(calls, "second")
		return nil
	})
	topic.Subscribe(func(context.Context, int) error {
		calls = append(calls, "third")
		return errThird
	})

	err := topic.Publish(context.Background(), 7)

	if want := []string{"first", "second", "third"}; !slices.Equal(calls, want) {
		t.Errorf("calls = %v, want %v", calls, want)
	}
	if !errors.Is(err, errFirst) || !errors.Is(err, errThird) {
		t.Errorf("Publish() = %v, want both subscriber errors joined", err)
	}
}
