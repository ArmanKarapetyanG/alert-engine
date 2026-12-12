// Package lifecycle starts components in order and stops them in reverse.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Component is one unit of the process; any hook may be nil. Start returns once
// ready, Run blocks for the lifetime, and Stop is called before Run's context is canceled.
type Component struct {
	Name  string
	Start func(context.Context) error
	Run   func(context.Context) error
	Stop  func(context.Context) error
}

// Options bounds the startup of each component and the shutdown of the group.
type Options struct {
	StartTimeout time.Duration
	StopTimeout  time.Duration
}

type running struct {
	Component
	cancel context.CancelFunc
	done   chan struct{} // closed when Run has returned
}

// Run starts every component, blocks until ctx is canceled or a Run hook fails,
// and then stops the started components in reverse order.
func Run(ctx context.Context, opts Options, components ...Component) error {
	failed := make(chan error, len(components))
	started, err := startAll(ctx, opts.StartTimeout, components, failed)
	if err == nil {
		err = waitForShutdown(ctx, failed)
	}

	return errors.Join(err, stopAll(ctx, opts.StopTimeout, started))
}

func startAll(ctx context.Context, timeout time.Duration, components []Component, failed chan<- error) ([]*running, error) {
	started := make([]*running, 0, len(components))
	for _, component := range components {
		if err := start(ctx, timeout, component); err != nil {
			return started, fmt.Errorf("start %s: %w", component.Name, err)
		}
		started = append(started, launch(ctx, component, failed))
	}

	return started, nil
}

func start(ctx context.Context, timeout time.Duration, component Component) error {
	if component.Start == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return component.Start(ctx)
}

func launch(ctx context.Context, component Component, failed chan<- error) *running {
	// Run keeps its context when ctx is canceled: stop cancels it after the Stop hook.
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &running{Component: component, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		if component.Run == nil {
			return
		}
		if err := component.Run(runCtx); err != nil && runCtx.Err() == nil {
			failed <- fmt.Errorf("run %s: %w", component.Name, err)
		}
	}()

	return r
}

func waitForShutdown(ctx context.Context, failed <-chan error) error {
	select {
	case <-ctx.Done():
		return nil
	case err := <-failed:
		return err
	}
}

// The deadline is detached from ctx, whose cancellation is what begins a shutdown.
func stopAll(ctx context.Context, timeout time.Duration, started []*running) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	var err error
	for _, component := range slices.Backward(started) {
		err = errors.Join(err, component.stop(ctx))
	}

	return err
}

func (r *running) stop(ctx context.Context) error {
	var err error
	if r.Stop != nil {
		err = r.Stop(ctx)
	}
	if err != nil {
		err = fmt.Errorf("stop %s: %w", r.Name, err)
	}
	r.cancel()
	select {
	case <-r.done:
	case <-ctx.Done():
		err = errors.Join(err, fmt.Errorf("stop %s: %w", r.Name, ctx.Err()))
	}

	return err
}
