// Package lifecycle starts components in order and stops them in reverse.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"
)

// Component is one unit of the process; any hook may be nil. Start returns once
// ready, Run blocks for the lifetime, and Stop is called before Run's context is
// canceled. A Run that returns before its stop was requested fails the process.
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
	cancel   context.CancelFunc
	stopping atomic.Bool
	done     chan struct{} // closed when Run has returned
	err      error         // Run's result during a stop; read only after done is closed
}

// Run starts every component, blocks until ctx is canceled or a Run hook fails,
// and then stops the started components in reverse order.
func Run(ctx context.Context, opts Options, components ...Component) error {
	failed := make(chan error, len(components))
	started := make([]*running, 0, len(components))
	var err error
	for _, component := range components {
		if err = start(ctx, opts.StartTimeout, component); err != nil {
			err = fmt.Errorf("start %s: %w", component.Name, err)
			break
		}
		started = append(started, launch(ctx, component, failed))
	}

	if err == nil {
		select {
		case <-ctx.Done():
		case err = <-failed:
		}
	}

	// The deadline is detached from ctx, whose cancellation is what begins a shutdown.
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), opts.StopTimeout)
	defer cancel()
	var stopErr error
	for _, component := range slices.Backward(started) {
		stopErr = errors.Join(stopErr, component.stop(stopCtx))
	}
	// A Run that ended on its own while the others were stopping is still a failure.
	for drained := false; !drained; {
		select {
		case runErr := <-failed:
			stopErr = errors.Join(stopErr, runErr)
		default:
			drained = true
		}
	}

	return errors.Join(err, stopErr)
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
		err := component.Run(runCtx)
		if r.stopping.Load() {
			r.err = err
			return
		}
		if err == nil {
			err = errors.New("returned before a stop was requested")
		}
		failed <- fmt.Errorf("run %s: %w", component.Name, err)
	}()

	return r
}

func (r *running) stop(ctx context.Context) error {
	r.stopping.Store(true)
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
		// Canceling Run's context is how it is told to end: that error is expected.
		if r.err != nil && !errors.Is(r.err, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("run %s: %w", r.Name, r.err))
		}
	case <-ctx.Done():
		err = errors.Join(err, fmt.Errorf("stop %s: %w", r.Name, ctx.Err()))
	}

	return err
}
