// Package lifecycle starts components in order and stops them in reverse.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Component is one unit of the process. Any hook may be nil.
//
// Start must return once the component is ready; its context is canceled when
// Start returns or the startup deadline passes. Run blocks for the component's
// lifetime. On shutdown Stop is called first, then Run's context is canceled,
// then the group waits for Run to return.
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
	done   chan struct{}
}

// Run starts every component, blocks until ctx is canceled or a Run hook fails,
// and then stops the started components in reverse order. Components started
// later may therefore rely on earlier ones for their whole lifetime.
func Run(ctx context.Context, opts Options, components ...Component) error {
	failed := make(chan error, len(components))
	started := make([]*running, 0, len(components))
	var runErr error
	for _, component := range components {
		if err := start(ctx, opts.StartTimeout, component); err != nil {
			runErr = fmt.Errorf("start %s: %w", component.Name, err)
			break
		}
		started = append(started, launch(ctx, component, failed))
	}
	if runErr == nil {
		select {
		case <-ctx.Done():
		case runErr = <-failed:
		}
	}

	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), opts.StopTimeout)
	defer cancel()
	for i := len(started) - 1; i >= 0; i-- {
		runErr = errors.Join(runErr, started[i].stop(stopCtx))
	}

	return runErr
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

func (r *running) stop(ctx context.Context) error {
	var err error
	if r.Stop != nil {
		if err = r.Stop(ctx); err != nil {
			err = fmt.Errorf("stop %s: %w", r.Name, err)
		}
	}
	r.cancel()
	select {
	case <-r.done:
	case <-ctx.Done():
		err = errors.Join(err, fmt.Errorf("stop %s: %w", r.Name, ctx.Err()))
	}

	return err
}
