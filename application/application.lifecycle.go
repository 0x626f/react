package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/0x626f/react"
)

// Lifecycle owns the application's lifetime context and its shutdown hooks.
// It is the react.ILifecycle that react.ApplicationLifecycleToken resolves.
type Lifecycle struct {
	ctx                  context.Context
	shutdownHooksEnabled bool
	// shutdown runs the hooks once; every call returns the first call's result
	// after it finishes.
	shutdown func() error

	// mu guards the hook lists and started.
	mu               sync.Mutex
	started          bool
	preShutdownHooks []ShutDownHook
	shutdownHooks    []ShutDownHook
}

var _ react.ILifecycle = (*Lifecycle)(nil)

// newLifecycle returns the lifecycle of ctx. Shutdown calls stopSignals to
// restore default signal handling, runs the hooks when hooksEnabled, then
// calls cancel.
func newLifecycle(ctx context.Context, cancel context.CancelFunc, stopSignals func(), hooksEnabled bool) *Lifecycle {
	lifecycle := &Lifecycle{ctx: ctx, shutdownHooksEnabled: hooksEnabled}
	lifecycle.shutdown = sync.OnceValue(func() error {
		defer cancel()
		stopSignals()
		lifecycle.mu.Lock()
		lifecycle.started = true
		hooks := slices.Concat(lifecycle.preShutdownHooks, lifecycle.shutdownHooks)
		lifecycle.mu.Unlock()
		if !hooksEnabled {
			return nil
		}
		failures := make([]error, 0, len(hooks))
		for _, hook := range hooks {
			failures = append(failures, run(hook))
		}
		return errors.Join(failures...)
	})
	return lifecycle
}

// Await blocks until the application's context ends.
func (lifecycle *Lifecycle) Await() {
	<-lifecycle.ctx.Done()
}

// Shutdown restores default signal handling, runs the pre-shutdown hooks, then
// the shutdown hooks (when enabled), and ends the application's context. Only
// the first call does so; a concurrent or later call waits for it to finish.
// Every hook runs even if another panics, and the context always ends; the
// hooks' panics are then joined into one error, which every call panics with.
// A hook must not call Shutdown.
func (lifecycle *Lifecycle) Shutdown() {
	if err := lifecycle.shutdown(); err != nil {
		panic(err)
	}
}

// run calls hook and reports a panic as an error.
func run(hook ShutDownHook) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("application: shutdown hook panicked: %v", recovered)
		}
	}()
	hook()
	return nil
}

// AddHook registers resource close work that runs on Shutdown. After Shutdown
// has started the hook runs at once, so a late resource is still closed.
func (lifecycle *Lifecycle) AddHook(hook ShutDownHook) {
	lifecycle.add(&lifecycle.shutdownHooks, hook)
}

// AddPreShutdownHook registers work that must finish before ordinary resource
// close hooks. Hooks within each tier retain registration order. After Shutdown
// has started the hook runs at once.
func (lifecycle *Lifecycle) AddPreShutdownHook(hook ShutDownHook) {
	lifecycle.add(&lifecycle.preShutdownHooks, hook)
}

// add appends hook to tier, or runs it when Shutdown has started and hooks are
// enabled. A late hook's panic is recovered and logged: the lifecycle has no
// application logger, because the logger itself depends on it.
func (lifecycle *Lifecycle) add(tier *[]ShutDownHook, hook ShutDownHook) {
	lifecycle.mu.Lock()
	late := lifecycle.started
	if !late {
		*tier = append(*tier, hook)
	}
	lifecycle.mu.Unlock()
	if late && lifecycle.shutdownHooksEnabled {
		if err := run(hook); err != nil {
			slog.Error("late shutdown hook failed", "component", "application", "error", err)
		}
	}
}

// ShutdownHooksEnabled reports whether Shutdown runs the registered hooks. A
// resource that would otherwise end only in a hook ends with the application's
// context when it is false.
func (lifecycle *Lifecycle) ShutdownHooksEnabled() bool {
	return lifecycle.shutdownHooksEnabled
}

// DeriveContext returns a context that ends with the application's context.
func (lifecycle *Lifecycle) DeriveContext() (context.Context, context.CancelFunc) {
	return context.WithCancel(lifecycle.ctx)
}
