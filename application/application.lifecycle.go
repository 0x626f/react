package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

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
// restore default signal handling, runs the hooks within timeout when
// hooksEnabled, keeping closeTimeout of it for the close hooks, then calls
// cancel.
func newLifecycle(ctx context.Context, cancel context.CancelFunc, stopSignals func(), hooksEnabled bool, timeout, closeTimeout time.Duration) *Lifecycle {
	lifecycle := &Lifecycle{ctx: ctx, shutdownHooksEnabled: hooksEnabled}
	lifecycle.shutdown = sync.OnceValue(func() error {
		defer cancel()
		stopSignals()
		lifecycle.mu.Lock()
		lifecycle.started = true
		// Each tier runs newest first: a hook registered later belongs to a
		// resource built on the earlier ones, so it must close before them.
		preShutdownHooks, shutdownHooks := backward(lifecycle.preShutdownHooks), backward(lifecycle.shutdownHooks)
		lifecycle.mu.Unlock()
		if !hooksEnabled {
			return nil
		}
		started := time.Now()
		stopped := runHooks(preShutdownHooks, timeout-closeTimeout)
		return errors.Join(stopped, runHooks(shutdownHooks, max(closeTimeout, timeout-time.Since(started))))
	})
	return lifecycle
}

// backward returns hooks in reverse order.
func backward(hooks []ShutDownHook) []ShutDownHook {
	reversed := slices.Clone(hooks)
	slices.Reverse(reversed)
	return reversed
}

// runHooks runs hooks, one tier, one after another until they finish or
// timeout passes.
// At the timeout it stops waiting: the running hook keeps its goroutine, the
// hooks after it never start, and the error, wrapping ErrShutdownTimeout,
// names them. The hooks' panics are joined into the result.
func runHooks(hooks []ShutDownHook, timeout time.Duration) error {
	var (
		mu        sync.Mutex
		next      int
		abandoned bool
		failures  []error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			mu.Lock()
			if abandoned || next == len(hooks) {
				mu.Unlock()
				return
			}
			hook := hooks[next]
			mu.Unlock()
			err := run(hook)
			mu.Lock()
			failures = append(failures, err)
			next++
			mu.Unlock()
		}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return errors.Join(failures...)
	case <-timer.C:
	}
	mu.Lock()
	defer mu.Unlock()
	abandoned = true
	failed := errors.Join(failures...)
	if next == len(hooks) {
		return failed
	}
	pending := make([]string, 0, len(hooks)-next)
	for _, hook := range hooks[next:] {
		pending = append(pending, hookName(hook))
	}
	return errors.Join(failed, fmt.Errorf("%w after %s: %s did not finish", ErrShutdownTimeout, timeout, strings.Join(pending, ", ")))
}

// hookName names hook by its function, for example
// "github.com/0x626f/react/postgres.(*DataSource).Close-fm".
func hookName(hook ShutDownHook) string {
	if function := runtime.FuncForPC(reflect.ValueOf(hook).Pointer()); function != nil {
		return function.Name()
	}
	return "an unnamed hook"
}

// Await blocks until the application's context ends.
func (lifecycle *Lifecycle) Await() {
	<-lifecycle.ctx.Done()
}

// Shutdown restores default signal handling, runs the pre-shutdown hooks, then
// the shutdown hooks (when enabled), each tier in reverse registration order,
// and ends the application's context. Only the first call does so; a
// concurrent or later call waits for it to finish and returns its result.
// Every hook runs even if another panics, and the context always ends. The
// hooks together get the shutdown timeout (Configuration.ShutdownTimeout), of
// which the close timeout (Configuration.CloseTimeout) is kept for the
// shutdown hooks: when the pre-shutdown hooks overrun their part, Shutdown
// stops waiting for them and starts the shutdown hooks; when those overrun
// the rest, it stops waiting and ends the context. Each overrun reports the
// hooks that did not finish, wrapping ErrShutdownTimeout. The returned error
// joins those reports and the hooks' panics. A hook must not call Shutdown.
func (lifecycle *Lifecycle) Shutdown() error {
	return lifecycle.shutdown()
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

// AddHook registers resource close work that runs on Shutdown, after the
// pre-shutdown hooks. Close hooks run in reverse registration order, so a
// resource registered after the resources it uses (an HTTP server after its
// database pool) closes first. After Shutdown has started the hook runs at
// once, so a late resource is still closed.
func (lifecycle *Lifecycle) AddHook(hook ShutDownHook) {
	lifecycle.add(&lifecycle.shutdownHooks, hook)
}

// AddPreShutdownHook registers work that must finish before ordinary resource
// close hooks, such as draining consumers or stopping services. Pre-shutdown
// hooks also run in reverse registration order. After Shutdown has started
// the hook runs at once.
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
