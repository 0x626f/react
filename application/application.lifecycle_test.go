package application

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

func lifecycleOf(t *testing.T, options *Options) react.ILifecycle {
	t.Helper()
	lifecycle, err := resolve[react.ILifecycle](t, react.ApplicationLifecycleToken, Register(options))
	if err != nil {
		t.Fatal(err)
	}
	return lifecycle
}

func TestShutdownRunsPreShutdownThenShutdownHooksOnce(t *testing.T) {
	lifecycle := lifecycleOf(t, NewOptions().WithName("orders"))
	var order []string
	lifecycle.AddHook(func() { order = append(order, "close") })
	lifecycle.AddPreShutdownHook(func() { order = append(order, "drain") })
	lifecycle.Shutdown()
	lifecycle.Shutdown()
	if strings.Join(order, ",") != "drain,close" {
		t.Fatalf("hooks ran %v, want [drain close] once", order)
	}
}

func TestShutdownRunsEveryHookAndEndsTheContextWhenOneHookPanics(t *testing.T) {
	lifecycle := lifecycleOf(t, NewOptions().WithName("orders"))
	ran := false
	lifecycle.AddHook(func() { panic("boom") })
	lifecycle.AddHook(func() { ran = true })
	expectPanic(t, "boom", lifecycle.Shutdown)
	if !ran {
		t.Fatal("a hook after the panicking one was skipped")
	}
	ctx, cancel := lifecycle.DeriveContext()
	defer cancel()
	if ctx.Err() == nil {
		t.Fatal("the application context stayed open")
	}
	expectPanic(t, "boom", lifecycle.Shutdown) // a later call reports the same failure
}

// expectPanic fails the test unless call panics with an error containing text.
func expectPanic(t *testing.T, text string, call func()) {
	t.Helper()
	defer func() {
		if recovered := recover(); recovered == nil || !strings.Contains(fmt.Sprint(recovered), text) {
			t.Fatalf("recovered %v, want a panic containing %q", recovered, text)
		}
	}()
	call()
}

func TestAConcurrentShutdownWaitsForTheHooks(t *testing.T) {
	lifecycle := lifecycleOf(t, NewOptions().WithName("orders"))
	release, entered := make(chan struct{}), make(chan struct{})
	closed := false
	lifecycle.AddHook(func() {
		close(entered)
		<-release
		closed = true
	})
	var group sync.WaitGroup
	group.Go(lifecycle.Shutdown)
	<-entered
	returned := make(chan bool, 1)
	group.Go(func() {
		lifecycle.Shutdown()
		returned <- closed
	})
	// The second call is waiting, or has not called Shutdown yet; either way it
	// cannot return before release closes, which is what the result checks.
	close(release)
	group.Wait()
	if !<-returned {
		t.Fatal("a concurrent Shutdown returned before the hooks finished")
	}
}

func TestAHookAddedAfterShutdownRunsAtOnce(t *testing.T) {
	lifecycle := lifecycleOf(t, NewOptions().WithName("orders"))
	lifecycle.Shutdown()
	ran := 0
	lifecycle.AddHook(func() { ran++ })
	lifecycle.AddPreShutdownHook(func() { ran++ })
	if ran != 2 {
		t.Fatalf("late hooks ran %d times, want 2", ran)
	}
}

func TestAPanickingHookAddedAfterShutdownIsRecovered(t *testing.T) {
	lifecycle := lifecycleOf(t, NewOptions().WithName("orders"))
	lifecycle.Shutdown()
	lifecycle.AddHook(func() { panic("late boom") })
	ran := false
	lifecycle.AddPreShutdownHook(func() { ran = true })
	if !ran {
		t.Fatal("a hook did not run after a late hook panicked")
	}
}

func TestDisabledShutdownHooksNeverRunButTheContextEnds(t *testing.T) {
	lifecycle := lifecycleOf(t, NewOptions().WithName("orders").WithShutdownHooks(false))
	ran := false
	lifecycle.AddHook(func() { ran = true })
	lifecycle.Shutdown()
	lifecycle.AddHook(func() { ran = true })
	if ran {
		t.Fatal("a hook ran with hooks disabled")
	}
	ctx, cancel := lifecycle.DeriveContext()
	defer cancel()
	if ctx.Err() == nil {
		t.Fatal("the context stayed open")
	}
}

func TestShutdownHooksEnabledReportsTheOption(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		lifecycle := lifecycleOf(t, NewOptions().WithName("orders").WithShutdownHooks(enabled)).(*Lifecycle)
		if got := lifecycle.ShutdownHooksEnabled(); got != enabled {
			t.Fatalf("ShutdownHooksEnabled() = %v, want %v", got, enabled)
		}
	}
}

func TestSetupReturnsTheErrorWhenAHookPanicsDuringCleanup(t *testing.T) {
	hooked := gioc.NewModule("Hooked").Global().Provide(
		gioc.FactoryProvider("Hooked", gioc.NewFactory(gioc.Inject(react.ApplicationLifecycleToken), gioc.Singleton, func(values gioc.Injections) (int, error) {
			gioc.MustResolve[*Lifecycle](react.ApplicationLifecycleToken, values).AddHook(func() { panic("hook failure") })
			return 1, nil
		}), true),
	)
	failing := gioc.NewModule("Failing").Global().Provide(
		gioc.FactoryProvider("Failing", gioc.NewFactory(gioc.Inject("Hooked"), gioc.Singleton, func(gioc.Injections) (int, error) { return 0, errConstruction }), true),
	)
	root := gioc.NewModule("Root").Global().Import(Register(NewOptions().WithName("orders")), hooked, failing)
	_, err := Setup(root)
	if err == nil || !strings.Contains(err.Error(), "hook failure") || !strings.Contains(err.Error(), errConstruction.Error()) {
		t.Fatalf("setup = %v, want the construction error and the hook failure", err)
	}
}

func TestAProcessThatNeverRunsCanStillShutDown(t *testing.T) {
	var lifecycle context.Context
	process, err := Setup(domainModule(&fixtureService{}, &lifecycle))
	if err != nil {
		t.Fatal(err)
	}
	if err = process.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if lifecycle.Err() == nil {
		t.Fatal("the application context stayed open")
	}
	if err = process.Run(); err != nil {
		t.Fatalf("run after shutdown = %v", err)
	}
}

var errConstruction = errors.New("construction failed")

func TestRunAndShutdownReturnAPanickingHooksFailure(t *testing.T) {
	hooked := gioc.NewModule("Hooked").Global().Provide(
		gioc.FactoryProvider("Hooked", gioc.NewFactory(gioc.Inject(react.ApplicationLifecycleToken), gioc.Singleton, func(values gioc.Injections) (int, error) {
			gioc.MustResolve[*Lifecycle](react.ApplicationLifecycleToken, values).AddHook(func() { panic("hook failure") })
			return 1, nil
		}), true),
	)
	process, err := Setup(gioc.NewModule("Root").Global().Import(Register(NewOptions().WithName("orders").WithContext(cancelled(t))), hooked))
	if err != nil {
		t.Fatal(err)
	}
	if err = process.Run(); err == nil || !strings.Contains(err.Error(), "hook failure") {
		t.Fatalf("run = %v, want the hook failure", err)
	}
	if err = process.Shutdown(); err == nil {
		t.Fatal("a later shutdown reported no failure")
	}
}

// cancelled returns a context that has already ended.
func cancelled(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func TestSetupFailureBeforeTheLifecycleExistsReleasesNothingAndReturnsTheError(t *testing.T) {
	failing := gioc.NewModule("Failing").Global().Provide(
		gioc.FactoryProvider("Failing", gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (int, error) { return 0, errConstruction }), true),
	)
	if _, err := Setup(gioc.NewModule("Root").Global().Import(failing, Register(NewOptions().WithName("orders")))); !errors.Is(err, errConstruction) {
		t.Fatalf("setup = %v", err)
	}
}
