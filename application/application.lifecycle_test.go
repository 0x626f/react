package application

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

func lifecycleOf(t *testing.T, options *RegisterOptions) react.ILifecycle {
	t.Helper()
	lifecycle, err := resolve[react.ILifecycle](t, react.ApplicationLifecycleToken, registered(Config().WithName("orders"), options))
	if err != nil {
		t.Fatal(err)
	}
	return lifecycle
}

// registered registers the application with config, which the returned
// global module provides under ConfigToken, as the application does.
func registered(config *Configuration, options *RegisterOptions) *gioc.Module {
	return gioc.NewModule("FixtureApplicationModule").Global().Import(Register(options)).Provide(ProvideConfig(config))
}

// configuredLifecycle is the lifecycle of the application "orders" with
// config.
func configuredLifecycle(t *testing.T, config *Configuration) react.ILifecycle {
	t.Helper()
	lifecycle, err := resolve[react.ILifecycle](t, react.ApplicationLifecycleToken, registered(config.WithName("orders"), Options()))
	if err != nil {
		t.Fatal(err)
	}
	return lifecycle
}

func TestShutdownRunsEachTierNewestFirstOnce(t *testing.T) {
	lifecycle := lifecycleOf(t, Options())
	var order []string
	// Infrastructure registers first, the services built on it later.
	lifecycle.AddHook(func() { order = append(order, "close database") })
	lifecycle.AddHook(func() { order = append(order, "close server") })
	lifecycle.AddPreShutdownHook(func() { order = append(order, "drain consumer") })
	lifecycle.AddPreShutdownHook(func() { order = append(order, "stop services") })
	if err := lifecycle.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if err := lifecycle.Shutdown(); err != nil {
		t.Fatal(err)
	}
	want := []string{"stop services", "drain consumer", "close server", "close database"}
	if !slices.Equal(order, want) {
		t.Fatalf("hooks ran %v, want %v once", order, want)
	}
}

func TestShutdownRunsEveryHookAndEndsTheContextWhenOneHookPanics(t *testing.T) {
	lifecycle := lifecycleOf(t, Options())
	ran := false
	lifecycle.AddHook(func() { ran = true })
	lifecycle.AddHook(func() { panic("boom") })
	err := lifecycle.Shutdown()
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("shutdown = %v, want the panic", err)
	}
	if !ran {
		t.Fatal("a hook after the panicking one was skipped")
	}
	ctx, cancel := lifecycle.DeriveContext()
	defer cancel()
	if ctx.Err() == nil {
		t.Fatal("the application context stayed open")
	}
	if again := lifecycle.Shutdown(); again == nil || again.Error() != err.Error() {
		t.Fatalf("a later shutdown = %v, want %v", again, err)
	}
}

// blockingResource closes once release is closed.
type blockingResource struct{ release chan struct{} }

func (resource *blockingResource) Close() { <-resource.release }

// quickResource records its close.
type quickResource struct{ closed bool }

func (resource *quickResource) Close() { resource.closed = true }

func TestShutdownStopsWaitingAtTheTimeoutAndNamesTheHooksThatDidNotFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lifecycle := configuredLifecycle(t, Config().WithShutdownTimeout(time.Second))
		database := &quickResource{}
		server := &blockingResource{release: make(chan struct{})}
		lifecycle.AddHook(database.Close)
		lifecycle.AddHook(server.Close)
		started := time.Now()
		err := lifecycle.Shutdown()
		if waited := time.Since(started); waited != time.Second {
			t.Fatalf("shutdown waited %v, want 1s", waited)
		}
		if !errors.Is(err, ErrShutdownTimeout) || !strings.Contains(err.Error(), "(*blockingResource).Close") || !strings.Contains(err.Error(), "(*quickResource).Close") {
			t.Fatalf("shutdown = %v, want ErrShutdownTimeout naming both hooks", err)
		}
		ctx, cancel := lifecycle.DeriveContext()
		defer cancel()
		if ctx.Err() == nil {
			t.Fatal("the application context stayed open")
		}
		close(server.release)
		synctest.Wait()
		if database.closed {
			t.Fatal("a hook started after the shutdown gave up")
		}
	})
}

func TestShutdownTimeoutDefaultsAndRejectsANegativeValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lifecycle := lifecycleOf(t, Options())
		server := &blockingResource{release: make(chan struct{})}
		lifecycle.AddHook(server.Close)
		started := time.Now()
		if err := lifecycle.Shutdown(); !errors.Is(err, ErrShutdownTimeout) || time.Since(started) != DefaultShutdownTimeout {
			t.Fatalf("shutdown = %v after %v, want ErrShutdownTimeout after %v", err, time.Since(started), DefaultShutdownTimeout)
		}
		close(server.release)
	})
	for _, token := range []gioc.Token{react.ApplicationLifecycleToken, react.ApplicationContextToken, react.ApplicationIdToken} {
		if _, err := resolve[any](t, token, registered(Config().WithName("orders").WithShutdownTimeout(-time.Second), Options())); !errors.Is(err, ErrBootstrap) {
			t.Fatalf("%s with a negative timeout = %v, want ErrBootstrap", token, err)
		}
	}
}

func TestTheCloseHooksRunAfterThePreShutdownHooksOverrunTheirPart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lifecycle := lifecycleOf(t, Options())
		lease := &quickResource{}
		consumer := &blockingResource{release: make(chan struct{})}
		lifecycle.AddHook(lease.Close)
		lifecycle.AddPreShutdownHook(consumer.Close)
		started := time.Now()
		err := lifecycle.Shutdown()
		if waited, want := time.Since(started), DefaultShutdownTimeout-DefaultShutdownTimeout/5; waited != want {
			t.Fatalf("shutdown waited %v, want %v", waited, want)
		}
		if !errors.Is(err, ErrShutdownTimeout) || !strings.Contains(err.Error(), "(*blockingResource).Close") || strings.Contains(err.Error(), "(*quickResource).Close") {
			t.Fatalf("shutdown = %v, want ErrShutdownTimeout naming only the pre-shutdown hook", err)
		}
		if !lease.closed {
			t.Fatal("the close hook did not run after the pre-shutdown hook overran")
		}
		close(consumer.release)
	})
}

func TestTheCloseTimeoutKeepsItsPartForTheCloseHooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lifecycle := configuredLifecycle(t, Config().WithShutdownTimeout(10*time.Second).WithCloseTimeout(4*time.Second))
		consumer := &blockingResource{release: make(chan struct{})}
		server := &blockingResource{release: make(chan struct{})}
		lifecycle.AddHook(server.Close)
		lifecycle.AddPreShutdownHook(consumer.Close)
		started := time.Now()
		if err := lifecycle.Shutdown(); !errors.Is(err, ErrShutdownTimeout) || time.Since(started) != 10*time.Second {
			t.Fatalf("shutdown = %v after %v, want ErrShutdownTimeout after 10s", err, time.Since(started))
		}
		close(consumer.release)
		close(server.release)
	})
	for _, config := range []*Configuration{
		Config().WithName("orders").WithCloseTimeout(-time.Second),
		Config().WithName("orders").WithCloseTimeout(DefaultShutdownTimeout),
		Config().WithName("orders").WithShutdownTimeout(time.Second).WithCloseTimeout(2 * time.Second),
	} {
		if _, err := resolve[any](t, react.ApplicationLifecycleToken, registered(config, Options())); !errors.Is(err, ErrBootstrap) {
			t.Fatalf("close timeout %v of %v = %v, want ErrBootstrap", config.CloseTimeout, config.ShutdownTimeout, err)
		}
	}
}

func TestAConcurrentShutdownWaitsForTheHooks(t *testing.T) {
	lifecycle := lifecycleOf(t, Options())
	release, entered := make(chan struct{}), make(chan struct{})
	closed := false
	lifecycle.AddHook(func() {
		close(entered)
		<-release
		closed = true
	})
	var group sync.WaitGroup
	group.Go(func() { _ = lifecycle.Shutdown() })
	<-entered
	returned := make(chan bool, 1)
	group.Go(func() {
		_ = lifecycle.Shutdown()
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
	lifecycle := lifecycleOf(t, Options())
	if err := lifecycle.Shutdown(); err != nil {
		t.Fatal(err)
	}
	ran := 0
	lifecycle.AddHook(func() { ran++ })
	lifecycle.AddPreShutdownHook(func() { ran++ })
	if ran != 2 {
		t.Fatalf("late hooks ran %d times, want 2", ran)
	}
}

func TestAPanickingHookAddedAfterShutdownIsRecovered(t *testing.T) {
	lifecycle := lifecycleOf(t, Options())
	if err := lifecycle.Shutdown(); err != nil {
		t.Fatal(err)
	}
	lifecycle.AddHook(func() { panic("late boom") })
	ran := false
	lifecycle.AddPreShutdownHook(func() { ran = true })
	if !ran {
		t.Fatal("a hook did not run after a late hook panicked")
	}
}

func TestDisabledShutdownHooksNeverRunButTheContextEnds(t *testing.T) {
	lifecycle := lifecycleOf(t, Options().WithShutdownHooks(false))
	ran := false
	lifecycle.AddHook(func() { ran = true })
	if err := lifecycle.Shutdown(); err != nil {
		t.Fatal(err)
	}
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
		lifecycle := lifecycleOf(t, Options().WithShutdownHooks(enabled)).(*Lifecycle)
		if got := lifecycle.ShutdownHooksEnabled(); got != enabled {
			t.Fatalf("ShutdownHooksEnabled() = %v, want %v", got, enabled)
		}
	}
}

func TestSetupReturnsTheErrorWhenAHookPanicsDuringCleanup(t *testing.T) {
	hooked := gioc.NewModule("Hooked").Global().Provide(
		gioc.FactoryProvider("Hooked", gioc.NewFactory(gioc.Inject(react.ApplicationLifecycleToken), gioc.Singleton, func(values gioc.Injections) (int, error) {
			ResolveLifecycle(values).AddHook(func() { panic("hook failure") })
			return 1, nil
		}), true),
	)
	failing := gioc.NewModule("Failing").Global().Provide(
		gioc.FactoryProvider("Failing", gioc.NewFactory(gioc.Inject("Hooked"), gioc.Singleton, func(gioc.Injections) (int, error) { return 0, errConstruction }), true),
	)
	root := gioc.NewModule("Root").Global().Import(registered(Config().WithName("orders"), Options()), hooked, failing)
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
			ResolveLifecycle(values).AddHook(func() { panic("hook failure") })
			return 1, nil
		}), true),
	)
	process, err := Setup(gioc.NewModule("Root").Global().Import(registered(Config().WithName("orders"), Options().WithContext(cancelled(t))), hooked))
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
	if _, err := Setup(gioc.NewModule("Root").Global().Import(failing, registered(Config().WithName("orders"), Options()))); !errors.Is(err, errConstruction) {
		t.Fatalf("setup = %v", err)
	}
}

func TestRunReturnsAtTheShutdownTimeoutWhileAHookHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &blockingResource{release: make(chan struct{})}
		hanging := gioc.NewModule("Hanging").Global().Provide(
			gioc.FactoryProvider("Hanging", gioc.NewFactory(gioc.Inject(react.ApplicationLifecycleToken), gioc.Singleton, func(values gioc.Injections) (int, error) {
				ResolveLifecycle(values).AddHook(server.Close)
				return 1, nil
			}), true),
		)
		app := registered(Config().WithName("orders").WithShutdownTimeout(5*time.Second), Options().WithContext(cancelled(t)))
		process, err := Setup(gioc.NewModule("Root").Global().Import(app, hanging))
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		if err = process.Run(); !errors.Is(err, ErrShutdownTimeout) || time.Since(started) != 5*time.Second {
			t.Fatalf("run = %v after %v, want ErrShutdownTimeout after 5s", err, time.Since(started))
		}
		close(server.release)
	})
}
