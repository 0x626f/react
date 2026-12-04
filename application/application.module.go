package application

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Register builds the global application module: the lifetime context
// (react.ApplicationContextToken) and Lifecycle with its shutdown hooks
// (react.ApplicationLifecycleToken), the name, and the instance ID and tag. An
// ID or tag not set with WithId or WithTag is generated once per module, as
// "application-id-<uuid>" and "application-tag-<uuid>", so both tokens are
// always provided. A missing name or a negative shutdown timeout fails
// composition with ErrBootstrap. Nil options are the defaults of Options.
// Dynamic services come from runtime.Register.
func Register(options *RegisterOptions) *gioc.Module {
	if options == nil {
		options = Options()
	}
	signals := slices.Clone(options.signals)
	if len(signals) == 0 {
		signals = []os.Signal{os.Interrupt, syscall.SIGTERM}
	}
	var problems []error
	if options.name == "" {
		problems = append(problems, fmt.Errorf("%w: the application name is required", ErrBootstrap))
	}
	if options.shutdownTimeout < 0 {
		problems = append(problems, fmt.Errorf("%w: the shutdown timeout must not be negative", ErrBootstrap))
	}
	timeout := cmp.Or(options.shutdownTimeout, DefaultShutdownTimeout)
	closeTimeout := cmp.Or(options.closeTimeout, timeout/5)
	if options.closeTimeout < 0 || options.shutdownTimeout >= 0 && closeTimeout >= timeout {
		problems = append(problems, fmt.Errorf("%w: the close timeout must not be negative and must be below the shutdown timeout", ErrBootstrap))
	}
	invalid := errors.Join(problems...)
	module := gioc.NewModule("ApplicationModule[" + options.name + "]").Global().
		Import(contextModule(options.parent, signals, !options.noShutdownHooks, timeout, closeTimeout, invalid))
	if invalid != nil {
		return module.Provide(gioc.FactoryProvider(react.ApplicationNameToken, gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (string, error) {
			return "", invalid
		}), true))
	}
	module.Provide(gioc.ValueProvider(react.ApplicationNameToken, options.name, true))
	id, tag := options.id, options.tag
	if id == nil {
		id = new(GeneratedIdPrefix + newUUID())
	}
	if tag == nil {
		tag = new(GeneratedTagPrefix + newUUID())
	}
	module.Provide(
		gioc.ValueProvider(react.ApplicationIdToken, id, true),
		gioc.ValueProvider(react.ApplicationTagToken, tag, true),
	)
	return module
}

// contextModule provides the application's lifetime context and its Lifecycle,
// or fails both with invalid when the options are invalid. The signal handler
// is installed when the container builds the Lifecycle, so a module that is
// never built registers nothing.
func contextModule(parent context.Context, interruptions []os.Signal, shutdownHooks bool, timeout, closeTimeout time.Duration, invalid error) *gioc.Module {
	if parent == nil {
		parent = context.Background()
	}
	return gioc.NewModule("ApplicationContextModule").Global().Provide(
		gioc.FactoryProvider(react.ApplicationLifecycleToken, gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (*Lifecycle, error) {
			if invalid != nil {
				return nil, invalid
			}
			ctx, cancel, stop := interruptible(parent, interruptions)
			return newLifecycle(ctx, cancel, stop, shutdownHooks, timeout, closeTimeout), nil
		}), true),
		gioc.FactoryProvider(react.ApplicationContextToken, gioc.NewFactory(gioc.Inject(react.ApplicationLifecycleToken), gioc.Singleton, func(values gioc.Injections) (context.Context, error) {
			return ResolveLifecycle(values).ctx, nil
		}), true),
	)
}

// interruptible derives a context from parent that ends on the first of
// signals. Default handling returns right after that signal, so a second one
// ends the process even while shutdown hooks hang. stop restores it early.
func interruptible(parent context.Context, signals []os.Signal) (context.Context, context.CancelFunc, func()) {
	ctx, cancel := context.WithCancel(parent)
	received := make(chan os.Signal, 1)
	signal.Notify(received, signals...)
	stop := sync.OnceFunc(func() { signal.Stop(received) })
	go func() {
		defer stop()
		select {
		case <-received:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel, stop
}

// ResolveName returns the application's name provided as
// react.ApplicationNameToken. It panics when the token is not provided.
func ResolveName(injections gioc.Injections) string {
	return gioc.MustResolve[string](react.ApplicationNameToken, injections)
}

// ResolveId returns the application instance ID provided as
// react.ApplicationIdToken. It panics when the token is not provided.
func ResolveId(injections gioc.Injections) *string {
	return gioc.MustResolve[*string](react.ApplicationIdToken, injections)
}

// ResolveTag returns the application's deployment tag provided as
// react.ApplicationTagToken. It panics when the token is not provided.
func ResolveTag(injections gioc.Injections) *string {
	return gioc.MustResolve[*string](react.ApplicationTagToken, injections)
}

// ResolveContext returns the application's lifetime context provided as
// react.ApplicationContextToken. It panics when the token is not provided.
func ResolveContext(injections gioc.Injections) context.Context {
	return gioc.MustResolve[context.Context](react.ApplicationContextToken, injections)
}

// ResolveLifecycle returns the *Lifecycle provided as
// react.ApplicationLifecycleToken. It panics when the token is not provided.
func ResolveLifecycle(injections gioc.Injections) *Lifecycle {
	return gioc.MustResolve[*Lifecycle](react.ApplicationLifecycleToken, injections)
}
