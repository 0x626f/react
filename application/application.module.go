package application

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Register builds the global application module: the name
// (react.ApplicationNameToken), the instance ID and tag
// (react.ApplicationIdToken, react.ApplicationTagToken), the lifetime context
// (react.ApplicationContextToken) and the Lifecycle with its shutdown hooks
// (react.ApplicationLifecycleToken). The name, ID, tag and shutdown timeouts
// are the *Configuration the application provides under ConfigToken, with
// ProvideConfig or a config.Provider projection; the container resolves it
// when it builds these values, after the configuration is loaded. An ID or tag
// left empty is generated once per container, as "application-id-<uuid>" and
// "application-tag-<uuid>", so both tokens are always provided. A missing
// ConfigToken fails composition with gioc.ErrMissingDependency; a nil or
// invalid Configuration, an empty name included, fails it with ErrBootstrap.
// Nil options are the defaults of Options. Dynamic services come from
// runtime.Register.
func Register(options *RegisterOptions) *gioc.Module {
	if options == nil {
		options = Options()
	}
	signals := slices.Clone(options.signals)
	if len(signals) == 0 {
		signals = []os.Signal{os.Interrupt, syscall.SIGTERM}
	}
	parent := options.parent
	if parent == nil {
		parent = context.Background()
	}
	shutdownHooks := !options.noShutdownHooks
	resolved := func(values gioc.Injections) *Configuration {
		return gioc.MustResolve[*Configuration](resolvedToken, values)
	}
	return gioc.NewModule("ApplicationModule").Global().Provide(
		gioc.FactoryProvider(resolvedToken, gioc.NewFactory(gioc.Inject(ConfigToken), gioc.Singleton, resolveConfiguration), false),
		gioc.FactoryProvider(react.ApplicationNameToken, gioc.NewFactory(gioc.Inject(resolvedToken), gioc.Singleton, func(values gioc.Injections) (string, error) {
			return resolved(values).Name, nil
		}), true),
		gioc.FactoryProvider(react.ApplicationIdToken, gioc.NewFactory(gioc.Inject(resolvedToken), gioc.Singleton, func(values gioc.Injections) (*string, error) {
			return &resolved(values).Id, nil
		}), true),
		gioc.FactoryProvider(react.ApplicationTagToken, gioc.NewFactory(gioc.Inject(resolvedToken), gioc.Singleton, func(values gioc.Injections) (*string, error) {
			return &resolved(values).Tag, nil
		}), true),
		// The signal handler is installed when the container builds the
		// Lifecycle, so a module that is never built registers nothing.
		gioc.FactoryProvider(react.ApplicationLifecycleToken, gioc.NewFactory(gioc.Inject(resolvedToken), gioc.Singleton, func(values gioc.Injections) (*Lifecycle, error) {
			config := resolved(values)
			ctx, cancel, stop := interruptible(parent, signals)
			return newLifecycle(ctx, cancel, stop, shutdownHooks, config.shutdownTimeout(), config.closeTimeout()), nil
		}), true),
		gioc.FactoryProvider(react.ApplicationContextToken, gioc.NewFactory(gioc.Inject(react.ApplicationLifecycleToken), gioc.Singleton, func(values gioc.Injections) (context.Context, error) {
			return ResolveLifecycle(values).ctx, nil
		}), true),
	)
}

// resolvedToken resolves the Configuration in force: the one under
// ConfigToken, validated, with its ID and tag generated when empty. It is
// private to the module.
const resolvedToken gioc.Token = "ApplicationResolvedConfiguration"

// resolveConfiguration returns a validated copy of the *Configuration under
// ConfigToken, with an empty ID or tag generated.
func resolveConfiguration(values gioc.Injections) (*Configuration, error) {
	configured, err := gioc.Resolve[*Configuration](ConfigToken, values)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrBootstrap, ConfigToken, err)
	}
	if err := configured.Validate(); err != nil {
		return nil, err
	}
	resolved := *configured
	resolved.Id = cmp.Or(resolved.Id, GeneratedIdPrefix+newUUID())
	resolved.Tag = cmp.Or(resolved.Tag, GeneratedTagPrefix+newUUID())
	return &resolved, nil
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
