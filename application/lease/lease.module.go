package lease

import (
	"context"
	"log/slog"
	"slices"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Register builds a global module that provides the Registry of resources of
// type S (react.LeaseRegistryToken) and its options (react.LeaseOptionsToken).
// The application provides the store under react.LeaseStoreToken and the
// registry's *Configuration under ConfigToken (ProvideConfig or a
// config.Provider projection). Unless WithLifecycle(false) is set, the registry refreshes
// its leases with Run on the application's context and releases them in a
// shutdown hook, so the module also needs application.Register. Invalid
// options, including nil ones, which have no key, a nil or invalid
// Configuration, a nil store and an empty instance ID fail composition with
// ErrInvalid; a missing ConfigToken or store fails it with
// gioc.ErrMissingDependency.
func Register[S comparable](options *RegisterOptions[S]) *gioc.Module {
	if options == nil {
		options = Options[S]()
	}
	snapshot := *options
	injections := RegistryInjections
	if !snapshot.noLifecycle {
		injections = slices.Concat(RegistryInjections, gioc.Inject(react.ApplicationContextToken, react.ApplicationLifecycleToken))
	}
	return gioc.NewModule("LeaseModule").Global().Provide(
		gioc.ValueProvider(react.LeaseOptionsToken, &snapshot, true),
		gioc.FactoryProvider(react.LeaseRegistryToken, gioc.NewFactory(injections, gioc.Singleton, func(values gioc.Injections) (*Registry[S], error) {
			registry, err := NewRegistry[S](values)
			if err != nil || snapshot.noLifecycle {
				return registry, err
			}
			values.Require(injections...)
			registry.attach(
				gioc.MustResolve[context.Context](react.ApplicationContextToken, values),
				gioc.MustResolve[react.ILifecycle](react.ApplicationLifecycleToken, values),
			)
			return registry, nil
		}), true),
	)
}

// attach refreshes the registry's leases until ctx, the application's context,
// ends, and releases them in a shutdown hook. The hook is a close hook, so it
// runs after the pre-shutdown hooks have stopped the work on the resources,
// and, registered after the store's own close hook, before the store closes.
func (registry *Registry[S]) attach(ctx context.Context, lifecycle react.ILifecycle) {
	go registry.Run(ctx, nil)
	lifecycle.AddHook(func() {
		// A signal ends the application context before the hooks run; the
		// release outlives it, and each store call is bounded by the call
		// timeout.
		if err := registry.Close(context.WithoutCancel(ctx)); err != nil {
			slog.Error("leases were not released at shutdown", "component", "lease", "error", err)
		}
	})
}

// ResolveRegistry returns the *Registry[S] provided as
// react.LeaseRegistryToken. S must match the type the module was registered
// with. It panics when the token is not provided.
func ResolveRegistry[S comparable](injections gioc.Injections) *Registry[S] {
	return gioc.MustResolve[*Registry[S]](react.LeaseRegistryToken, injections)
}

// ResolveStore returns the IStore the application provides as
// react.LeaseStoreToken. It panics when the token is not provided.
func ResolveStore(injections gioc.Injections) IStore {
	return gioc.MustResolve[IStore](react.LeaseStoreToken, injections)
}
