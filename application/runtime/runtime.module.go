package runtime

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Register builds a global module that provides one ConfigurationService. The
// service's parent context is the application's lifetime context
// (react.ApplicationContextToken). Its IConfigurationStore is resolved from
// ConfigurationStoreToken, which the parent module provides, for example with
// ProvideConfigurationStore. Its call bounds are the *Configuration the
// application provides under ConfigToken, with ProvideConfig or a
// config.Provider projection, resolved when the container builds the service.
// The service adds a pre-shutdown hook
// to the application's lifecycle (react.ApplicationLifecycleToken) that stops
// every running service, dependents first, before the infrastructure hooks
// close what the services use. A missing ConfigToken fails composition with
// gioc.ErrMissingDependency; a nil store, or a nil or invalid Configuration,
// fails it with ErrInvalid. Nil options register the
// defaults of Options.
func Register(options *RegisterOptions) *gioc.Module {
	if options == nil {
		options = Options()
	}
	token := cmp.Or(options.token, ConfigurationServiceToken)
	injections := gioc.Inject(react.ApplicationContextToken, react.ApplicationLifecycleToken, ConfigurationStoreToken, ConfigToken)
	return gioc.NewModule("RuntimeModule[" + string(token) + "]").Global().Provide(
		gioc.FactoryProvider(token, gioc.NewFactory(injections, gioc.Singleton, func(values gioc.Injections) (*ConfigurationService, error) {
			values.Require(injections...)
			config, err := resolveConfiguration(values)
			if err != nil {
				return nil, err
			}
			store, err := gioc.Resolve[IConfigurationStore](ConfigurationStoreToken, values)
			if err != nil || react.IsNil(store) {
				return nil, fmt.Errorf("%w: no IConfigurationStore under %s", ErrInvalid, ConfigurationStoreToken)
			}
			service := &ConfigurationService{
				parent:         gioc.MustResolve[context.Context](react.ApplicationContextToken, values),
				store:          store,
				startDuration:  config.StartDuration.Value(),
				stopDuration:   config.StopDuration.Value(),
				updateDuration: config.UpdateDuration.Value(),
				entries:        map[gioc.Token]*entry{},
			}
			shutdownDuration := config.shutdownDuration()
			lifecycle := gioc.MustResolve[react.ILifecycle](react.ApplicationLifecycleToken, values)
			lifecycle.AddPreShutdownHook(func() {
				// A signal ends the application context before the hooks
				// run, so the services stop under a context detached from
				// its cancellation and bounded by the shutdown duration.
				ctx, cancel := context.WithTimeout(context.WithoutCancel(service.parent), shutdownDuration)
				defer cancel()
				if err := service.shutdown(ctx); err != nil {
					slog.Error("services did not stop at shutdown", "component", "runtime", "token", string(token), "error", err)
				}
			})
			return service, nil
		}), true),
	)
}

// resolveConfiguration returns the validated *Configuration under
// ConfigToken.
func resolveConfiguration(values gioc.Injections) (*Configuration, error) {
	config, err := gioc.Resolve[*Configuration](ConfigToken, values)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, ConfigToken, err)
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return config, nil
}

// ResolveConfigurationService returns the *ConfigurationService injected as
// ConfigurationServiceToken. A module registered with Options().WithToken
// resolves by that token instead. It panics when the token is not provided.
func ResolveConfigurationService(injections gioc.Injections) *ConfigurationService {
	return gioc.MustResolve[*ConfigurationService](ConfigurationServiceToken, injections)
}
