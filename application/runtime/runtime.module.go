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
// ProvideConfigurationStore. The service adds a pre-shutdown hook to the
// application's lifecycle (react.ApplicationLifecycleToken) that stops every
// running service, dependents first, before the infrastructure hooks close
// what the services use. A missing or nil store, or a negative duration, fails
// composition. Nil options register the defaults of Options.
func Register(options *RegisterOptions) *gioc.Module {
	if options == nil {
		options = Options()
	}
	token := cmp.Or(options.token, ConfigurationServiceToken)
	startDuration, stopDuration, updateDuration := options.startDuration, options.stopDuration, options.updateDuration
	shutdownDuration := options.shutdownDuration
	injections := gioc.Inject(react.ApplicationContextToken, react.ApplicationLifecycleToken, ConfigurationStoreToken)
	return gioc.NewModule("RuntimeModule[" + string(token) + "]").Global().Provide(
		gioc.FactoryProvider(token, gioc.NewFactory(injections, gioc.Singleton, func(values gioc.Injections) (*ConfigurationService, error) {
			values.Require(injections...)
			if min(startDuration, stopDuration, updateDuration, shutdownDuration) < 0 {
				return nil, fmt.Errorf("%w: durations must not be negative", ErrInvalid)
			}
			store, err := gioc.Resolve[IConfigurationStore](ConfigurationStoreToken, values)
			if err != nil || react.IsNil(store) {
				return nil, fmt.Errorf("%w: no IConfigurationStore under %s", ErrInvalid, ConfigurationStoreToken)
			}
			service := &ConfigurationService{
				parent:         gioc.MustResolve[context.Context](react.ApplicationContextToken, values),
				store:          store,
				startDuration:  startDuration,
				stopDuration:   stopDuration,
				updateDuration: updateDuration,
				entries:        map[gioc.Token]*entry{},
			}
			lifecycle := gioc.MustResolve[react.ILifecycle](react.ApplicationLifecycleToken, values)
			lifecycle.AddPreShutdownHook(func() {
				// A signal ends the application context before the hooks
				// run, so the services stop under a context detached from
				// its cancellation and bounded by the shutdown duration.
				ctx, cancel := context.WithTimeout(context.WithoutCancel(service.parent), cmp.Or(shutdownDuration, DefaultShutdownDuration))
				defer cancel()
				if err := service.shutdown(ctx); err != nil {
					slog.Error("services did not stop at shutdown", "component", "runtime", "token", string(token), "error", err)
				}
			})
			return service, nil
		}), true),
	)
}

// ResolveConfigurationService returns the *ConfigurationService injected as
// ConfigurationServiceToken. A module registered with Options().WithToken
// resolves by that token instead. It panics when the token is not provided.
func ResolveConfigurationService(injections gioc.Injections) *ConfigurationService {
	return gioc.MustResolve[*ConfigurationService](ConfigurationServiceToken, injections)
}
