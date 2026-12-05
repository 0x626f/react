package observability

import (
	"fmt"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Register builds the global observability module. It provides, exported, the
// application logger (react.LoggerToken), a new *author.Logger for every
// resolution, written as the *Configuration the application provides under
// ConfigToken (ProvideConfig or a config.Provider projection) says; and a new
// *Service, without a logger, for every resolution of
// react.ObservabilityServiceToken, which needs the application's name,
// instance ID and tag (react.ApplicationNameToken, react.ApplicationIdToken,
// react.ApplicationTagToken: application.Register provides them). A missing
// token fails composition with gioc.ErrMissingDependency; a nil or invalid
// Configuration fails it with ErrInvalid.
func Register() *gioc.Module {
	return gioc.NewModule("ObservabilityModule").Global().Provide(
		gioc.FactoryProvider(resolvedToken, gioc.NewFactory(gioc.Inject(ConfigToken), gioc.Singleton, resolveConfiguration), false),
		gioc.FactoryProvider(react.LoggerToken, gioc.NewFactory(gioc.Inject(resolvedToken), gioc.Prototype, func(values gioc.Injections) (react.ILogger, error) {
			return author.New(gioc.MustResolve[*Configuration](resolvedToken, values).logger()), nil
		}), true),
		gioc.FactoryProvider(react.ObservabilityServiceToken, gioc.NewFactory(ServiceInjections, gioc.Prototype, NewService), true),
	)
}

// resolvedToken resolves the validated Configuration once, so composition
// fails on an invalid one before any logger is built. It is private to the
// module.
const resolvedToken gioc.Token = "ObservabilityResolvedConfiguration" // #nosec G101 -- a container token, not a credential.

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

// ResolveService returns the Service injected as react.ObservabilityServiceToken.
func ResolveService(values gioc.Injections) *Service {
	return gioc.MustResolve[*Service](react.ObservabilityServiceToken, values)
}

// ResolveLogger returns the react.ILogger provided as react.LoggerToken. It
// panics when the token is not provided.
func ResolveLogger(injections gioc.Injections) react.ILogger {
	return gioc.MustResolve[react.ILogger](react.LoggerToken, injections)
}
