package observability

import (
	"errors"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Options configure Module.
type Options struct {
	// ErrorFields describes errors in records; DefaultErrorFields when nil.
	ErrorFields ErrorFields
}

// ServiceInjections are the dependencies of a Service: the application name
// and instance ID (the application shell provides both) and the logger.
var ServiceInjections = gioc.Inject(react.ApplicationNameToken, react.ApplicationIdToken, react.LoggerToken)

// Module provides the application logger (LoggerModule, configured by
// react.LoggerConfigToken) and a new *Service for every resolution of
// react.ObservabilityServiceToken.
func Module(options Options) *gioc.Module {
	return gioc.NewModule("Observability").Global().
		Import(LoggerModule()).
		Provide(
			gioc.FactoryProvider(react.ObservabilityServiceToken, gioc.NewFactory(ServiceInjections, gioc.Prototype, func(values gioc.Injections) (*Service, error) {
				return newService(options, values)
			}), true),
		)
}

func newService(options Options, values gioc.Injections) (*Service, error) {
	gioc.Require(values, ServiceInjections...)
	logger, ok := gioc.MustResolve[react.ILogger](react.LoggerToken, values).(*author.Logger)
	if !ok {
		return nil, errors.New("observability: the application logger must be an *author.Logger")
	}
	identity := Identity{Name: gioc.MustResolve[string](react.ApplicationNameToken, values), ID: gioc.MustResolve[*string](react.ApplicationIdToken, values)}
	return New(identity, logger, options.ErrorFields)
}

// ResolveService returns the Service injected as react.ObservabilityServiceToken.
func ResolveService(values gioc.Injections) *Service {
	return gioc.MustResolve[*Service](react.ObservabilityServiceToken, values)
}
