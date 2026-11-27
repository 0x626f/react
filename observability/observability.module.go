package observability

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Module provides the application logger (LoggerModule, configured by
// react.LoggerConfigToken), config (react.ObservabilityConfigToken) and a new
// *Service for every resolution of react.ObservabilityServiceToken.
func Module(config Config) *gioc.Module {
	return gioc.NewModule("Observability").Global().
		Import(LoggerModule()).
		Provide(
			gioc.ValueProvider(react.ObservabilityConfigToken, &config, true),
			gioc.FactoryProvider(react.ObservabilityServiceToken, gioc.NewFactory(ServiceInjections, gioc.Prototype, NewService), true),
		)
}

// ResolveService returns the Service injected as react.ObservabilityServiceToken.
func ResolveService(values gioc.Injections) *Service {
	return gioc.MustResolve[*Service](react.ObservabilityServiceToken, values)
}
