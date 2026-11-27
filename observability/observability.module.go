package observability

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Module provides the application logger (LoggerModule, configured by
// react.LoggerConfigToken) and the observability services (ServiceModule).
func Module(config Config) *gioc.Module {
	return gioc.NewModule("Observability").Global().Import(LoggerModule(), ServiceModule(config))
}

// ServiceModule provides config (react.ObservabilityConfigToken) and a new
// *Service for every resolution of react.ObservabilityServiceToken, over the
// logger the application provides as react.LoggerToken.
func ServiceModule(config Config) *gioc.Module {
	return gioc.NewModule("ObservabilityService").Global().Provide(
		gioc.ValueProvider(react.ObservabilityConfigToken, &config, true),
		gioc.FactoryProvider(react.ObservabilityServiceToken, gioc.NewFactory(ServiceInjections, gioc.Prototype, NewService), true),
	)
}

// ResolveService returns the Service injected as react.ObservabilityServiceToken.
func ResolveService(values gioc.Injections) *Service {
	return gioc.MustResolve[*Service](react.ObservabilityServiceToken, values)
}
