package observability

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Module provides the application logger (LoggerModule, configured by
// react.LoggerConfigToken) and the observability services (ServiceModule).
func Module() *gioc.Module {
	return gioc.NewModule("ObservabilityModule").Global().Import(LoggerModule(), ServiceModule())
}

// ServiceModule provides a new *Service, without a logger, for every
// resolution of react.ObservabilityServiceToken. The application provides
// react.ApplicationNameToken, react.ApplicationIdToken and
// react.ApplicationTagToken (the application shell does).
func ServiceModule() *gioc.Module {
	return gioc.NewModule("ObservabilityServiceModule").Global().Provide(
		gioc.FactoryProvider(react.ObservabilityServiceToken, gioc.NewFactory(ServiceInjections, gioc.Prototype, NewService), true),
	)
}

// ResolveService returns the Service injected as react.ObservabilityServiceToken.
func ResolveService(values gioc.Injections) *Service {
	return gioc.MustResolve[*Service](react.ObservabilityServiceToken, values)
}
