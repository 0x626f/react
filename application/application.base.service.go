package application

import (
	"context"
	"slices"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/observability"
)

// BaseServiceInjections are the dependencies every BaseService resolves: the
// application's lifecycle, its logger and an observability service.
var BaseServiceInjections = []gioc.Token{
	react.ApplicationLifecycleToken,
	react.LoggerToken,
	react.ObservabilityServiceToken,
}

// BaseService is embedded by infrastructure and domain services. Bootstrap
// resolves the lifecycle and the logger, derives the service's context from
// the application's, and gives the service its own observability service
// writing through the service's logger. Observability is nil, with a
// warning, when the service logger is not an *author.Logger or the resolved
// service already had a logger.
type BaseService struct {
	Ctx  context.Context
	Stop context.CancelFunc

	Lifecycle     react.ILifecycle
	Logger        react.ILogger
	Observability *observability.Service
}

// Bootstrap resolves the service's collaborators from injections and derives
// its context from the application's. It runs once, while the container
// builds the service.
func (service *BaseService) Bootstrap(_ gioc.Token, injections gioc.Injections) {
	injections.Require(BaseServiceInjections...)

	service.Lifecycle = gioc.MustResolve[react.ILifecycle](react.ApplicationLifecycleToken, injections)
	service.Logger = gioc.MustResolve[react.ILogger](react.LoggerToken, injections)
	service.Observability, _ = gioc.Resolve[*observability.Service](react.ObservabilityServiceToken, injections)
	if err := service.Observability.SetLogger(service.Logger); err != nil {
		// The logger is not an *author.Logger, or a shared instance already
		// writes through another service's logger.
		service.Logger.Warning("Observability is unavailable for this service: %s", err)
		service.Observability = nil
	}

	service.Ctx, service.Stop = service.Lifecycle.DeriveContext()
}

// BaseConfigurableService is a BaseService with its configuration.
type BaseConfigurableService[T any] struct {
	BaseService
	Config T
}

// Bootstrap bootstraps the embedded BaseService, then resolves the service's
// configuration under the config token.
func (service *BaseConfigurableService[T]) Bootstrap(impl gioc.Token, config gioc.Token, injections gioc.Injections) {
	service.BaseService.Bootstrap(impl, injections)
	service.Config = gioc.MustResolve[T](config, injections)
}

// InjectFromBase appends BaseServiceInjections to tokens.
func InjectFromBase(tokens ...gioc.Token) []gioc.Token {
	return slices.Concat(tokens, BaseServiceInjections)
}
