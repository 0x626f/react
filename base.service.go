package react

import (
	"context"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/application"
)

var BaseServiceInjections = []gioc.Token{
	application.LifecycleToken,
	LoggerToken,
}

type BaseService struct {
	Ctx  context.Context
	Stop context.CancelFunc

	Lifecycle *application.Lifecycle
	Logger    ILogger
}

func (service *BaseService) Bootstrap(_ gioc.Token, injections gioc.Injections) {
	injections.Require(BaseServiceInjections...)

	service.Lifecycle = gioc.MustResolve[*application.Lifecycle](application.LifecycleToken, injections)
	service.Logger = gioc.MustResolve[ILogger](LoggerToken, injections)

	service.Ctx, service.Stop = service.Lifecycle.DeriveContext()
}

type BaseConfigurableService[T any] struct {
	BaseService
	Config T
}

func (service *BaseConfigurableService[T]) Bootstrap(impl gioc.Token, config gioc.Token, injections gioc.Injections) {
	service.BaseService.Bootstrap(impl, injections)
	service.Config = gioc.MustResolve[T](config, injections)
}

func InjectFromBase(tokens ...gioc.Token) []gioc.Token {
	return append(tokens, BaseServiceInjections...)
}
