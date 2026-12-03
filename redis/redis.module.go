package redis

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// ServiceToken resolves the *Service; nil without a Config.
var ServiceToken = react.RedisServiceToken

// Register builds a global module that provides the *Service (ServiceToken)
// from ConfigToken and, when the options enable it, the *StreamsService
// (StreamsServiceToken). The application provides the configs; without a
// Config the services resolve nil. Each call builds a new module. Nil options
// are the defaults of Options().
func Register(options *RegisterOptions) *gioc.Module {
	if options == nil {
		options = Options()
	}
	module := gioc.NewModule("RedisModule").Global().Provide(
		gioc.FactoryProvider(ServiceToken, gioc.NewFactory(ServiceInjections, gioc.Singleton, NewService), true),
	)
	if options.streams {
		module.Provide(gioc.FactoryProvider(StreamsServiceToken, gioc.NewFactory(StreamsServiceInjections, gioc.Singleton, NewStreamsService), true))
	}
	return module
}

// ResolveService returns the *Service injected as ServiceToken; nil without a
// Config. It panics when ServiceToken is not provided.
func ResolveService(injections gioc.Injections) *Service {
	return gioc.MustResolve[*Service](ServiceToken, injections)
}
