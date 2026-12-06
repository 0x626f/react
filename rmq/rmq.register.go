package rmq

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/runtime"
)

// ConsumerProvider registers one consumer or consumer source. Create it with
// Consumer or ConsumerSource.
type ConsumerProvider struct{ registration }

// ProducerProvider registers one producer or producer source. Create it with
// Producer or ProducerSource.
type ProducerProvider struct{ registration }

// registration is one endpoint provider, or why it cannot be built.
type registration struct {
	token    gioc.Token
	provider gioc.IProvider
	err      error
	// deferred is set by Register from the options before the provider is
	// built by the container: a deferred endpoint is registered and not started.
	deferred *bool
}

// Register builds the module of the endpoints, and is the
// only entry point of the package: the module imports the one global
// connection module (rmq.ServiceToken, which resolves nil without a
// ModuleConfig), and the application imports Register's result and
// runtime.Register. A container holds one such module, so all its endpoints
// go into one Options chain.
//
// Each endpoint registers itself with the ConfigurationService when GIOC
// constructs it, depending on the tokens in its injection list, and starts at
// once. A producer therefore starts before every service that injects it, and
// a consumer after the collaborators its handler uses. A pre-shutdown hook
// stops each endpoint through the runtime service, so consumers drain before
// the connection closes. Consumer tokens are private to the module; producer
// tokens are exported, so a module that imports the result can inject them.
// The endpoint constructors resolve from the modules the result imports: call
// Import on it for the dependencies they share with other modules. A
// start failure fails composition.
//
// To change an endpoint's settings without rebuilding the graph, inject a
// managed service that holds them (registered with the ConfigurationService)
// and update that service: the runtime stops the endpoint, updates the
// settings and starts the endpoint again, which reads its topology, policy or
// members anew.
//
// Composition fails for an empty or duplicate token, a token with a square
// bracket (source members are registered as token[member]), a nil constructor,
// a nil result, and when rmq.ServiceToken resolves nil (no broker
// configuration). Topology validity is checked at each start. Nil options are
// the defaults of Options().
func Register(options *RegisterOptions) *gioc.Module {
	return register(options, connectionModule())
}

// connectionModule is the one module that provides the RabbitMQ service
// (ServiceToken). Every Register module imports this same module, so a
// container builds one connection however many registrations it holds. The
// module is global: other modules resolve ServiceToken without importing it.
// Without a ModuleConfig the service resolves nil.
var connectionModule = sync.OnceValue(func() *gioc.Module {
	return gioc.NewModule("RmqConnectionModule").Global().
		Provide(gioc.FactoryProvider(ServiceToken, gioc.NewFactory(ServiceInjections, gioc.Singleton, NewService), true))
})

// register is Register with the connection module given; a nil connection
// leaves rmq.ServiceToken to the global modules, which tests use to provide a
// fake broker.
func register(options *RegisterOptions, connection *gioc.Module) *gioc.Module {
	if options == nil {
		options = Options()
	}
	var failure error
	tokens := map[gioc.Token]bool{}
	providers := make([]gioc.IProvider, 0, len(options.consumers)+len(options.producers))
	check := func(kind string, entry *registration) {
		switch {
		case entry == nil:
			failure = errors.Join(failure, fmt.Errorf("%w: a nil %s provider", ErrEndpoint, kind))
		case entry.err != nil:
			failure = errors.Join(failure, entry.err)
		case tokens[entry.token]:
			failure = errors.Join(failure, fmt.Errorf("%w: token %q is registered twice", ErrEndpoint, entry.token))
		default:
			tokens[entry.token] = true
			*entry.deferred = options.deferStart
			providers = append(providers, entry.provider)
		}
	}
	for _, consumer := range options.consumers {
		check("consumer", consumer.entry())
	}
	for _, producer := range options.producers {
		check("producer", producer.entry())
	}
	module := gioc.NewModule("RmqModule")
	if connection != nil {
		module.Import(connection)
	}
	if failure != nil {
		return module.Provide(gioc.FactoryProvider(gioc.Token("RmqRegistration"), gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (any, error) {
			return nil, failure
		}), false))
	}
	return module.Provide(providers...)
}

// Consumer registers one consumer under token. Its constructor receives the
// injections listed, plus the broker and the runtime service. The token
// resolves the IConsumer inside the module only.
func Consumer(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IConsumer]) *ConsumerProvider {
	return consumerProvider(token, injections, constructor, false, func(consumer IConsumer) func(context.Context) ([]IConsumer, error) {
		return func(context.Context) ([]IConsumer, error) { return []IConsumer{consumer}, nil }
	})
}

// ConsumerSource registers a source of consumers under token. The source is a
// singleton resolved once; its Consumers method runs at each managed start,
// and two consumers of one queue fail that start.
func ConsumerSource(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IConsumerSource]) *ConsumerProvider {
	return consumerProvider(token, injections, constructor, true, func(source IConsumerSource) func(context.Context) ([]IConsumer, error) {
		return source.Consumers
	})
}

// Producer registers one producer under token. Its constructor receives the
// injections listed, plus the broker and the runtime service. The module
// exports the token.
func Producer(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IProducer]) *ProducerProvider {
	return producerProvider(token, injections, constructor, false, func(producer IProducer) func(context.Context) ([]IProducer, error) {
		return func(context.Context) ([]IProducer, error) { return []IProducer{producer}, nil }
	})
}

// ProducerSource registers a source of producers under token; its Producers
// method runs at each managed start.
func ProducerSource(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IProducerSource]) *ProducerProvider {
	return producerProvider(token, injections, constructor, true, func(source IProducerSource) func(context.Context) ([]IProducer, error) {
		return source.Producers
	})
}

func consumerProvider[T any](token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[T], source bool, members func(T) func(context.Context) ([]IConsumer, error)) *ConsumerProvider {
	deferred := new(bool)
	provider, err := endpointProvider(token, injections, constructor, false, deferred, func(broker *Service, appCtx context.Context, value T) runtime.IDynamicService {
		return newConsumerEndpoint(string(token), broker, appCtx, source, members(value))
	})
	return &ConsumerProvider{registration{token: token, provider: provider, err: err, deferred: deferred}}
}

func producerProvider[T any](token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[T], source bool, providers func(T) func(context.Context) ([]IProducer, error)) *ProducerProvider {
	deferred := new(bool)
	provider, err := endpointProvider(token, injections, constructor, true, deferred, func(broker *Service, _ context.Context, value T) runtime.IDynamicService {
		return newProducerEndpoint(string(token), broker, source, providers(value))
	})
	return &ProducerProvider{registration{token: token, provider: provider, err: err, deferred: deferred}}
}

// entry is the registration of provider, nil for a nil provider.
func (provider *ConsumerProvider) entry() *registration {
	if provider == nil {
		return nil
	}
	return &provider.registration
}

// entry is the registration of provider, nil for a nil provider.
func (provider *ProducerProvider) entry() *registration {
	if provider == nil {
		return nil
	}
	return &provider.registration
}

// endpointProvider wraps constructor in a singleton FactoryProvider. The
// wrapped constructor builds the user's value, validates it, then registers
// its endpoint with the runtime service and, unless deferred, starts it. The endpoint depends on
// the tokens of the injection list, which orders the starts.
func endpointProvider[T any](token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[T], exportable bool, deferred *bool, endpoint func(*Service, context.Context, T) runtime.IDynamicService) (gioc.IProvider, error) {
	switch {
	case token == "":
		return nil, fmt.Errorf("%w: an endpoint needs a token", ErrEndpoint)
	case constructor == nil:
		return nil, fmt.Errorf("%w: endpoint %q has no constructor", ErrEndpoint, token)
	case strings.ContainsAny(string(token), "[]"):
		// Source members are registered as token[member].
		return nil, fmt.Errorf("%w: endpoint token %q contains a square bracket", ErrEndpoint, token)
	case slices.Contains(injections, ""):
		return nil, fmt.Errorf("%w: endpoint %q injects an empty token", ErrEndpoint, token)
	}
	all := slices.Concat(injections, []gioc.Token{ServiceToken, runtime.ConfigurationServiceToken, react.ApplicationContextToken, react.ApplicationLifecycleToken})
	factory := gioc.NewFactory(all, gioc.Singleton, func(values gioc.Injections) (T, error) {
		values.Require(all...)
		value, err := constructor(values)
		if err != nil {
			return react.Zero[T](), err
		}
		if react.IsNil(value) {
			return react.Zero[T](), fmt.Errorf("%w: constructor of %q returned nil", ErrEndpoint, token)
		}
		broker, _ := gioc.Resolve[*Service](ServiceToken, values)
		services, _ := gioc.Resolve[*runtime.ConfigurationService](runtime.ConfigurationServiceToken, values)
		if broker == nil || services == nil {
			return react.Zero[T](), fmt.Errorf("%w: endpoint %q needs the RabbitMQ service (rmq.Register with a ModuleConfig) and the runtime service", ErrEndpoint, token)
		}
		appCtx := application.ResolveContext(values)
		if err = services.Register(token, endpoint(broker, appCtx, value), &endpointSettings{}, slices.Clone(injections)...); err != nil {
			return react.Zero[T](), fmt.Errorf("rmq: register endpoint %q: %w", token, err)
		}
		// Endpoints stop before the connection closes: consumers end intake
		// and drain while their channels are still open. The application
		// context has ended by then, so the stop has a context of its own,
		// which the runtime bounds with its stop duration; DrainTimeout bounds
		// the drain too. Without either, the drain waits for the handlers.
		gioc.MustResolve[react.ILifecycle](react.ApplicationLifecycleToken, values).AddPreShutdownHook(func() {
			if err := services.Stop(token, context.WithoutCancel(appCtx)); err != nil {
				broker.logError("RabbitMQ endpoint %s did not stop cleanly: %s", token, err)
			}
		})
		// A deferred endpoint is started by the application, in its own order:
		// starting one starts every key it depends on.
		if *deferred {
			return value, nil
		}
		if err = services.Start(token, appCtx); err != nil {
			return react.Zero[T](), fmt.Errorf("rmq: start endpoint %q: %w", token, err)
		}
		return value, nil
	})
	return gioc.FactoryProvider(token, factory, exportable), nil
}
