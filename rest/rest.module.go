package rest

import (
	"errors"
	"fmt"
	"slices"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Provider registers one controller, global middleware, global guard or
// global interceptor of the module. Create it with Controller, Middleware,
// Guard or Interceptor.
type Provider[T any] struct {
	token       gioc.Token
	injections  []gioc.Token
	constructor gioc.Constructor[T]
}

// Controller registers the controller constructor builds under token, with
// the injections listed. The token is private to the module.
func Controller(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IController]) *Provider[IController] {
	return newProvider(token, injections, constructor)
}

// Middleware registers a global middleware under token, with the injections
// listed: it runs for every controller. A middleware that only some
// controllers use goes in their resources (Resource.WithMiddlewares). The token
// is private to the module.
func Middleware(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IMiddleware]) *Provider[IMiddleware] {
	return newProvider(token, injections, constructor)
}

// Guard registers a global guard under token, with the injections listed:
// it runs for every endpoint of every controller, before the resources' and
// endpoints' own guards, so that a controller added without guards is not
// public by mistake. An endpoint the guard must let through says so with a
// value the guard reads (Resource.WithValue, Operation.WithValue). The token
// is private to the module.
func Guard(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IGuard]) *Provider[IGuard] {
	return newProvider(token, injections, constructor)
}

// Interceptor registers a global interceptor under token, with the injections
// listed: it wraps every controller. An interceptor that only some
// controllers use goes in their resources (Resource.WithInterceptors). The
// token is private to the module.
func Interceptor(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IInterceptor]) *Provider[IInterceptor] {
	return newProvider(token, injections, constructor)
}

// reservedTokens are the tokens no registered provider may take: the
// module's own and those the server injects, which a provider of the module
// would shadow.
var reservedTokens = slices.Concat([]gioc.Token{ServerToken}, ServerInjections)

func newProvider[T any](token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[T]) *Provider[T] {
	return &Provider[T]{token: token, injections: slices.Clone(injections), constructor: constructor}
}

// valid is why the provider cannot be registered, checked when Register
// reads it, so that a zero Provider fails composition too.
func (provider *Provider[T]) valid() error {
	switch {
	case provider.token == "":
		return fmt.Errorf("%w: a provider needs a token", ErrRegistration)
	case slices.Contains(reservedTokens, provider.token):
		return fmt.Errorf("%w: token %q is the module's or one the server injects", ErrRegistration, provider.token)
	case provider.constructor == nil:
		return fmt.Errorf("%w: provider %q has no constructor", ErrRegistration, provider.token)
	case slices.Contains(provider.injections, ""):
		return fmt.Errorf("%w: provider %q injects an empty token", ErrRegistration, provider.token)
	}
	return nil
}

// factory is the provider's private singleton FactoryProvider. A constructor
// that returns nil fails composition.
func (provider *Provider[T]) factory() gioc.IProvider {
	factory := gioc.NewFactory(provider.injections, gioc.Singleton, func(values gioc.Injections) (T, error) {
		value, err := provider.constructor(values)
		if err != nil {
			return value, err
		}
		if react.IsNil(value) {
			return value, fmt.Errorf("%w: constructor of %q returned nil", ErrRegistration, provider.token)
		}
		return value, nil
	})
	return gioc.FactoryProvider(provider.token, factory, false)
}

// plan is what Register read from the options: the tokens of each kind, in
// order, and what the server mounts beside them.
type plan struct {
	prefix       string
	handlers     []*Handler
	controllers  []gioc.Token
	middlewares  []gioc.Token
	guards       []gioc.Token
	interceptors []gioc.Token
	answer       DefaultAnswer
	deferred     bool
}

// tokens are every provider token of the plan, which the server injects.
func (plan *plan) tokens() []gioc.Token {
	return slices.Concat(plan.controllers, plan.middlewares, plan.guards, plan.interceptors)
}

// collector gathers the providers of Register and every reason they fail.
type collector struct {
	tokens    map[gioc.Token]bool
	providers []gioc.IProvider
	failure   error
}

// collect adds the valid providers of kind and returns their tokens.
func collect[T any](collector *collector, kind string, providers []*Provider[T]) []gioc.Token {
	var tokens []gioc.Token
	for _, provider := range providers {
		if provider == nil {
			collector.failure = errors.Join(collector.failure, fmt.Errorf("%w: a nil %s provider", ErrRegistration, kind))
			continue
		}
		if err := provider.valid(); err != nil {
			collector.failure = errors.Join(collector.failure, err)
			continue
		}
		switch {
		case collector.tokens[provider.token]:
			collector.failure = errors.Join(collector.failure, fmt.Errorf("%w: token %q is registered twice", ErrRegistration, provider.token))
		default:
			collector.tokens[provider.token] = true
			collector.providers = append(collector.providers, provider.factory())
			tokens = append(tokens, provider.token)
		}
	}
	return tokens
}

// Register builds the REST module, the only entry point of the package: an
// HTTP server (ServerToken, exported) that mounts every controller under the
// prefix and listens once the container constructs it. The application
// provides the *Config (ProvideConfig), the application module and a logger;
// the constructors of the controllers and of the global middlewares, guards
// and interceptors resolve from the modules the result imports, so call Import on
// it for the services they inject. Their tokens are private to the module. A
// container holds one such module, so all controllers go into one Options
// chain; a feature package exports its Controller providers for that chain.
// A second Register in one container is rejected as a duplicate RestModule.
//
// Each of a controller's resources lists its endpoints, a method and a handler
// each, and says what applies to its path: its middlewares, guards,
// interceptors and exception filters; an endpoint adds its own. A request runs
// the global, the resource's and the endpoint's middlewares, the global, the
// resource's then the endpoint's guards, the global interceptors around the
// resource's around the endpoint's, and the handler; an error goes to the
// endpoint's exception filters, then the resource's, then the default answer
// (see IExceptionFilter).
//
// The module drains the server (Server.Drain) from a pre-shutdown hook of the
// application lifecycle, so that requests finish before the resources they
// use close, and closes it (Server.Close) from a shutdown hook; a stop that
// began before, such as a Drain of your own, makes both wait for it. When the
// application runs no shutdown hooks (application WithShutdownHooks(false)),
// the server closes, without a drain, when the application context ends.
//
// Composition fails for an empty or duplicate token, a nil provider or
// constructor, a constructor that returns nil, an invalid prefix (ErrRegistration),
// an invalid or conflicting resource (ErrRoute), an invalid or nil config
// (ErrConfig), and an address the server cannot bind (ErrServer). Nil options
// are the defaults of Options().
func Register(options *RegisterOptions) *gioc.Module {
	if options == nil {
		options = Options()
	}
	collector := &collector{tokens: map[gioc.Token]bool{}}
	plan := &plan{
		prefix:       options.prefix,
		controllers:  collect(collector, "controller", options.controllers),
		interceptors: collect(collector, "interceptor", options.interceptors),
		middlewares:  collect(collector, "middleware", options.middlewares),
		guards:       collect(collector, "guard", options.guards),
		answer:       options.answer,
		deferred:     options.deferred,
	}
	if prefix := options.prefix; prefix != "" {
		if compiled, err := compilePattern(prefix); err != nil || prefix == "/" || compiled.fiber != prefix {
			collector.failure = errors.Join(collector.failure, fmt.Errorf("%w: prefix %q must be literal segments, each after a slash, without a trailing slash", ErrRegistration, prefix))
		}
	}
	for _, handler := range options.handlers {
		if err := handler.valid(); err != nil {
			collector.failure = errors.Join(collector.failure, err)
			continue
		}
		plan.handlers = append(plan.handlers, handler)
	}

	module := gioc.NewModule("RestModule")
	if collector.failure != nil {
		failure := collector.failure
		return module.Provide(gioc.FactoryProvider(ServerToken, gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (*Server, error) {
			return nil, failure
		}), true))
	}
	injections := slices.Concat(ServerInjections, plan.tokens())
	server := gioc.FactoryProvider(ServerToken, gioc.NewFactory(injections, gioc.Singleton, func(values gioc.Injections) (*Server, error) {
		return newServer(plan, values)
	}), true)
	return module.Provide(append(collector.providers, server)...)
}

// ResolveServer returns the *Server injected as ServerToken. It panics when
// ServerToken is not provided.
func ResolveServer(injections gioc.Injections) *Server {
	return gioc.MustResolve[*Server](ServerToken, injections)
}
