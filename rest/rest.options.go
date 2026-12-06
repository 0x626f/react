package rest

// RegisterOptions describe the module Register builds. Create them with
// Options and configure them with the With methods; each returns the options
// for chaining. Register reads the options when it is called: changing them
// afterwards does not change the module.
type RegisterOptions struct {
	prefix       string
	controllers  []*Provider[IController]
	middlewares  []*Provider[IMiddleware]
	guards       []*Provider[IGuard]
	interceptors []*Provider[IInterceptor]
	handlers     []*Handler
	answer       DefaultAnswer
	deferred     bool
}

// Options returns empty RegisterOptions. Defaults: no prefix, so resources
// are mounted at their own path; no controller, so every request answers 404;
// no global middleware, guard, interceptor or fiber handler. Exception filters
// are never global: each resource and endpoint lists its own.
func Options() *RegisterOptions {
	return &RegisterOptions{}
}

// WithPrefix mounts every resource under prefix, such as "/api/v1",
// replacing any set before. A prefix starts with a slash and does not end
// with one. The default is none.
func (options *RegisterOptions) WithPrefix(prefix string) *RegisterOptions {
	options.prefix = prefix
	return options
}

// WithControllers appends controllers (see Controller), mounted in the order
// given.
func (options *RegisterOptions) WithControllers(providers ...*Provider[IController]) *RegisterOptions {
	options.controllers = append(options.controllers, providers...)
	return options
}

// WithMiddlewares appends global middlewares (see Middleware); they run for
// every controller in the order given, before the resources' and endpoints'
// own middlewares.
func (options *RegisterOptions) WithMiddlewares(providers ...*Provider[IMiddleware]) *RegisterOptions {
	options.middlewares = append(options.middlewares, providers...)
	return options
}

// WithGuards appends global guards (see Guard); they run for every endpoint
// of every controller in the order given, after the middlewares and before
// the resources' and endpoints' own guards. Every guard must allow a request.
// The default is none, so an endpoint without guards of its own is public.
func (options *RegisterOptions) WithGuards(providers ...*Provider[IGuard]) *RegisterOptions {
	options.guards = append(options.guards, providers...)
	return options
}

// WithInterceptors appends global interceptors (see Interceptor); they wrap
// every controller, the first outermost, around the resources' and endpoints'
// own interceptors.
func (options *RegisterOptions) WithInterceptors(providers ...*Provider[IInterceptor]) *RegisterOptions {
	options.interceptors = append(options.interceptors, providers...)
	return options
}

// WithHandlers appends handlers that run for every request before routing,
// in the order given, each wrapping the ones after it: AccessLog, RequestId,
// CORS, Helmet, or any fiber middleware through NewHandler. A handler sees
// the request ID in its ctx only when it comes after RequestId. They are not
// built by the container.
func (options *RegisterOptions) WithHandlers(handlers ...*Handler) *RegisterOptions {
	options.handlers = append(options.handlers, handlers...)
	return options
}

// WithDeferredStart builds the server without listening: Server.Start begins
// serving and Server.Shutdown ends it, again and again, each start on a new
// listener with the same routes. The application's shutdown still drains and
// closes a server that serves. Without it the server listens once the
// container has built it and stops once.
func (options *RegisterOptions) WithDeferredStart() *RegisterOptions {
	options.deferred = true
	return options
}

// WithDefaultAnswer replaces the answer the server gives when no exception
// filter did, for every error a request ends with, including those of a
// request no route matched (404, 405) or a body over the limit (413), which
// no filter sees. The server logs a failure before it asks the answer. A
// DefaultAnswer that returns nil, or panics, leaves the built-in answer.
func (options *RegisterOptions) WithDefaultAnswer(answer DefaultAnswer) *RegisterOptions {
	options.answer = answer
	return options
}
