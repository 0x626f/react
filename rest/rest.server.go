package rest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/gofiber/fiber/v3"
)

// ServerInjections are the dependencies of the server besides the module's
// own providers: its config, the application's context and lifecycle, and
// the logger that records failed requests and the AccessLog handler.
var ServerInjections = []gioc.Token{
	ConfigToken,
	react.ApplicationContextToken,
	react.ApplicationLifecycleToken,
	react.LoggerToken,
}

// methods are the HTTP methods a resource may list.
var methods = []string{
	http.MethodGet,
	http.MethodHead,
	http.MethodPost,
	http.MethodPut,
	http.MethodPatch,
	http.MethodDelete,
	http.MethodOptions,
	http.MethodConnect,
	http.MethodTrace,
}

// Route is one method and path pattern the server serves, with the module's
// prefix, in the resource syntax ("/api/users/{id}").
type Route struct {
	Method string
	Path   string
}

// Server is the HTTP server of the module (ServerToken). By default it is
// built and listening once the container has constructed it, and it stops
// once, by Drain (which the module calls before the application closes its
// resources), Shutdown or Close. With Options().WithDeferredStart() it is
// built but not listening: Start begins serving and Shutdown ends it, as often
// as needed, each start serving the same routes on a new listener. It
// implements react.IHealthChecker.
type Server struct {
	logger react.ILogger
	config *Config
	routes []Route

	// table and handlers are what each start mounts on a new fiber app.
	table    *fiberext.Controller
	handlers []*Handler
	// answer renders what no filter answered, when set.
	answer DefaultAnswer
	// applicationCtx is the application's context, which the requests' own
	// contexts outlive.
	applicationCtx context.Context

	shutdownTimeout time.Duration
	abortTimeout    time.Duration
	requestTimeout  time.Duration
	deferred        bool

	// mu guards current, the serving instance: the one started with the
	// module, or by Start while it serves; after a stop it is the stopped one
	// unless the start is deferred, when it is nil.
	mu      sync.Mutex
	current *instance
}

// instance is one serving of a Server: a fiber app on a listener, the
// requests running on it and its one stop. A deferred Server has one per
// Start; requests of an earlier instance that outlived its abort wait count
// against their own instance.
type instance struct {
	server   *Server
	app      *fiber.App
	listener net.Listener
	logger   react.ILogger

	// ctx is the context of every request; abort ends it when a stop gives
	// up on the drain.
	ctx   context.Context
	abort context.CancelFunc

	served   chan struct{}
	serveErr error

	// accessLogs are the records of the mounted AccessLog handlers, for the
	// refusals enter answers before them (recordAccess).
	accessLogs []func(native fiberext.Context, started time.Time)

	shutdownTimeout time.Duration
	abortTimeout    time.Duration

	// handlers counts the running requests, streams those of them whose
	// streamed body fasthttp still writes; stopping refuses new ones.
	handlers handlers
	streams  streams
	stopping atomic.Bool
	stopOnce sync.Once
	stopped  stopResult
}

var _ react.IHealthChecker = (*Server)(nil)

// DefaultAnswer renders the answer no exception filter gave, for an error a
// request ended with: an *Exception, a request no route matched (404, 405),
// a body over the limit (413), a panic (*PanicError), a context that ended or
// any other error. The server has logged the failure when it was one before
// the answer is asked for. A nil response keeps the built-in answer. Set it
// with RegisterOptions.WithDefaultAnswer.
type DefaultAnswer func(ctx context.Context, request IRequest, err error) IResponse

// running is the current instance: the serving one, or, unless the start is
// deferred, the stopped one; nil when a deferred server does not serve.
func (server *Server) running() *instance {
	server.mu.Lock()
	defer server.mu.Unlock()
	return server.current
}

// Address is the address the server listens on; with Config.Port 0 it holds
// the port the system chose. It is nil while a deferred server does not serve.
func (server *Server) Address() net.Addr {
	if current := server.running(); current != nil {
		return current.listener.Addr()
	}
	return nil
}

// Routes are the routes the server serves, sorted by path, then method,
// with the HEAD route fiber adds for each GET route that has no HEAD
// endpoint of its own.
func (server *Server) Routes() []Route { return slices.Clone(server.routes) }

// Probe is nil while the server serves, and an ErrServer error once it
// stops, by a failure or before a deferred start.
func (server *Server) Probe(context.Context) error {
	current := server.running()
	if current == nil {
		return fmt.Errorf("%w: server is not serving", ErrServer)
	}
	return current.probe()
}

func (current *instance) probe() error {
	if current.stopping.Load() {
		return fmt.Errorf("%w: server is shutting down", ErrServer)
	}
	select {
	case <-current.served:
		return fmt.Errorf("%w: %w", ErrServer, cmp.Or(current.serveErr, errors.New("server shut down")))
	default:
		return nil
	}
}

// Start begins serving on a new listener. It is for a server built with
// WithDeferredStart, and returns ErrServer when the server already serves,
// when the start is not deferred, or when the address cannot be bound, in
// which case nothing is open. Stop it with Shutdown, and start it again.
func (server *Server) Start() error {
	if !server.deferred {
		return fmt.Errorf("%w: the server starts with the module; use WithDeferredStart to start it yourself", ErrServer)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.current != nil {
		return fmt.Errorf("%w: the server already serves", ErrServer)
	}
	current, err := server.start()
	if err != nil {
		return err
	}
	server.current = current
	return nil
}

// start builds the fiber app, binds the listener and serves.
func (server *Server) start() (*instance, error) {
	current := &instance{
		server:          server,
		logger:          server.logger,
		served:          make(chan struct{}),
		shutdownTimeout: server.shutdownTimeout,
		abortTimeout:    server.abortTimeout,
	}
	// Requests must outlive the application context, which ends before the
	// shutdown hooks drain them; the instance ends their context itself.
	current.ctx, current.abort = context.WithCancel(context.WithoutCancel(server.applicationCtx))
	current.app = fiber.New(server.config.fiber(current.handleError).Config)
	// fiber keeps a ConnState callback set before it serves.
	current.app.Server().ConnState = current.connState
	current.app.Use(current.enter)
	for _, handler := range server.handlers {
		current.app.Use(handler.mount(current))
	}
	group := current.app.Group(server.table.Path)
	for _, resource := range server.table.Resources {
		group.Add([]string{resource.Method}, resource.Path, resource.Handler)
	}
	var err error
	if current.listener, err = server.config.listen(); err != nil {
		current.abort()
		return nil, fmt.Errorf("%w: listen on %s: %w", ErrServer, server.config.Address(), err)
	}
	go current.serve()
	return current, nil
}

// ended clears current after a stop of a deferred server, so that it can start
// again; a server that starts with the module keeps its stopped instance,
// whose outcome later stops return.
func (server *Server) ended(stopped *instance) {
	if !server.deferred {
		return
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.current == stopped {
		server.current = nil
	}
}

// serve runs the instance on its listener until Shutdown; a failure before
// Shutdown is logged and kept for Probe.
func (current *instance) serve() {
	defer close(current.served)
	err := current.app.Listener(current.listener, fiber.ListenConfig{DisableStartupMessage: true})
	if err != nil && current.ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
		current.serveErr = err
		current.logger.Error("REST server stopped serving: %s", err)
	}
}

// enter is the first handler of every request. It counts the request as
// running from here, so that a drain waits for it through every handler, the
// error answer and the writing of a streamed body (Server.leave), and
// refuses it with 503, closing the connection, when it arrives after a stop
// began. It gives the request the server's context,
// which ends when a stop gives up on the drain, so that handlers and the
// pipeline derive from it. It answers an error the handlers return (no
// route, a body over the limit) itself, while the request still counts. A
// panic in a handler, the pipeline or the response's writing answers a 500
// (a *PanicError) instead of ending the process.
func (server *instance) enter(native fiberext.Context) (err error) {
	server.handlers.enter()
	defer server.leave(native)
	if server.stopping.Load() {
		err = write(native, NewException(http.StatusServiceUnavailable, "Server is shutting down").Response().WithHeader(fiber.HeaderConnection, "close"))
		server.recordAccess(native)
		return err
	}
	native.SetContext(server.ctx)
	if err = proceed(native); err != nil {
		return server.handleError(native, err)
	}
	return nil
}

// proceed runs the handlers after the current one. A panic in them restarts
// the response and is a *PanicError, for the caller to answer.
func proceed(native fiberext.Context) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicked := newPanicError(recovered)
			restart(native)
			err = panicked
		}
	}()
	return native.Next()
}

// restart resets the response after a panic, as what the panicking code
// wrote is unreliable. It keeps the headers the handlers set before the
// pipeline started (CORS, Helmet, the request ID); after a panic in a
// handler before that, only the request ID header.
func restart(native fiberext.Context) {
	native.Response().Reset()
	if exchange := exchangeOf(native); exchange != nil {
		exchange.mounted.CopyTo(&native.Response().Header)
		return
	}
	restoreRequestId(native)
}

// recordAccess writes the AccessLog records of an answer enter gave before
// the handlers, timed from the request's start.
func (server *instance) recordAccess(native fiberext.Context) {
	for _, record := range server.accessLogs {
		record(native, native.RequestCtx().Time())
	}
}

// handleError is fiber's error handler: a request no route matched, a body
// over the limit or a failed write. It gets the default answer: no
// controller, so no filter, applies.
func (server *instance) handleError(native fiberext.Context, err error) error {
	if fiberError, ok := errors.AsType[*fiber.Error](err); ok {
		err = NewException(fiberError.Code, fiberError.Message).WithCause(err)
	}
	return write(native, server.server.catch(native.Context(), &nativeRequest{native: native, route: routeOf(native)}, nil, err))
}

// newServer builds the server of plan from the resolved injections and, unless
// the start is deferred, mounts and starts it. Every failure is returned
// before the server listens, except a bind failure, which closes nothing
// because nothing is open yet.
func newServer(plan *plan, values gioc.Injections) (*Server, error) {
	config, err := gioc.Resolve[*Config](ConfigToken, values)
	if err != nil {
		return nil, err
	}
	if err = config.Validate(); err != nil {
		return nil, err
	}
	lifecycle := gioc.MustResolve[react.ILifecycle](react.ApplicationLifecycleToken, values)
	server := &Server{
		logger:          gioc.MustResolve[react.ILogger](react.LoggerToken, values),
		config:          config,
		handlers:        plan.handlers,
		answer:          plan.answer,
		applicationCtx:  application.ResolveContext(values),
		shutdownTimeout: config.Shutdown(),
		abortTimeout:    config.Abort(),
		requestTimeout:  config.RequestTimeout.Value(),
		deferred:        plan.deferred,
	}
	if server.table, err = server.compile(plan, values); err != nil {
		return nil, err
	}
	if !server.deferred {
		if server.current, err = server.start(); err != nil {
			return nil, err
		}
	}
	// The drain runs before the application closes the resources requests
	// use; the close is the backstop, so that the server never outlives
	// them.
	lifecycle.AddPreShutdownHook(server.drainWithApplication)
	lifecycle.AddHook(server.closeWithApplication)
	server.endWithApplication(server.applicationCtx, lifecycle)
	return server, nil
}

// drainWithApplication drains the server before the application closes its
// resources, and logs a failure to drain. After an earlier stop (Drain,
// Shutdown or Close) it does nothing more: that stop reported its outcome.
func (server *Server) drainWithApplication() {
	if current := server.running(); current == nil || current.stopping.Load() {
		return
	}
	if err := server.Drain(); err != nil {
		server.logger.Error("REST server did not drain cleanly: %s", err)
	}
}

// closeWithApplication closes the server when the application closes its
// resources, and logs a failure to close; after a stop that began before,
// such as the drain, it only waits for it, as that stop reported its own
// outcome.
func (server *Server) closeWithApplication() {
	current := server.running()
	if current == nil {
		return
	}
	stopped := current.stopping.Load()
	if err := server.Close(); err != nil && !stopped {
		server.logger.Error("REST server did not close cleanly: %s", err)
	}
}

// endWithApplication closes the server with the application context when
// the lifecycle runs no shutdown hooks: nothing else would end it, as the
// requests' context is detached from the application's. The drain runs from
// a hook too, so the server then closes without a drain.
func (server *Server) endWithApplication(applicationCtx context.Context, lifecycle react.ILifecycle) {
	if hooks, ok := lifecycle.(interface{ ShutdownHooksEnabled() bool }); ok && !hooks.ShutdownHooksEnabled() {
		context.AfterFunc(applicationCtx, server.closeWithApplication)
	}
}

// compile resolves the plan's providers, validates every controller's
// resources and returns the route table under the plan's prefix, with one
// pipeline per endpoint: the global middlewares, guards and interceptors
// joined with what the resource and the endpoint list.
func (server *Server) compile(plan *plan, values gioc.Injections) (*fiberext.Controller, error) {
	middlewares := resolveAll[IMiddleware](plan.middlewares, values)
	guards := resolveAll[IGuard](plan.guards, values)
	interceptors := resolveAll[IInterceptor](plan.interceptors, values)

	// mounted is one route of a pipeline, mounted once all are compiled.
	type mounted struct {
		method  string
		pattern pattern
		handler fiberext.Handler
	}
	var routes []mounted
	// claims maps a method and a pattern key, which ignores parameter names
	// and constraints, to the route that claimed it: two such routes are
	// equally specific, so neither can match first. owners maps each route
	// to its controller.
	claims := map[Route]Route{}
	owners := map[Route]gioc.Token{}
	// gets lists the claims of the GET routes, in the order they were made.
	var gets []Route
	var failure error
	for _, token := range plan.controllers {
		resources := slices.Clone(gioc.MustResolve[IController](token, values).Resources())
		if len(resources) == 0 {
			failure = errors.Join(failure, fmt.Errorf("%w: controller %q has no resource", ErrRoute, token))
		}
		for index, resource := range resources {
			if resource == nil {
				failure = errors.Join(failure, fmt.Errorf("%w: controller %q returned a nil resource", ErrRoute, token))
				continue
			}
			if slices.Index(resources, resource) != index {
				failure = errors.Join(failure, fmt.Errorf("%w: controller %q returned resource %q twice", ErrRoute, token, resource.path))
				continue
			}
			compiled, err := validateResource(token, resource)
			if err != nil {
				failure = errors.Join(failure, err)
				continue
			}
			for _, operation := range resource.operations {
				// What the resource lists wraps what the operation lists, except
				// for the filters, where the narrower answers first.
				pipeline := &pipeline{
					server:       server,
					resource:     resource,
					operation:    operation,
					route:        joinPath(plan.prefix, resource.path),
					wildcard:     compiled.wildcard,
					handler:      operation.handler,
					middlewares:  slices.Concat(middlewares, resource.middlewares, operation.middlewares),
					guards:       slices.Concat(guards, resource.guards, operation.guards),
					interceptors: slices.Concat(interceptors, resource.interceptors, operation.interceptors),
					filters:      slices.Concat(operation.filters, resource.filters),
				}
				route := Route{Method: operation.method, Path: pipeline.route}
				claim := Route{Method: operation.method, Path: joinPath(plan.prefix, compiled.key)}
				if previous, ok := claims[claim]; ok {
					failure = errors.Join(failure, fmt.Errorf("%w: %s %s of %q matches the requests of %s %s of %q",
						ErrRoute, operation.method, route.Path, token, previous.Method, previous.Path, owners[previous]))
					continue
				}
				claims[claim], owners[route] = route, token
				if operation.method == http.MethodGet {
					gets = append(gets, claim)
				}
				routes = append(routes, mounted{method: operation.method, pattern: compiled, handler: pipeline.handle})
			}
		}
	}
	// fiber adds a HEAD route for each GET route, and skips it only for a
	// HEAD route of the very same path. Any other HEAD route that matches
	// the same requests would be shadowed by it or shadow it.
	for _, claim := range gets {
		get := claims[claim]
		head := Route{Method: http.MethodHead, Path: claim.Path}
		if previous, ok := claims[head]; ok && previous.Path != get.Path {
			failure = errors.Join(failure, fmt.Errorf("%w: %s %s of %q matches the requests of the HEAD route fiber adds for %s %s of %q; give it the path %s",
				ErrRoute, previous.Method, previous.Path, owners[previous], get.Method, get.Path, owners[get], get.Path))
		}
	}
	if failure != nil {
		return nil, failure
	}
	// fiber matches routes in the order they are added: the more specific
	// first, so that /users/me wins over /users/{id} whatever the order of the
	// controllers.
	slices.SortStableFunc(routes, func(left, right mounted) int {
		return slices.Compare(left.pattern.ranks, right.pattern.ranks)
	})
	table := fiberext.NewController(plan.prefix)
	for _, route := range routes {
		table.AddNewResource(route.method, route.pattern.fiber, route.handler)
	}
	server.routes = slices.Collect(maps.Keys(owners))
	// fiber answers HEAD for each GET route without a HEAD endpoint of its
	// own, through the GET pipeline.
	for route := range owners {
		head := Route{Method: http.MethodHead, Path: route.Path}
		if _, declared := owners[head]; route.Method == http.MethodGet && !declared {
			server.routes = append(server.routes, head)
		}
	}
	slices.SortFunc(server.routes, func(left, right Route) int {
		return cmp.Or(cmp.Compare(left.Path, right.Path), cmp.Compare(left.Method, right.Method))
	})
	return table, nil
}

// validateResource checks the endpoints of the resource of token and
// compiles its path. It reports a problem of the resource or of an endpoint
// as an error of the resource, so that it is found by its path and method.
func validateResource(token gioc.Token, resource *Resource) (pattern, error) {
	compiled, failure := compilePattern(resource.path)
	if failure != nil {
		failure = fmt.Errorf("%w: controller %q: %w", ErrRoute, token, failure)
	}
	problem := func(format string, arguments ...any) {
		failure = errors.Join(failure, fmt.Errorf("%w: controller %q: resource %q %s", ErrRoute, token, resource.path, fmt.Sprintf(format, arguments...)))
	}
	if len(resource.operations) == 0 {
		problem("has no endpoint")
	}
	failure = errors.Join(failure, checkEnhancers(token, resource.path, "", resource.middlewares, resource.guards, resource.interceptors, resource.filters))
	var served []string
	for _, operation := range resource.operations {
		switch {
		case operation == nil:
			problem("has a nil endpoint")
			continue
		case !slices.Contains(methods, operation.method):
			problem("has an endpoint of the unknown method %q", operation.method)
		case slices.Contains(served, operation.method):
			problem("has two %s endpoints", operation.method)
		}
		served = append(served, operation.method)
		if react.IsNil(operation.handler) {
			problem("has a %s endpoint without a handler", operation.method)
		}
		failure = errors.Join(failure, checkEnhancers(token, resource.path, operation.method, operation.middlewares, operation.guards, operation.interceptors, operation.filters))
	}
	return compiled, failure
}

// checkEnhancers refuses a nil enhancer, which would panic on every request,
// of the resource at path or, with method, of its endpoint.
func checkEnhancers(token gioc.Token, path, method string, middlewares []IMiddleware, guards []IGuard, interceptors []IInterceptor, filters []IExceptionFilter) error {
	var failure error
	owner := "itself"
	if method != "" {
		owner = method + " endpoint"
	}
	for _, enhancers := range []struct {
		kind   string
		hasNil bool
	}{
		{"middleware", hasNil(middlewares)},
		{"guard", hasNil(guards)},
		{"interceptor", hasNil(interceptors)},
		{"filter", hasNil(filters)},
	} {
		if enhancers.hasNil {
			failure = errors.Join(failure, fmt.Errorf("%w: controller %q: resource %q %s lists a nil %s", ErrRoute, token, path, owner, enhancers.kind))
		}
	}
	return failure
}

// hasNil reports whether values holds a nil, typed nils included.
func hasNil[T any](values []T) bool {
	return slices.ContainsFunc(values, func(value T) bool { return react.IsNil(value) })
}

// joinPath is path under prefix; the root path is the prefix itself.
func joinPath(prefix, path string) string {
	if path == "/" && prefix != "" {
		return prefix
	}
	return prefix + path
}

// resolveAll resolves tokens in order.
func resolveAll[T any](tokens []gioc.Token, values gioc.Injections) []T {
	resolved := make([]T, len(tokens))
	for index, token := range tokens {
		resolved[index] = gioc.MustResolve[T](token, values)
	}
	return resolved
}
