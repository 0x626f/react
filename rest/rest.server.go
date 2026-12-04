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

// Server is the HTTP server of the module (ServerToken). It is built and
// listening once the container has constructed it, and it implements
// react.IHealthChecker. It stops once, by Drain (which the module calls
// before the application closes its resources), Shutdown or Close.
type Server struct {
	app      *fiber.App
	listener net.Listener
	logger   react.ILogger
	routes   []Route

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
	requestTimeout  time.Duration

	// handlers counts the running requests, streams those of them whose
	// streamed body fasthttp still writes; stopping refuses new ones.
	handlers handlers
	streams  streams
	stopping atomic.Bool
	stopOnce sync.Once
	stopped  stopResult
}

var _ react.IHealthChecker = (*Server)(nil)

// Address is the address the server listens on; with Config.Port 0 it holds
// the port the system chose.
func (server *Server) Address() net.Addr { return server.listener.Addr() }

// Routes are the routes the server serves, sorted by path, then method,
// with the HEAD route fiber adds for each GET route that has no HEAD
// endpoint of its own.
func (server *Server) Routes() []Route { return slices.Clone(server.routes) }

// Probe is nil while the server serves, and an ErrServer error once it
// stops, or stopped by a failure.
func (server *Server) Probe(context.Context) error {
	if server.stopping.Load() {
		return fmt.Errorf("%w: server is shutting down", ErrServer)
	}
	select {
	case <-server.served:
		return fmt.Errorf("%w: %w", ErrServer, cmp.Or(server.serveErr, errors.New("server shut down")))
	default:
		return nil
	}
}

// serve runs the server on its listener until Shutdown; a failure before
// Shutdown is logged and kept for Probe.
func (server *Server) serve() {
	defer close(server.served)
	err := server.app.Listener(server.listener, fiber.ListenConfig{DisableStartupMessage: true})
	if err != nil && server.ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
		server.serveErr = err
		server.logger.Error("REST server stopped serving: %s", err)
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
func (server *Server) enter(native fiberext.Context) (err error) {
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
func (server *Server) recordAccess(native fiberext.Context) {
	for _, record := range server.accessLogs {
		record(native, native.RequestCtx().Time())
	}
}

// handleError is fiber's error handler: a request no route matched, a body
// over the limit or a failed write. It gets the default answer: no
// controller, so no filter, applies.
func (server *Server) handleError(native fiberext.Context, err error) error {
	if fiberError, ok := errors.AsType[*fiber.Error](err); ok {
		err = NewException(fiberError.Code, fiberError.Message).WithCause(err)
	}
	return write(native, server.catch(native.Context(), &nativeRequest{native: native, route: routeOf(native)}, nil, err))
}

// newServer builds, mounts and starts the server of plan from the resolved
// injections. Every failure is returned before the server listens, except a
// bind failure, which closes nothing because nothing is open yet.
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
		served:          make(chan struct{}),
		shutdownTimeout: config.Shutdown(),
		abortTimeout:    config.Abort(),
		requestTimeout:  config.RequestTimeout.Value(),
	}
	// Requests must outlive the application context, which ends before the
	// shutdown hooks drain them; the server ends their context itself.
	server.ctx, server.abort = context.WithCancel(context.WithoutCancel(application.ResolveContext(values)))

	table, err := server.compile(plan, values)
	if err != nil {
		server.abort()
		return nil, err
	}
	server.app = fiber.New(config.fiber(server.handleError).Config)
	// fiber keeps a ConnState callback set before it serves.
	server.app.Server().ConnState = server.connState
	server.app.Use(server.enter)
	for _, handler := range plan.handlers {
		server.app.Use(handler.mount(server))
	}
	group := server.app.Group(table.Path)
	for _, resource := range table.Resources {
		group.Add([]string{resource.Method}, resource.Path, resource.Handler)
	}

	if server.listener, err = config.listen(); err != nil {
		server.abort()
		return nil, fmt.Errorf("%w: listen on %s: %w", ErrServer, config.Address(), err)
	}
	go server.serve()
	// The drain runs before the application closes the resources requests
	// use; the close is the backstop, so that the server never outlives
	// them.
	lifecycle.AddPreShutdownHook(server.drainWithApplication)
	lifecycle.AddHook(server.closeWithApplication)
	server.endWithApplication(application.ResolveContext(values), lifecycle)
	return server, nil
}

// drainWithApplication drains the server before the application closes its
// resources, and logs a failure to drain. After an earlier stop (Drain,
// Shutdown or Close) it does nothing more: that stop reported its outcome.
func (server *Server) drainWithApplication() {
	if server.stopping.Load() {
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
	stopped := server.stopping.Load()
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
