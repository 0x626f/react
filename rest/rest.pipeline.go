package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"sync"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/react"
	"github.com/valyala/fasthttp"
)

// pipeline is the request lifecycle of one endpoint: middlewares, guards,
// interceptors and the handler, then the exception filters on failure.
// Middlewares and interceptors list the global ones first, then the
// resource's, then the endpoint's; guards likewise; filters the endpoint's
// then the resource's.
type pipeline struct {
	server       *Server
	resource     *Resource
	operation    *Operation
	route        string
	wildcard     string
	handler      IRequestHandler
	middlewares  []IMiddleware
	guards       []IGuard
	interceptors []IInterceptor
	filters      []IExceptionFilter

	// exchanges pools the state of the pipeline's requests.
	exchanges sync.Pool
}

// exchangeKey is the fiber local holding the exchange of a request, once its
// pipeline started.
type exchangeKey struct{}

// exchange is the state of one request in a pipeline. It is pooled per
// pipeline, so that a request allocates neither its IRequest, the copy of
// the response header a panic restores, nor the Next of each stage. The
// server releases it when the request no longer counts (Server.leave): after
// enter returned, or once a streamed body is written.
type exchange struct {
	pipeline *pipeline
	request  nativeRequest
	// mounted is the response header as the handlers left it when the
	// pipeline started, for restart.
	mounted fasthttp.ResponseHeader
	// stages are the Next of each stage, bound to this exchange once: the
	// middlewares, then all guards as one stage, then the interceptors, then
	// the handler.
	stages []Next
}

// acquire returns an exchange of the pipeline for native.
func (pipeline *pipeline) acquire(native fiberext.Context) *exchange {
	exchange, ok := pipeline.exchanges.Get().(*exchange)
	if !ok {
		exchange = pipeline.newExchange()
	}
	exchange.request = nativeRequest{
		native:    native,
		resource:  pipeline.resource,
		operation: pipeline.operation,
		route:     pipeline.route,
		wildcard:  pipeline.wildcard,
	}
	native.Response().Header.CopyTo(&exchange.mounted)
	native.Locals(exchangeKey{}, exchange)
	return exchange
}

// newExchange builds an exchange of the pipeline with its stages bound.
func (pipeline *pipeline) newExchange() *exchange {
	exchange := &exchange{pipeline: pipeline}
	exchange.stages = make([]Next, len(pipeline.middlewares)+len(pipeline.interceptors)+2)
	for index := range exchange.stages {
		exchange.stages[index] = func(ctx context.Context) (IResponse, error) { return exchange.stage(ctx, index) }
	}
	return exchange
}

// release returns the exchange to its pipeline's pool, keeping nothing of
// its request.
func (exchange *exchange) release() {
	exchange.request = nativeRequest{}
	exchange.mounted.Reset()
	exchange.pipeline.exchanges.Put(exchange)
}

// exchangeOf is the exchange of the request native carries; nil before a
// pipeline started.
func exchangeOf(native fiberext.Context) *exchange {
	exchange, _ := native.Locals(exchangeKey{}).(*exchange)
	return exchange
}

// routeOf is the route pattern of the pipeline the request native carries
// ran; empty when no route matched.
func routeOf(native fiberext.Context) string {
	if exchange := exchangeOf(native); exchange != nil {
		return exchange.pipeline.route
	}
	return ""
}

// handle is the fiber handler of the pipeline. Requests see the context the
// handlers before it left (the server's, with the request ID when RequestId
// is mounted), which ends when a stop gives up on the drain, bounded by the
// request timeout. With a timeout, the context of a request that answers with
// a streamed body ends at the deadline, not when handle returns, since fiber
// reads the stream later.
func (pipeline *pipeline) handle(native fiberext.Context) error {
	server := pipeline.server
	ctx := native.Context()
	if server.requestTimeout > 0 {
		previous := ctx
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, server.requestTimeout)
		defer func() {
			if !native.Response().IsBodyStream() {
				cancel()
			}
		}()
		// Code that reads request.Native().Context() is bounded too, until
		// handle returns: the handlers before it, which run on after Next,
		// see the context they left, not one that ended with the pipeline.
		native.SetContext(ctx)
		defer native.SetContext(previous)
	}
	exchange := pipeline.acquire(native)
	response, err := exchange.run(ctx)
	if err != nil {
		response = server.catch(ctx, &exchange.request, pipeline.filters, err)
	}
	return write(native, response)
}

// run runs the stages in order; a panic in any of them restarts the
// response and is a *PanicError, for the exception filters.
func (exchange *exchange) run(ctx context.Context) (response IResponse, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicked := newPanicError(recovered)
			restart(exchange.request.native)
			response, err = nil, panicked
		}
	}()
	return exchange.stage(ctx, 0)
}

// stage runs stage index of the pipeline, passing the next one as Next.
func (exchange *exchange) stage(ctx context.Context, index int) (IResponse, error) {
	pipeline := exchange.pipeline
	request := &exchange.request
	middlewares, interceptors := len(pipeline.middlewares), len(pipeline.interceptors)
	switch {
	case index < middlewares:
		return pipeline.middlewares[index].Use(ctx, request, exchange.stages[index+1])
	case index == middlewares:
		for _, guard := range pipeline.guards {
			allowed, err := guard.CanActivate(ctx, request)
			if err != nil {
				return nil, err
			}
			if !allowed {
				return nil, Forbidden("")
			}
		}
		return exchange.stage(ctx, index+1)
	case index <= middlewares+interceptors:
		return pipeline.interceptors[index-middlewares-1].Intercept(ctx, request, exchange.stages[index+1])
	default:
		return pipeline.handler.HandleRequest(ctx, request)
	}
}

// PanicError is a recovered panic, which wraps ErrPanic. Its text holds the
// panic's value only, so that an exception filter that answers with it
// cannot reveal the stack; the default answer logs Stack beside it and
// answers 500 without either.
type PanicError struct {
	// Value is the value the code panicked with.
	Value any
	// Stack is the stack of the panicking goroutine, as debug.Stack formats
	// it.
	Stack []byte
}

// newPanicError captures recovered with the stack of the goroutine that
// panicked; call it in the deferred function that recovered.
func newPanicError(recovered any) *PanicError {
	return &PanicError{Value: recovered, Stack: debug.Stack()}
}

func (err *PanicError) Error() string { return fmt.Sprintf("%s: %v", ErrPanic, err.Value) }

// Unwrap is ErrPanic.
func (err *PanicError) Unwrap() error { return ErrPanic }

// catch is the answer to err: the first filter's non-nil response, else the
// default one. The default answer logs an error it answers with a 5xx, unless
// it is an *Exception without a cause, which has nothing more to tell. A
// DefaultAnswer, when set, renders it instead, after that logging.
func (server *Server) catch(ctx context.Context, request IRequest, filters []IExceptionFilter, err error) IResponse {
	for _, filter := range filters {
		if response := server.filter(ctx, request, filter, err); !react.IsNil(response) {
			return response
		}
	}
	builtin := server.builtin(ctx, request, err)
	if server.answer != nil {
		if response := server.render(ctx, request, err); !react.IsNil(response) {
			return response
		}
	}
	return builtin
}

// render is the DefaultAnswer's response; a panic in it is logged with its
// stack and answers nil, leaving the built-in answer.
func (server *Server) render(ctx context.Context, request IRequest, err error) (response IResponse) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicked := newPanicError(recovered)
			server.logger.Error("REST default answer panicked on %s %s%s: %v\n%s", request.Method(), request.Route(), requestIdSuffix(request.RequestId()), recovered, panicked.Stack)
			response = nil
		}
	}()
	return server.answer(ctx, request, err)
}

// builtin is the answer the server gives when no filter and no DefaultAnswer
// does, and it logs the failures.
func (server *Server) builtin(ctx context.Context, request IRequest, err error) IResponse {
	// A nil *Exception has no answer to give: it is an unknown error.
	if exception, ok := errors.AsType[*Exception](err); ok && exception != nil {
		if exception.Status() >= http.StatusInternalServerError && exception.Unwrap() != nil {
			server.logFailure(request, err)
		}
		return exception.Response()
	}
	// A request whose own context ended: the request timeout, or a stop that
	// gave up on the drain. Not a failure of the server.
	if ctx.Err() != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return NewException(http.StatusServiceUnavailable, "Request timed out").Response()
		}
		return NewException(http.StatusServiceUnavailable, "Server is shutting down").Response()
	}
	server.logFailure(request, err)
	return InternalServerError("").Response()
}

// logFailure logs err, which failed request, with its route pattern and
// request ID.
// A panic's stack follows on the next lines.
func (server *Server) logFailure(request IRequest, err error) {
	// The route pattern, not the path: a path may carry identifiers or keys.
	if panicked, ok := errors.AsType[*PanicError](err); ok {
		server.logger.Error("REST request %s %s failed%s: %s\n%s", request.Method(), request.Route(), requestIdSuffix(request.RequestId()), err, panicked.Stack)
		return
	}
	server.logger.Error("REST request %s %s failed%s: %s", request.Method(), request.Route(), requestIdSuffix(request.RequestId()), err)
}

// filter is filter.Catch; a panic is logged with its stack and answers nil,
// leaving err to the next filter.
func (server *Server) filter(ctx context.Context, request IRequest, filter IExceptionFilter, err error) (response IResponse) {
	defer func() {
		if recovered := recover(); recovered != nil {
			server.logger.Error("REST exception filter panicked on %s %s%s: %v\n%s", request.Method(), request.Route(), requestIdSuffix(request.RequestId()), recovered, debug.Stack())
			response = nil
		}
	}()
	return filter.Catch(ctx, request, err)
}
