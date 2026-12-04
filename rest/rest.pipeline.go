package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/react"
	"github.com/valyala/fasthttp"
)

// pipeline is the request lifecycle of one endpoint: middlewares, guards,
// interceptors and the handler, then the exception filters on failure.
// Middlewares and interceptors list the global ones first, then the
// resource's, then the endpoint's; guards the resource's then the endpoint's;
// filters the endpoint's then the resource's.
type pipeline struct {
	server       *Server
	resource     *Resource
	route        string
	wildcard     string
	handler      IRequestHandler
	middlewares  []IMiddleware
	guards       []IGuard
	interceptors []IInterceptor
	filters      []IExceptionFilter
}

// handle is the fiber handler of the pipeline. Requests see the context the
// handlers before it left (the server's, with the request ID when RequestId
// is mounted), which ends when a stop gives up on the drain, bounded by the
// request timeout. With a timeout, the context of a request that answers with
// a streamed body ends at the deadline, not when handle returns, since fiber
// reads the stream later.
func (pipeline *pipeline) handle(native fiberext.Context) error {
	server := pipeline.server
	native.Locals(routeKey{}, pipeline.route)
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
	// A panic's answer keeps what the handlers set (restart).
	mounted := &fasthttp.ResponseHeader{}
	native.Response().Header.CopyTo(mounted)
	native.Locals(mountedKey{}, mounted)
	request := &nativeRequest{native: native, resource: pipeline.resource, route: pipeline.route, wildcard: pipeline.wildcard}
	response, err := pipeline.run(ctx, request)
	if err != nil {
		response = pipeline.server.catch(ctx, request, pipeline.filters, err)
	}
	return write(native, response)
}

// run runs the stages in order; a panic in any of them restarts the
// response and is an ErrPanic error, for the exception filters.
func (pipeline *pipeline) run(ctx context.Context, request *nativeRequest) (response IResponse, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			restart(request.native)
			response, err = nil, fmt.Errorf("%w: %v", ErrPanic, recovered)
		}
	}()
	return pipeline.stage(request, 0)(ctx)
}

// stage is the Next that runs stage index: the middlewares, then all guards
// as one stage, then the interceptors, then the handler.
func (pipeline *pipeline) stage(request IRequest, index int) Next {
	return func(ctx context.Context) (IResponse, error) {
		middlewares, interceptors := len(pipeline.middlewares), len(pipeline.interceptors)
		switch {
		case index < middlewares:
			return pipeline.middlewares[index].Use(ctx, request, pipeline.stage(request, index+1))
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
			return pipeline.stage(request, index+1)(ctx)
		case index <= middlewares+interceptors:
			return pipeline.interceptors[index-middlewares-1].Intercept(ctx, request, pipeline.stage(request, index+1))
		default:
			return pipeline.handler.HandleRequest(ctx, request)
		}
	}
}

// catch is the answer to err: the first filter's non-nil response, else the
// default one. The default answer logs an error it answers with a 5xx, unless
// it is an *Exception without a cause, which has nothing more to tell.
func (server *Server) catch(ctx context.Context, request IRequest, filters []IExceptionFilter, err error) IResponse {
	for _, filter := range filters {
		if response := server.filter(ctx, request, filter, err); !react.IsNil(response) {
			return response
		}
	}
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
func (server *Server) logFailure(request IRequest, err error) {
	// The route pattern, not the path: a path may carry identifiers or keys.
	server.logger.Error("REST request %s %s failed%s: %s", request.Method(), request.Route(), requestIdSuffix(request.RequestId()), err)
}

// filter is filter.Catch; a panic is logged and answers nil, leaving err to
// the next filter.
func (server *Server) filter(ctx context.Context, request IRequest, filter IExceptionFilter, err error) (response IResponse) {
	defer func() {
		if recovered := recover(); recovered != nil {
			server.logger.Error("REST exception filter panicked on %s %s%s: %v", request.Method(), request.Route(), requestIdSuffix(request.RequestId()), recovered)
			response = nil
		}
	}()
	return filter.Catch(ctx, request, err)
}
