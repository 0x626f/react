package rest

import (
	"context"
	"net/http"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/gioc"
)

// The HTTP methods an endpoint may serve; the values of net/http's.
const (
	MethodGet     = http.MethodGet
	MethodHead    = http.MethodHead
	MethodPost    = http.MethodPost
	MethodPut     = http.MethodPut
	MethodPatch   = http.MethodPatch
	MethodDelete  = http.MethodDelete
	MethodOptions = http.MethodOptions
	MethodConnect = http.MethodConnect
	MethodTrace   = http.MethodTrace
)

const (
	// ConfigToken resolves the server's *Config. The application provides it
	// (ProvideConfig); a nil config fails composition.
	ConfigToken gioc.Token = "RestConfig"
	// ServerToken resolves the listening *Server. The module exports it.
	ServerToken gioc.Token = "RestServer"
)

// IController groups the resources of a feature and is where their handlers
// get their services: the constructor of the controller injects them and
// builds the resources around its methods.
//
// The server calls Resources once, while it is constructed; don't change the
// resources afterwards.
type IController interface {
	// Resources are the paths of the controller, each with its endpoints
	// (method and handler), values, middlewares, guards, interceptors and
	// exception filters.
	Resources() []*Resource
}

// IRequestHandler serves the requests of one endpoint, a method of a
// resource. It runs concurrently for concurrent requests.
type IRequestHandler interface {
	// HandleRequest serves one request. A nil response with a nil error means
	// the handler wrote the response itself through request.Native().
	HandleRequest(ctx context.Context, request IRequest) (IResponse, error)
}

// IRequest is one HTTP request as the pipeline sees it. It is valid only
// until the pipeline returns: don't keep it, or the native context, after
// that. Strings it returns are copies and may be kept.
type IRequest interface {
	// RequestId is the request's ID from the RequestId handler; empty when
	// the module does not mount it.
	RequestId() string
	// Method is the request's HTTP method.
	Method() string
	// Path is the request's path, without the query.
	Path() string
	// Route is the matched path pattern with the module's prefix, in the
	// resource's syntax, such as "/api/users/{id}/preferences"; empty when no
	// route matched.
	Route() string
	// Resource is the matched resource, the pointer the controller's
	// Resources returned, for the values a guard reads; nil when no route
	// matched (a fiber-level error).
	Resource() *Resource
	// Operation is the matched endpoint of the resource, for the values a
	// guard reads; nil when no route matched. fiber answers a HEAD request
	// without a HEAD endpoint through the GET endpoint.
	Operation() *Operation
	// Param is the path parameter name ({name}, or {*name} for the rest of the
	// path), empty when absent.
	Param(name string) string
	// Query is the query argument name, empty when absent.
	Query(name string) string
	// Header is the request header name, empty when absent.
	Header(name string) string
	// Body is a copy of the request body.
	Body() []byte
	// Value is the request-scoped value stored under key, nil when none.
	Value(key any) any
	// SetValue stores value under key for the rest of the pipeline, as a
	// guard does with the authenticated principal.
	SetValue(key, value any)
	// Native is the underlying fiber context, for what IRequest does not
	// cover (streaming, files, cookies).
	Native() fiberext.Context
}

// IResponse is what a controller, an interceptor or a filter answers with.
// The server writes it: a nil Body writes no body, []byte is written as is, a
// string as text/plain unless the header sets Content-Type, and anything else
// as JSON. A zero Status writes 200. A header replaces what a handler set
// under its name, and each further value is a line of its own; Vary adds its
// fields to the handlers' instead, so that CORS's Origin stays.
type IResponse interface {
	Status() int
	Header() http.Header
	Body() any
}

// Next continues the pipeline: the next middleware, guard, interceptor or the
// handler. Call it at most once, with the ctx it should see.
type Next func(ctx context.Context) (IResponse, error)

// IMiddleware runs first, before the guards: the global ones (RegisterOptions),
// then the resource's (Resource.WithMiddlewares), then the endpoint's
// (Operation.WithMiddlewares). It may set request values, answer without
// calling next, or change what next returns.
type IMiddleware interface {
	Use(ctx context.Context, request IRequest, next Next) (IResponse, error)
}

// IGuard decides whether the handler runs. The module lists global guards
// (RegisterOptions.WithGuards), and a resource and an endpoint their own
// (Resource.WithGuards, Operation.WithGuards); the global ones run first,
// then the resource's, then the endpoint's, after the middlewares and before
// the interceptors. They can read the values of the resource and of the
// endpoint (the roles a route needs, or a mark that it is public, which a
// global authentication guard lets through). False rejects the request with
// 403 Forbidden; an error goes to the exception filters, so a guard answers
// 401 by returning Unauthorized.
type IGuard interface {
	CanActivate(ctx context.Context, request IRequest) (bool, error)
}

// IInterceptor wraps the handler, after the guards: the global ones
// (RegisterOptions) around the resource's (Resource.WithInterceptors) around
// the endpoint's (Operation.WithInterceptors). It can act before and after
// next, map its response or error, or answer without calling next (a cache).
type IInterceptor interface {
	Intercept(ctx context.Context, request IRequest, next Next) (IResponse, error)
}

// IExceptionFilter turns an error into a response. An endpoint and its
// resource list filters (Operation.WithFilters, Resource.WithFilters); the
// endpoint's run first, then the resource's, each in the order listed, and
// the first non-nil response is written. A filter returns nil to leave the error to the
// next one. When none answers, an *Exception is written with its status and
// any other error as 500 Internal Server Error, logged.
type IExceptionFilter interface {
	Catch(ctx context.Context, request IRequest, err error) IResponse
}

// IPipe transforms or validates a bound value of type T (see Body, Query and
// Params). A pipe rejects the client's input with an *Exception, such as
// BadRequest. Any other error is the server's failure, as a pipe may do I/O:
// it goes through the exception filters like a controller's error, and by
// default answers 500 with a generic message and is logged, so its text never
// reaches the client.
type IPipe[T any] interface {
	Transform(ctx context.Context, value T) (T, error)
}

// IValidator is a bound value that validates itself. Body, Query and Params
// call Validate after the pipes when T or *T implements it; an error that is
// not an *Exception rejects the request with 400 Bad Request and its message.
type IValidator interface {
	Validate() error
}

// HandlerFunc is a function used as an IRequestHandler: any function with
// this signature, such as a method value, is accepted by Endpoint.
type HandlerFunc func(ctx context.Context, request IRequest) (IResponse, error)

// HandleRequest calls function.
func (function HandlerFunc) HandleRequest(ctx context.Context, request IRequest) (IResponse, error) {
	return function(ctx, request)
}

// MiddlewareFunc is a function used as an IMiddleware.
type MiddlewareFunc func(ctx context.Context, request IRequest, next Next) (IResponse, error)

// Use calls function.
func (function MiddlewareFunc) Use(ctx context.Context, request IRequest, next Next) (IResponse, error) {
	return function(ctx, request, next)
}

// GuardFunc is a function used as an IGuard.
type GuardFunc func(ctx context.Context, request IRequest) (bool, error)

// CanActivate calls function.
func (function GuardFunc) CanActivate(ctx context.Context, request IRequest) (bool, error) {
	return function(ctx, request)
}

// InterceptorFunc is a function used as an IInterceptor.
type InterceptorFunc func(ctx context.Context, request IRequest, next Next) (IResponse, error)

// Intercept calls function.
func (function InterceptorFunc) Intercept(ctx context.Context, request IRequest, next Next) (IResponse, error) {
	return function(ctx, request, next)
}

// FilterFunc is a function used as an IExceptionFilter.
type FilterFunc func(ctx context.Context, request IRequest, err error) IResponse

// Catch calls function.
func (function FilterFunc) Catch(ctx context.Context, request IRequest, err error) IResponse {
	return function(ctx, request, err)
}

// PipeFunc is a function used as an IPipe.
type PipeFunc[T any] func(ctx context.Context, value T) (T, error)

// Transform calls function.
func (function PipeFunc[T]) Transform(ctx context.Context, value T) (T, error) {
	return function(ctx, value)
}
