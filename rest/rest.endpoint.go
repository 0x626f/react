package rest

// Operation is one endpoint of a resource: an HTTP method, the handler that
// serves it and what applies to it alone. Create it with Endpoint, or Get,
// Post, Put, Patch and Delete, configure it with the With methods (each
// returns the operation for chaining) and add it with Resource.WithEndpoint.
// What the resource lists applies to all of its endpoints, around what the
// operation lists.
//
// Once added to a resource a controller returned, an operation must not
// change: the server copies it when it mounts it.
type Operation struct {
	method       string
	handler      IRequestHandler
	middlewares  []IMiddleware
	guards       []IGuard
	interceptors []IInterceptor
	filters      []IExceptionFilter
}

// Endpoint returns the operation that serves method with handler. Any
// function of the handler's signature is accepted, a method value such as
// service.getUsers among them; a type that implements IRequestHandler passes
// its HandleRequest method. Composition fails (ErrRoute) for an unknown method
// and a nil handler.
func Endpoint(method string, handler HandlerFunc) *Operation {
	return &Operation{method: method, handler: handler}
}

// Get returns the operation that serves GET with handler.
func Get(handler HandlerFunc) *Operation { return Endpoint(MethodGet, handler) }

// Post returns the operation that serves POST with handler.
func Post(handler HandlerFunc) *Operation { return Endpoint(MethodPost, handler) }

// Put returns the operation that serves PUT with handler.
func Put(handler HandlerFunc) *Operation { return Endpoint(MethodPut, handler) }

// Patch returns the operation that serves PATCH with handler.
func Patch(handler HandlerFunc) *Operation { return Endpoint(MethodPatch, handler) }

// Delete returns the operation that serves DELETE with handler.
func Delete(handler HandlerFunc) *Operation { return Endpoint(MethodDelete, handler) }

// WithMiddlewares appends middlewares that run for this endpoint only, after
// the global and the resource's middlewares, in the order given.
func (operation *Operation) WithMiddlewares(middlewares ...IMiddleware) *Operation {
	operation.middlewares = append(operation.middlewares, middlewares...)
	return operation
}

// WithGuards appends guards that run for this endpoint only, after the
// resource's guards, in the order given; every one must allow the request.
func (operation *Operation) WithGuards(guards ...IGuard) *Operation {
	operation.guards = append(operation.guards, guards...)
	return operation
}

// WithInterceptors appends interceptors that wrap the handler of this endpoint
// only, inside the global and the resource's interceptors: the first is the
// outermost.
func (operation *Operation) WithInterceptors(interceptors ...IInterceptor) *Operation {
	operation.interceptors = append(operation.interceptors, interceptors...)
	return operation
}

// WithFilters appends exception filters for this endpoint only. They run in
// the order given, before the resource's filters and the default answer.
func (operation *Operation) WithFilters(filters ...IExceptionFilter) *Operation {
	operation.filters = append(operation.filters, filters...)
	return operation
}

// Method is the HTTP method the operation serves.
func (operation *Operation) Method() string { return operation.method }
