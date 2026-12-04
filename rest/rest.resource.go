package rest

// Resource is where a controller is mounted and what applies to it: the
// explicit, reflection-free counterpart of NestJS's @Controller, @UseGuards,
// @UseInterceptors, @UseFilters and @SetMetadata decorators, and of
// MiddlewareConsumer.forRoutes. A resource holds a path and its endpoints, one
// Operation per method with its handler; what the resource lists applies to
// all of them, and each operation may add its own. Exception filters apply
// only through a resource or an operation; middlewares, guards and
// interceptors may also be global (RegisterOptions).
//
// Create it with NewResource and configure it with the With methods; each
// returns the resource for chaining. Once a controller's Resources returned
// it, a resource must not change: the server copies its endpoints and
// enhancers when it mounts it, and requests read its values concurrently.
type Resource struct {
	path         string
	operations   []*Operation
	middlewares  []IMiddleware
	guards       []IGuard
	interceptors []IInterceptor
	filters      []IExceptionFilter
	values       map[any]any
}

// NewResource returns the resource at path, without endpoints; add them with
// WithEndpoint, at least one. The server mounts it under the module's prefix.
//
// path starts with a slash, and each segment is literal text or one
// parameter, as in NestJS and OpenAPI:
//
//	/users/{id}/preferences   {id} is one segment: request.Param("id")
//	/users/{id:int}           the segment must match the constraint; any of
//	                          fiber's: int, bool, float, alpha, guid, minLen(n),
//	                          maxLen(n), len(n), betweenLen(a,b), min(n),
//	                          max(n), range(a,b), datetime(layout), regex(expr),
//	                          several joined with ";"
//	/reports/{year?}          an optional last segment
//	/files/{*path}            the rest of the path, slashes included (the last
//	                          segment only)
//
// A request that matches no constraint answers 404. Literal text matches in
// any case. Composition fails (ErrRoute) for a malformed path, constraint
// arguments fiber cannot use (min without an integer, a regex that does not
// compile), no endpoint, an endpoint with an unknown or repeated method or a
// nil handler, or a nil middleware, guard, interceptor or filter.
func NewResource(path string) *Resource {
	return &Resource{path: path, values: map[any]any{}}
}

// WithEndpoint adds the endpoint operation describes: its method, handler and
// what applies to it alone.
func (resource *Resource) WithEndpoint(operation *Operation) *Resource {
	resource.operations = append(resource.operations, operation)
	return resource
}

// WithMiddlewares appends middlewares that run for every endpoint of the
// resource, after the module's global middlewares and before the guards, in the
// order given.
func (resource *Resource) WithMiddlewares(middlewares ...IMiddleware) *Resource {
	resource.middlewares = append(resource.middlewares, middlewares...)
	return resource
}

// WithGuards appends guards that run for every endpoint of the resource,
// after the middlewares and the module's global guards, in the order given;
// every one must allow the request.
func (resource *Resource) WithGuards(guards ...IGuard) *Resource {
	resource.guards = append(resource.guards, guards...)
	return resource
}

// WithInterceptors appends interceptors that wrap every endpoint of the
// resource, inside the module's global interceptors, in the order given: the
// first is the outermost.
func (resource *Resource) WithInterceptors(interceptors ...IInterceptor) *Resource {
	resource.interceptors = append(resource.interceptors, interceptors...)
	return resource
}

// WithFilters appends exception filters for every endpoint of the resource,
// which run in the order given after the endpoint's own and before the default
// answer.
func (resource *Resource) WithFilters(filters ...IExceptionFilter) *Resource {
	resource.filters = append(resource.filters, filters...)
	return resource
}

// WithValue sets the value of key, replacing any set before. Guards and
// interceptors read it through request.Resource().Value(key): the roles a
// route needs, a cache duration, an audit label, a mark that the resource is
// public. An endpoint sets its own with Operation.WithValue.
func (resource *Resource) WithValue(key, value any) *Resource {
	if resource.values == nil {
		resource.values = map[any]any{}
	}
	resource.values[key] = value
	return resource
}

// Path is the resource's path pattern, relative to the module's prefix.
func (resource *Resource) Path() string { return resource.path }

// Methods are the HTTP methods of the resource's endpoints, in the order they
// were added.
func (resource *Resource) Methods() []string {
	methods := make([]string, 0, len(resource.operations))
	for _, operation := range resource.operations {
		if operation != nil {
			methods = append(methods, operation.method)
		}
	}
	return methods
}

// Value is the value of key, nil when none is set.
func (resource *Resource) Value(key any) any { return resource.values[key] }
