---
name: react-rest
description: Design and build HTTP REST APIs with github.com/0x626f/react/rest. Use when adding or changing endpoints, controllers, resources and paths, authentication and authorization (middlewares, guards, public marks), interceptors, input binding and validation (Body, Query, Params, pipes, Validate), error mapping (exceptions, exception filters), CORS, security headers, request IDs, access logs, server timeouts, or REST shutdown and tests. Triggers: REST, HTTP, API, endpoint, controller, route, resource, path parameter, handler, middleware, guard, auth, authorization, role, interceptor, pipe, validation, DTO, exception, filter, error response, status code, CORS, Helmet, request ID, access log, rest.Register, fiber. Read react-usage first. Not for raw fiber apps or other HTTP frameworks.
---

# REST APIs with `rest`

For a project that depends on react. Read [react-usage](../react-usage/SKILL.md)
first. The full reference is `rest/README.md` in react (paths, constraints,
config fields, errors); read it before a non-trivial change.

The model is NestJS's without decorators or reflection: a **controller**
returns **resources** (paths), each with **endpoints** (one per method),
and lists the **middlewares, guards, interceptors and exception filters**
that apply. Everything is a value built by the container.

## 1. Design the API first

- One controller per feature, in `<feature>.controller.go`; its handlers are
  its methods. Services come from the controller's constructor.
- Resources are nouns, plural, lower case: `/orders`, `/orders/{id:int}`,
  `/orders/{id:int}/items`. Methods carry the verb: `GET` reads, `POST`
  creates (`201` with `Location`), `PUT` replaces, `PATCH` updates, `DELETE`
  removes (`204`).
- The version is the global prefix: `rest.Options().WithPrefix("/api/v1")`;
  resource paths never repeat it.
- Paths use the resource syntax only: `{id}`, `{id:int}`, `{age:min(18);max(120)}`,
  optional last `{year?}`, wildcard last `{*path}`. Never fiber's `:id` or
  `*`. When paths overlap, the most specific wins (`/orders/mine` over
  `/orders/{id:int}` over `/orders/{id}`), whatever the order; paths equal
  but for names, constraints, `?` or letter case fail with `rest.ErrRoute`.
- Errors are a stable JSON shape: `{"statusCode": 404, "message": "...",
  "details": ...}`. Never return internal error text to the client.

## 2. A controller

```go
// orders.controller.go
type Controller struct {
	orders *Service
}

var ControllerInjections = gioc.Inject(ServiceToken)

func NewController(values gioc.Injections) (rest.IController, error) {
	values.Require(ControllerInjections...)
	return &Controller{orders: gioc.MustResolve[*Service](ServiceToken, values)}, nil
}

func (controller *Controller) Resources() []*rest.Resource {
	return []*rest.Resource{
		rest.NewResource("/orders").
			WithFilters(domainErrors).
			WithEndpoint(rest.Get(controller.list)).
			WithEndpoint(rest.Post(controller.create)),
		rest.NewResource("/orders/{id:int}").
			WithFilters(domainErrors).
			WithEndpoint(rest.Get(controller.find)).
			WithEndpoint(rest.Delete(controller.remove).WithGuards(requireRole("admin"))),
	}
}

func (controller *Controller) create(ctx context.Context, request rest.IRequest) (rest.IResponse, error) {
	input, err := rest.Body(ctx, request, normalize) // pipes, then Validate
	if err != nil {
		return nil, err // already a 400 or 422 Exception
	}
	order, err := controller.orders.Create(ctx, input)
	if err != nil {
		return nil, err // a domain error: the filter maps it
	}
	return rest.Created(order).WithHeader("Location", fmt.Sprintf("/api/v1/orders/%d", order.ID)), nil
}

// Controllers are the orders feature's REST registrations.
func Controllers() []*rest.Provider[rest.IController] {
	return []*rest.Provider[rest.IController]{
		rest.Controller(ControllerToken, ControllerInjections, NewController),
	}
}
```

- A handler is any `func(ctx context.Context, request rest.IRequest)
  (rest.IResponse, error)`: a method value, a closure, or `HandleRequest` of
  a `rest.IRequestHandler`. There is no routing inside a handler.
- `rest.Get`, `Post`, `Put`, `Patch`, `Delete`, or
  `rest.Endpoint(rest.MethodX, handler)` for another method.
- `Resources()` is called once, at construction; controllers and enhancers
  are **singletons serving concurrent requests**: keep request state in
  locals or `request.SetValue`, never in fields.
- Use `ctx` for every call a handler makes; it carries the request ID and
  the request timeout.

## 3. Input: Body, Query, Params, pipes, validation

```go
type CreateOrder struct {
	Item     string `json:"item"`
	Quantity int    `json:"quantity"`
}

func (input CreateOrder) Validate() error {
	if input.Quantity <= 0 {
		return rest.UnprocessableEntity("quantity must be positive").WithDetails(map[string]string{"field": "quantity"})
	}
	return nil // a plain error would be a 400 with its message
}

var normalize = rest.PipeFunc[CreateOrder](func(_ context.Context, input CreateOrder) (CreateOrder, error) {
	input.Item = strings.TrimSpace(input.Item)
	return input, nil
})
```

- `rest.Body[T]` (`json` tags), `rest.Query[T]` (`query` tags) and
  `rest.Params[T]` (`uri` tags) decode, run the pipes in order, then call
  `Validate` when `T` or `*T` is a `rest.IValidator`. `T` is a struct or a
  pointer to one. Return their errors as they are: they are already the right
  `*rest.Exception`.
- A pipe rejects input with `rest.BadRequest(...)`; any other pipe error is a
  logged 500, so a pipe may do I/O (a lookup) without leaking it.
- Read a `{*path}` wildcard with `request.Param("path")`.

## 4. Errors: exceptions and filters

- Client errors are `*rest.Exception`: `rest.BadRequest`, `Unauthorized`,
  `Forbidden`, `NotFound`, `Conflict`, `UnprocessableEntity`,
  `NewException(status, msg)`, with `WithDetails`. A 5xx exception may carry
  a cause (`WithCause`) that is logged and never sent.
- Any other error is a logged 500 with a generic message. A panic anywhere is
  recovered as a 500 (`*rest.PanicError`, `rest.ErrPanic`).
- **Map domain errors once, in a filter**, not in every handler. Services
  return their sentinels (`orders.ErrNotFound`); one shared filter value
  translates them:

  ```go
  var domainErrors = rest.FilterFunc(func(_ context.Context, _ rest.IRequest, err error) rest.IResponse {
  	switch {
  	case errors.Is(err, ErrNotFound):
  		return rest.NotFound("no such order").Response()
  	case errors.Is(err, ErrConflict):
  		return rest.Conflict("order already exists").Response()
  	}
  	return nil // not handled: the next filter, then the default answer
  })
  ```

- Filters are listed by resources and endpoints (`WithFilters`); the
  endpoint's run first. There are no global filters.
- The answer for what no filter handled (a 404 or 405 no route matched, a 413,
  a panic, an unmapped error) is replaceable once for the module with
  `WithDefaultAnswer(func(ctx, request, err) rest.IResponse)`, which keeps the
  server's logging; use it to keep an existing error shape, not to map domain
  errors (that is a filter's job).

## 5. Middlewares, guards, interceptors

```text
handlers (WithHandlers)        every request, before routing
middlewares   global → resource → endpoint
guards        global → resource → endpoint   false → 403; an error → filters
interceptors  global around resource around endpoint
handler
```

| Enhancer | Use it to | Signature (`*Func` adapter) |
| --- | --- | --- |
| middleware | authenticate, set request values, short-circuit | `rest.MiddlewareFunc(func(ctx, request, next) (IResponse, error))` |
| guard | authorize from request values and route metadata | `rest.GuardFunc(func(ctx, request) (bool, error))` |
| interceptor | wrap the handler: envelopes, timing, caching, audit | `rest.InterceptorFunc(func(ctx, request, next) (IResponse, error))` |
| pipe | normalize or look up input | `rest.PipeFunc[T](func(ctx, value T) (T, error))` |
| filter | map errors to responses | `rest.FilterFunc(func(ctx, request, err) IResponse)` |

- **Authentication** is a global middleware that resolves the principal and
  stores it: `request.SetValue(principalKey{}, principal)`. Keys are
  unexported struct types.
- **Authorization** is a guard. Make the default safe: a **global guard**
  (`Options().WithGuards(rest.Guard(token, injections, constructor))`)
  requires a principal for every endpoint, and public endpoints carry a mark
  it reads (`rest.Get(controller.list).WithValue(Public{}, true)`, read with
  `request.Operation().Value(Public{})` or `request.Resource().Value(...)`).
  Return `rest.Unauthorized(...)` for 401; `false` means 403.
- Route metadata (required roles, cache hints) goes in
  `Resource.WithValue` / `Operation.WithValue`, never in handler code.
- What a resource lists applies to all its endpoints; what an endpoint lists
  applies to that method only. Enhancers that need services are built in the
  controller's constructor (or registered globally with
  `rest.Middleware`/`rest.Guard`/`rest.Interceptor` and their injections).

## 6. Register the module

```go
api := rest.Register(rest.Options().
	WithPrefix("/api/v1").
	WithHandlers(
		rest.AccessLog(nil),  // first: times everything after it
		rest.RequestId(nil),  // X-Request-Id in, out, and in ctx
		rest.Helmet(nil),
		rest.CORS(rest.NewCORSConfig().WithAllowOrigins("https://shop.example")),
	).
	WithMiddlewares(rest.Middleware(auth.MiddlewareToken, auth.MiddlewareInjections, auth.NewMiddleware)).
	WithGuards(rest.Guard(auth.GuardToken, auth.GuardInjections, auth.NewGuard)).
	WithControllers(slices.Concat(orders.Controllers(), users.Controllers())...)).
	Import(ordersModule, usersModule, authModule)
```

- **One REST module per container**: every feature exports its
  `rest.Controller(...)` providers and the root gives them all to one
  `WithControllers`. A second `rest.Register` fails as a duplicate
  `RestModule`.
- A server that a management layer starts and stops after its dependencies uses
  `WithDeferredStart()`: it is built without listening, and `Start()`/`Shutdown(ctx)`
  bind and release the listener, repeatedly.
- `Import` the modules the controllers' and global enhancers' constructors
  resolve from. Their tokens are private to the REST module and must not be
  one it provides.
- Provide the server config with `config.Provider(rest.ConfigToken, …)` or
  `rest.ProvideConfig(&rest.Config{…})`. The module also needs
  `application.Register` and `react.LoggerToken`.
- Request IDs and the access log are opt-in. Log with the request's `ctx` so
  records carry `requestId`. CORS without origins allows every origin: give
  `WithAllowOrigins` in production. Invalid handler configs fail composition
  with `rest.ErrRegistration`.

## 7. Server settings and shutdown

- `readTimeout` defaults to 30s and `idleTimeout` to 120s (negative disables
  them); `writeTimeout` defaults to none: set it only when no endpoint
  streams. Set `requestTimeout` to bound handlers (503 on expiry) and honor
  `ctx` in them; a streamed body keeps its `ctx` until that deadline.
- Behind a proxy set `trustProxy` with `trustedProxies` and `proxyHeader`.
- The server binds during construction (a taken port fails composition with
  `rest.ErrServer`) and drains itself in a pre-shutdown hook within
  `shutdownTimeout`, then `abortTimeout`; `rest.ErrAbandoned` reports
  handlers that ignored their context. Add no hook for it.
- `rest.ResolveServer(values)` gives `Address`, `Routes` and `Probe` for
  health checks.

## 8. Tests

- Unit-test handlers, guards, pipes and filters as plain functions with a
  fake `rest.IRequest`, or build the module with fakes and
  `rest.Config{Host: "127.0.0.1"}` (port 0), then call
  `server.Address()` with `net/http`.
- Cover each status the endpoint documents: success, 400/422 input, 401/403,
  404 and the domain conflicts.

## 9. Checklist

- [ ] Paths use the resource syntax, plural nouns, prefix only in
      `WithPrefix`; no route conflicts.
- [ ] Handlers decode with `Body`/`Query`/`Params`, validate in `Validate`,
      and return the binding errors as they are.
- [ ] Domain errors are sentinels mapped by a shared filter; no internal
      text reaches the client.
- [ ] Authentication is a middleware, authorization a guard; a global guard
      makes endpoints private by default.
- [ ] Controllers and enhancers keep no per-request state in fields.
- [ ] One `rest.Register`, with every feature's controllers, importing the
      modules they resolve from.
- [ ] `RequestId` and `AccessLog` mounted; CORS origins explicit; timeouts
      set for production.
- [ ] Tests cover the documented statuses.
