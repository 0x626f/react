# REST

Package `github.com/0x626f/react/rest` builds REST APIs from controllers,
middlewares, guards, interceptors, pipes and exception filters, all built by
the container, without decorators or reflection. Everything a route needs is a
value you return: a controller's `Resources()` say where it is mounted and
what applies to each path, and each endpoint of a resource is a method with
its handler. The HTTP server is [fiberext](https://github.com/0x626f/fiberext)
on fiber v3.

| Concept | rest |
| --- | --- |
| module | `rest.Register(rest.Options().WithControllers(…))`, `Import` for the services handlers use |
| controller | `IController.Resources()`, the resources of one feature |
| path | `rest.NewResource("/users/{id}")`: literal segments, `{id}`, `{id:int}`, `{year?}`, `{*path}` |
| endpoint | `Resource.WithEndpoint(rest.Get(controller.find))`; the handler is any `func(ctx, request) (rest.IResponse, error)` |
| middleware | `IMiddleware`: `Resource.WithMiddlewares` or `Operation.WithMiddlewares`, or global `WithMiddlewares(rest.Middleware(…))` |
| guard | `IGuard`: `Resource.WithGuards` or `Operation.WithGuards`, or global `WithGuards(rest.Guard(…))` |
| interceptor | `IInterceptor`: `Resource.WithInterceptors` or `Operation.WithInterceptors`, or global `WithInterceptors(rest.Interceptor(…))` |
| input | `rest.Body`, `rest.Query`, `rest.Params`, with `IPipe[T]` and `IValidator` |
| exception filter | `IExceptionFilter`: `Resource.WithFilters` or `Operation.WithFilters` |
| client error | `*rest.Exception`: `rest.NotFound(message)`, `rest.NewException(status, message)` |
| route metadata | `Resource.WithValue(key, value)` and `Operation.WithValue(key, value)`, read as `request.Resource().Value(key)` and `request.Operation().Value(key)` |
| global prefix | `Options().WithPrefix("/api")` |

## Write a controller

A controller is any type with `Resources`: it groups the resources of a
feature and is where their handlers get services, from the constructor's
injections. A `Resource` is a path with its endpoints. An endpoint is an
`Operation`: a method and a handler, `rest.Endpoint(rest.MethodGet,
controller.find)` or the shorthands `rest.Get`, `Post`, `Put`, `Patch` and
`Delete`. The handler is any function (a method value, a closure) of the
signature `func(ctx context.Context, request rest.IRequest)
(rest.IResponse, error)`; a type that implements `rest.IRequestHandler` passes
its `HandleRequest` method. A nil response with a nil error means the handler
wrote the response through `request.Native()`.

What a resource lists (`WithMiddlewares`, `WithGuards`, `WithInterceptors`,
`WithFilters`, `WithValue`) applies to the whole path and all of its endpoints;
what an operation lists applies to its method only. When one method needs
other guards than its siblings, give it its own: `rest.Delete(handler).WithGuards(admin)`.
The method constants (`rest.MethodGet`, …) have net/http's values.

### Example: a users feature

The services, enhancers and the controller of one feature. Global enhancers
(the authentication middleware here) are providers of the module; guards,
filters and interceptors that need services are injected into the controller
and listed on its resources.

```go
package users

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/rest"
)

// Service (the users store) and Sessions (the session lookup) are the
// feature's services; they are not shown.
const (
	ServiceToken    gioc.Token = "UserService"
	SessionsToken   gioc.Token = "Sessions"
	AuthToken       gioc.Token = "AuthMiddleware"
	ControllerToken gioc.Token = "UsersController"
)

var (
	ErrNotFound = errors.New("users: not found")
	ErrTaken    = errors.New("users: email taken")
)

// principalKey holds the authenticated caller; rolesKey the role a resource
// requires.
type (
	principalKey struct{}
	rolesKey     struct{}
)

type Principal struct {
	ID    int
	Roles []string
}

// Input types: tags bind them, Validate checks them.

type UserID struct {
	ID int `uri:"id"`
}

type ListQuery struct {
	Limit  int    `query:"limit"`
	Cursor string `query:"cursor"`
}

type CreateUser struct {
	Email string `json:"email"`
	Name  string `json:"name"`
}

func (input CreateUser) Validate() error {
	switch {
	case !strings.Contains(input.Email, "@"):
		return rest.UnprocessableEntity("email is invalid").WithDetails(map[string]string{"field": "email"})
	case input.Name == "":
		return errors.New("name is required") // a 400 with this message
	}
	return nil
}

// normalize is a pipe: it runs before Validate.
var normalize = rest.PipeFunc[CreateUser](func(_ context.Context, input CreateUser) (CreateUser, error) {
	input.Email = strings.ToLower(strings.TrimSpace(input.Email))
	input.Name = strings.TrimSpace(input.Name)
	return input, nil
})

// AuthInjections are the dependencies of NewAuth.
var AuthInjections = []gioc.Token{SessionsToken}

// NewAuth builds the global middleware: it resolves the caller from the
// Authorization header and leaves it in the request.
func NewAuth(values gioc.Injections) (rest.IMiddleware, error) {
	sessions := gioc.MustResolve[*Sessions](SessionsToken, values)
	return rest.MiddlewareFunc(func(ctx context.Context, request rest.IRequest, next rest.Next) (rest.IResponse, error) {
		if principal, ok := sessions.Lookup(ctx, request.Header("Authorization")); ok {
			request.SetValue(principalKey{}, principal)
		}
		return next(ctx)
	}), nil
}

// signedIn requires a caller; requireRole the role its resource names.
var signedIn = rest.GuardFunc(func(_ context.Context, request rest.IRequest) (bool, error) {
	if _, ok := request.Value(principalKey{}).(Principal); !ok {
		return false, rest.Unauthorized("sign in first")
	}
	return true, nil
})

var requireRole = rest.GuardFunc(func(_ context.Context, request rest.IRequest) (bool, error) {
	principal, _ := request.Value(principalKey{}).(Principal)
	role, _ := request.Resource().Value(rolesKey{}).(string)
	return role == "" || slices.Contains(principal.Roles, role), nil // false is 403
})

// domainErrors maps the service's errors to answers; others fall through to
// the default 500.
var domainErrors = rest.FilterFunc(func(_ context.Context, _ rest.IRequest, err error) rest.IResponse {
	switch {
	case errors.Is(err, ErrNotFound):
		return rest.NotFound("no such user").Response()
	case errors.Is(err, ErrTaken):
		return rest.Conflict("email is taken").Response()
	}
	return nil
})

// cacheFor sets Cache-Control on successful answers.
func cacheFor(age time.Duration) rest.IInterceptor {
	return rest.InterceptorFunc(func(ctx context.Context, request rest.IRequest, next rest.Next) (rest.IResponse, error) {
		response, err := next(ctx)
		if typed, ok := response.(*rest.Response); ok && err == nil {
			typed.WithHeader("Cache-Control", fmt.Sprintf("private, max-age=%d", int(age.Seconds())))
		}
		return response, err
	})
}

// Controller serves /users: its handlers are its methods.
type Controller struct {
	users *Service
}

var ControllerInjections = []gioc.Token{ServiceToken}

func NewController(values gioc.Injections) (rest.IController, error) {
	return &Controller{users: gioc.MustResolve[*Service](ServiceToken, values)}, nil
}

func (controller *Controller) Resources() []*rest.Resource {
	return []*rest.Resource{
		rest.NewResource("/users").
			WithGuards(signedIn).
			WithFilters(domainErrors).
			WithEndpoint(rest.Get(controller.list).WithInterceptors(cacheFor(time.Minute))).
			WithEndpoint(rest.Post(controller.create)),
		// /users/me matches before /users/{id:int}, whatever the order here.
		rest.NewResource("/users/me").
			WithGuards(signedIn).
			WithEndpoint(rest.Get(controller.me)),
		rest.NewResource("/users/{id:int}").
			WithGuards(signedIn, requireRole).
			WithFilters(domainErrors).
			WithValue(rolesKey{}, "admin").
			WithEndpoint(rest.Get(controller.find)).
			WithEndpoint(rest.Endpoint(rest.MethodPut, controller.replace)).
			// DELETE also writes an audit record; only it gets the interceptor.
			WithEndpoint(rest.Delete(controller.remove).WithInterceptors(rest.InterceptorFunc(controller.audit))),
		rest.NewResource("/users/{id:int}/avatar/{*file}").
			WithEndpoint(rest.Get(controller.avatar)),
	}
}

// audit is an interceptor too: any method of the right signature is one.
func (controller *Controller) audit(ctx context.Context, request rest.IRequest, next rest.Next) (rest.IResponse, error) {
	response, err := next(ctx)
	principal, _ := request.Value(principalKey{}).(Principal)
	controller.users.Audit(ctx, principal.ID, request.Method(), request.Route(), err)
	return response, err
}

func (controller *Controller) list(ctx context.Context, request rest.IRequest) (rest.IResponse, error) {
	query, err := rest.Query[ListQuery](ctx, request)
	if err != nil {
		return nil, err // a 400 Exception already
	}
	page, err := controller.users.List(ctx, cmp.Or(query.Limit, 20), query.Cursor)
	if err != nil {
		return nil, err
	}
	return rest.OK(page), nil
}

func (controller *Controller) create(ctx context.Context, request rest.IRequest) (rest.IResponse, error) {
	input, err := rest.Body(ctx, request, normalize)
	if err != nil {
		return nil, err
	}
	user, err := controller.users.Create(ctx, input) // ErrTaken → 409 by the filter
	if err != nil {
		return nil, err
	}
	return rest.Created(user).WithHeader("Location", fmt.Sprintf("/users/%d", user.ID)), nil
}

func (controller *Controller) me(ctx context.Context, request rest.IRequest) (rest.IResponse, error) {
	principal := request.Value(principalKey{}).(Principal) // signedIn ran
	return controller.findByID(ctx, principal.ID)
}

func (controller *Controller) find(ctx context.Context, request rest.IRequest) (rest.IResponse, error) {
	id, err := rest.Params[UserID](ctx, request)
	if err != nil {
		return nil, err
	}
	return controller.findByID(ctx, id.ID)
}

func (controller *Controller) findByID(ctx context.Context, id int) (rest.IResponse, error) {
	user, err := controller.users.Find(ctx, id) // ErrNotFound → 404 by the filter
	if err != nil {
		return nil, err
	}
	return rest.OK(user), nil
}

func (controller *Controller) replace(ctx context.Context, request rest.IRequest) (rest.IResponse, error) {
	id, err := rest.Params[UserID](ctx, request)
	if err != nil {
		return nil, err
	}
	input, err := rest.Body(ctx, request, normalize)
	if err != nil {
		return nil, err
	}
	user, err := controller.users.Replace(ctx, id.ID, input)
	if err != nil {
		return nil, err
	}
	return rest.OK(user), nil
}

func (controller *Controller) remove(ctx context.Context, request rest.IRequest) (rest.IResponse, error) {
	id, err := rest.Params[UserID](ctx, request)
	if err != nil {
		return nil, err
	}
	return rest.NoContent(), controller.users.Delete(ctx, id.ID)
}

// avatar streams a file itself through the native context: it returns nil, nil.
func (controller *Controller) avatar(ctx context.Context, request rest.IRequest) (rest.IResponse, error) {
	id, err := rest.Params[UserID](ctx, request)
	if err != nil {
		return nil, err
	}
	reader, err := controller.users.Avatar(ctx, id.ID, request.Param("file"))
	if err != nil {
		return nil, err
	}
	request.Native().Set("Content-Type", "image/png")
	return nil, request.Native().SendStream(reader)
}
```

The feature package exports its providers for the application's single REST
module:

```go
// Controllers are the users feature's REST registrations.
func Controllers() []*rest.Provider[rest.IController] {
	return []*rest.Provider[rest.IController]{
		rest.Controller(ControllerToken, ControllerInjections, NewController),
	}
}

// Module provides the services the controller and the middleware inject.
func Module() *gioc.Module {
	return gioc.NewModule("UsersModule").Provide(
		gioc.FactoryProvider(ServiceToken, gioc.NewFactory(ServiceInjections, gioc.Singleton, NewService), true),
		gioc.FactoryProvider(SessionsToken, gioc.NewFactory(SessionsInjections, gioc.Singleton, NewSessions), true),
	)
}
```

The requests it serves, under `WithPrefix("/api/v1")`:

```text
GET    /api/v1/users?limit=50         list, signed in; Cache-Control: private, max-age=60
POST   /api/v1/users                  create; 400/422 on invalid input, 409 when the email is taken
GET    /api/v1/users/me               the caller
GET    /api/v1/users/7                admin only; 404 when missing
PUT    /api/v1/users/7                admin only
DELETE /api/v1/users/7                admin only, audited
GET    /api/v1/users/7/avatar/a/b.png the avatar file a/b.png, streamed
GET    /api/v1/users/seven            404: {id:int} does not match
```

## Paths

A resource path starts with a slash; each segment between slashes is literal
text or one parameter, written as in OpenAPI:

| Segment | Matches | Read with |
| --- | --- | --- |
| `preferences` | the literal text | |
| `{id}` | one segment | `request.Param("id")`, `uri:"id"` |
| `{id:int}` | a segment that meets the constraint, else 404 | as `{id}` |
| `{year?}` | an optional last segment | as `{id}`; empty when absent |
| `{*path}` | the rest of the path, slashes included, possibly empty; last segment only | `request.Param("path")` |

Constraints are fiber's: `int`, `bool`, `float`, `alpha`, `guid`, `minLen(n)`,
`maxLen(n)`, `len(n)`, `betweenLen(a,b)`, `min(n)`, `max(n)`, `range(a,b)`,
`datetime(layout)` and `regex(expr)`, several joined with `;`
(`{age:min(18);max(120)}`), optionally followed by `?` (`{year:int?}`).
Arguments are written as fiber reads them, braces included
(`{code:regex(^\d{3}$)}`); a `;` inside them is escaped for fiber. A
parameter matches within one segment, so arguments hold no `/`. They are
checked at composition, so a constraint fiber could not use fails there
instead of answering 404 forever: `int`, `bool`, `float`, `alpha` and `guid`
take none; `minLen`, `maxLen` and `len` one non-negative integer; `min` and
`max` one integer; `betweenLen` and `range` two ordered integers; `datetime`
one layout (escape a comma in it as `\,`); `regex` an expression that
compiles.
So `/api/v1/user/{id}/preferences` is `rest.NewResource("/user/{id}/preferences")`
under `WithPrefix("/api/v1")`.

Composition fails with `ErrRoute` for a malformed path: fiber's own syntax
(`:id`, `*`, `+`), text and a parameter in one segment, an empty segment or a
trailing slash, a repeated or non-identifier name, an optional or wildcard
segment that is not last, an unknown constraint or arguments it cannot use,
unbalanced braces or parentheses, or arguments with `/`, `<` or `>`. It also
fails for a nil middleware, guard, interceptor or filter on a resource.

When several resources may match a request, the most specific wins,
whatever the order of the controllers: at the first segment where two
paths differ, literal text beats a constrained parameter, which beats a
plain one, which beats a wildcard; a path that ends there beats a longer
one. So `/users/me` wins over `/users/{id:int}`, which wins over
`/users/{id}`, and `/reports` over `/reports/{year?}`. Two resources no
order tells apart conflict with `ErrRoute`: paths equal but for parameter
names, constraints, `?` or the case of literal text, as fiber matches paths
case-insensitively (`/users/{id}` and `/users/{name?}`; `/a/{id:int}` and
`/a/{name:alpha}`, whose constraints rest does not compare; `/users/me` and
`/Users/ME`).
`request.Route()` and `Server.Routes()` give the pattern as written, with the
prefix: `/api/v1/user/{id}/preferences`. fiber answers `HEAD` for every `GET`
resource without a `HEAD` endpoint of its own, through the `GET` pipeline;
`Server.Routes()` lists those `HEAD` routes too. A `HEAD` endpoint on the same
requests as a `GET` resource but another path (`/users/{id}` and
`/users/{uid}`) conflicts with `ErrRoute`, as fiber's `HEAD` would shadow it:
give it the `GET` resource's path.

## Register the module

```go
api := rest.Register(rest.Options().
	WithPrefix("/api/v1").
	WithHandlers(
		rest.AccessLog(nil),
		rest.RequestId(nil),
		rest.Helmet(nil),
		rest.CORS(rest.NewCORSConfig().
			WithAllowOrigins("https://shop.example").
			WithExposeHeaders("X-Request-Id")),
	).
	WithMiddlewares(rest.Middleware(users.AuthToken, users.AuthInjections, users.NewAuth)).
	WithInterceptors(rest.Interceptor("TimingInterceptor", nil, NewTiming)). // the application's own
	WithControllers(users.Controllers()...)).
	Import(users.Module())

root := gioc.NewModule("ShopModule").
	Import(application.Register(nil)).
	Import(observability.Register(), configModule, api)
```

`configModule` provides the server's `*rest.Config` with
`rest.ProvideConfig(config)` and the application's `*application.Configuration`
with `application.ProvideConfig(application.Config().WithName("shop"))`, and
the logger's with `observability.ProvideConfig(observability.Config())`. The server also needs the application module
and `react.LoggerToken`. The options carry only what applies to every
controller: global middlewares, guards and interceptors (and raw fiber
handlers). Exception filters are never global; each resource or endpoint
lists its own.

A global guard (`WithGuards(rest.Guard(token, injections, constructor))`)
runs for every endpoint, before the resource's and the endpoint's guards, so
a controller added without guards is not public by mistake. Endpoints it must
let through carry a mark it reads:

```go
type Public struct{}

func NewAuthenticated(values gioc.Injections) (rest.IGuard, error) {
	return rest.GuardFunc(func(_ context.Context, request rest.IRequest) (bool, error) {
		if request.Operation().Value(Public{}) == true || request.Resource().Value(Public{}) == true {
			return true, nil
		}
		if request.Value(PrincipalKey{}) == nil {
			return false, rest.Unauthorized("")
		}
		return true, nil
	}), nil
}

rest.NewResource("/articles").
	WithEndpoint(rest.Get(controller.list).WithValue(Public{}, true)). // public
	WithEndpoint(rest.Post(controller.create))                       // signed in
```
The constructors of controllers and global enhancers resolve from the modules
the result imports; their tokens are private to the module, and may not be
one the module provides or the server injects (`ErrRegistration`). A container holds one REST module: a feature package exports its
`rest.Controller(...)` providers, and the application gives them all to one
`WithControllers`. A second `rest.Register` in one container fails composition
as a duplicate `RestModule` (`gioc.ErrDuplicateModule`). The module exports
`rest.ServerToken` (`*rest.Server`).

## Request lifecycle

```text
handlers (WithHandlers)                every request, before routing
middlewares: global, the resource's, the endpoint's
guards: global, the resource's, the endpoint's   false → 403; an error → filters
interceptors: global around the resource's around the endpoint's
the endpoint's handler
on error: the endpoint's filters, then the resource's, each in order, then the default answer
```

- **Middlewares** wrap everything after them: they can set request values
  (`request.SetValue`), answer without calling `next`, or change the response.
  A middleware for some routes only is listed by those resources or endpoints.
- **Guards** see `request.Resource()` and `request.Operation()`, so they read
  what the path or the endpoint requires (`Resource().Value(RolesKey{})`, a
  public mark) and what a middleware set
  (`request.Value(PrincipalKey{})`). Return `rest.Unauthorized(...)` as the
  error for 401; `false` is 403.
- **Interceptors** wrap the handler: the first registered is the
  outermost. They map responses (an envelope), time requests, or answer
  without the handler (a cache).
- **Exception filters** return a response for the errors they handle and nil
  for the rest. Fiber-level errors (an unmatched route, 404; a body over the
  limit, 413) belong to no endpoint and get the default answer.
- **The default answer** writes an `*Exception` as
  `{"statusCode": 404, "message": "...", "details": ...}`, and logs a 5xx one
  that carries a cause (`WithCause`), never sending the cause. `NewException`
  turns a status outside 100–599, such as an unset 0, into 500. Any other error,
  a nil `*Exception` among them,
  or a panic anywhere (a `*rest.PanicError` wrapping `ErrPanic`: the
  pipeline, a handler, a filter, the response's encoding), is a 500 with a
  generic message; the process keeps running; the error is logged with the
  route pattern and the request ID (with `RequestId` mounted), never the
  path, and a panic with the stack of the panicking goroutine, which never
  reaches the client (`PanicError.Error` holds the panic's value only). A panic's answer drops what the
  panicking code wrote and keeps the headers the handlers set before the
  pipeline (CORS, Helmet, the request ID); after a panic in a handler before
  the pipeline, only the request ID header.

## Requests and responses

- `IRequest` gives the request ID (with `RequestId` mounted), method, path, matched route, parameters, query,
  headers, a copy of the body, request-scoped values and `Native()` (the
  `fiberext.Context`) for streaming, files and cookies. Strings it returns are
  safe to keep (the server runs fiber with `Immutable`).
- `rest.Body[T]`, `rest.Query[T]` (`query` tags) and `rest.Params[T]` (`uri`
  tags; a `{*name}` wildcard is read with `request.Param`) decode with
  fiber's binders, run the pipes in order, then call `Validate` when `T` or
  `*T` is an `IValidator`. `T` may be a struct or a pointer to one
  (`rest.Query[*ListQuery]`): a pointer `T` is decoded into a new value and
  is never nil. A decoding failure is a 400, and so is an empty body for a
  pointer `T` (`rest.Body[*CreateUser]`); a `Validate` error that is not
  already an `*Exception` is a 400 with its message, and a nil pointer
  returned as the error (a nil `*Exception` variable) is no failure. A pipe
  rejects input with an `*Exception` (`rest.BadRequest`); any other pipe
  error, or a nil pointer `T` returned by a pipe, is the server's (a pipe may
  do I/O): a logged 500 whose text never reaches the client.
- Build responses with `rest.OK`, `Created`, `Accepted`, `NoContent` or
  `Respond(status, body)`, and `WithHeader`. A `string` body is
  `text/plain`, `[]byte` is raw, `nil` is empty and anything else is JSON. A
  controller that wrote through `Native()` returns `nil, nil`.
- A response's header replaces what a handler set under the same name, and
  each further value is a line of its own (several `Set-Cookie`s). `Vary` is
  the exception: its fields are added to the handlers' (CORS's `Origin`), so a
  shared cache never serves one origin's answer to another.

## Server

`Config` (`REST_*` environment variables, or JSON, YAML, TOML) holds:

| Field | Default | Meaning |
| --- | --- | --- |
| `host`, `port` | every interface, 0 | the address; port 0 lets the system choose |
| `bodyLimit` | fiber's 4 MiB | the largest request body |
| `readTimeout` | 30s (`DefaultReadTimeout`) | reading a request, first byte to end of body: a client that sends part of a request (slowloris) is disconnected |
| `writeTimeout` | none | writing a response, a streamed body included; set it only when no endpoint streams |
| `idleTimeout` | 120s (`DefaultIdleTimeout`) | waiting for the next request on a keep-alive connection |
| `readBufferSize`, `writeBufferSize` | fiber's 8 KiB | per-connection buffers; the read buffer bounds the request line and headers (431 beyond) |
| `concurrency` | fiber's 262144 | connections served at once |
| `trustProxy`, `trustedProxies`, `proxyHeader` | off | trust `proxyHeader` (`X-Forwarded-For`) and the forwarded scheme and host from the listed proxy addresses or CIDR ranges (`10.0.0.0/8`, `127.0.0.1`; comma-separated in `REST_TRUSTED_PROXIES`) |
| `requestTimeout` | none | each request's context |
| `shutdownTimeout` | 10s | the drain |
| `abortTimeout` | 5s | the wait after a stop ended the requests' context |
| `certFile`, `keyFile` | none | TLS 1.2 or later |

A negative `readTimeout` or `idleTimeout` (`-1s`) disables it; a negative
`idleTimeout` falls back to the read timeout, so a keep-alive connection
waits without bound only when both are negative. Without the
timeouts, a slow client holds a connection forever and a drain cannot close
keep-alive connections. `trustedProxies` and `proxyHeader` need `trustProxy`,
and every proxy must parse (`ErrConfig`). The server binds
when the container constructs it, so a taken port fails composition with
`ErrServer`. `Server.Address`, `Server.Routes` and `Server.Probe`
(`react.IHealthChecker`, failing from the moment a stop begins) describe the
running server.

`requestTimeout` bounds each request's context, the one the pipeline passes
and `request.Native().Context()` alike (zero: unbounded). A request
that fails because its context ended answers 503 `Request timed out`, without
an error log. The read and write timeouts bound the socket I/O, not the
handler. A streamed body (`request.Native().SendStream`, as in the avatar
example) is read after the handler returns, so its request keeps its context
until the deadline rather than losing it on return: a stream that reads from
`ctx` is cut at `requestTimeout`, so set it above the longest transfer.

### Request ID and access log

Both are handlers the consumer mounts with `WithHandlers`; without them the
server assigns no request ID and writes no per-request record. Neither needs
the observability module.

`rest.RequestId(*rest.RequestIdConfig)` keeps the inbound ID header when it
holds a valid ID (up to the max length, of letters, digits and `-_.:`), else
generates one; answers with it in the same header; and puts it in the
request's `ctx` under the context key. Every later handler, middleware, guard,
interceptor and the controller derives its `ctx` from that, and
`request.RequestId()` returns it. Configure it with `rest.NewRequestIdConfig()`:

| Method | Default |
| --- | --- |
| `WithHeader(name)` | `X-Request-Id` (`rest.DefaultRequestIdHeader`) |
| `WithContextKey(key)` | `observability.RequestIdCtxKey`, so `*observability.Service` records carry `requestId` |
| `WithMaxLength(n)` | 128 (`rest.DefaultMaxRequestIdLength`) |
| `WithGenerator(func() string)` | `crypto/rand.Text` (26 characters); a generated ID that is empty or holds other characters than an inbound one may is replaced by it (the length bound applies to inbound IDs only) |

`rest.AccessLog(*rest.AccessLogConfig)` times every request and writes one
line through the application logger (`react.LoggerToken`):

```text
HTTP GET /api/users/{id} 200 0.412ms (requestId=req-1)
```

The route is the pattern, empty when no route matched; the path is never
logged, because it may carry identifiers or keys. The request ID appears when
`RequestId` is mounted. Configure it with `rest.NewAccessLogConfig()`:
`WithLevel(author.LogLevel)` (`TRACE` to `ERROR`, default `INFO`; `NONE`
writes no record; `FATAL` fails composition with `ErrRegistration`) and
`WithResponseTimeHeader(name)` (a header carrying the duration in
milliseconds; default none). Mount it first to time the other handlers too;
a request that panics in a handler mounted after it, or while its response
is encoded, is recorded with its 500. fiber's own errors (a body over the
limit, 413) run the handlers again, so they are recorded too, and so are the
503 refusals while the server stops, which are answered before the handlers
and timed from the request's start.

Failed requests (500s, a 5xx `*rest.Exception` that carries a cause through
`WithCause`, panicking filters) are logged at error level with the request ID
when there is one.

### CORS and security headers

`WithHandlers` takes `*rest.Handler` values, built by:

- `rest.CORS(*rest.CORSConfig)`: fiber's CORS handler. Configure it with
  `rest.NewCORSConfig()` and `WithAllowOrigins`, `WithAllowOriginsFunc`,
  `WithAllowMethods`, `WithAllowHeaders`, `WithExposeHeaders`, `WithMaxAge`
  (a `time.Duration`, sent in whole seconds), `WithAllowCredentials` and
  `WithAllowPrivateNetwork`. With both `WithAllowOrigins` and
  `WithAllowOriginsFunc`, fiber writes a startup warning through its own
  logger, not the application's; both still apply.
- `rest.Helmet(*rest.HelmetConfig)`: fiber's security headers handler.
  Configure it with `rest.NewHelmetConfig()` and one `With` method per header,
  such as `WithXFrameOptions`, `WithContentSecurityPolicy(policy, reportOnly)`
  or `WithStrictTransportSecurity(maxAge, excludeSubdomains, preload)`.
- `rest.NewHandler(fiberext.Handler)`: any other fiber middleware.

A nil config means the defaults, which each `New…Config` documents; CORS
without origins allows every origin, so give `WithAllowOrigins` in
production. The builder reads the config when it is called. fiber panics on
an invalid config (credentials with every origin, a malformed origin, a
negative HSTS max-age); the builder turns that into an `ErrRegistration` that
fails composition instead. Handlers run in the order given, before routing:
mounted after `AccessLog` and `RequestId`, preflight answers are logged and
carry the ID.

### Shutdown

The module drains the server from a **pre-shutdown hook** of the application
lifecycle, so requests finish before the resources they use close, and
closes it from a shutdown hook as a backstop. `Server.Drain()`, the drain the
module runs:

1. refuses new requests: the listener and idle connections close, and a
   request that still arrives on an open connection answers 503 `Server is
   shutting down` with `Connection: close`;
2. waits up to `shutdownTimeout` for the pending requests: every request the
   server took before the stop, wherever it is (a global handler, the
   pipeline, the response's or the error answer's writing, a streamed body
   fasthttp still writes); one that reaches its `requestTimeout` meanwhile
   answers 503 `Request timed out`;
3. if some are still running, ends their context (they answer 503) and waits
   up to `abortTimeout` for them to return and for streamed bodies to be
   written;
4. returns nil after a full drain; an error wrapping
   `context.DeadlineExceeded` when the drain was cut short; and `ErrAbandoned`,
   also logged, when requests outlived the abort wait. Go cannot stop a
   handler that ignores its context.

### Deferred start and restarts

By default the server listens when the container builds it and stops once.
`Options().WithDeferredStart()` builds it without listening: `Server.Start()`
binds a new listener and serves the same routes, `Server.Shutdown(ctx)`
drains and closes it, and it can start again, as often as the
owner needs, for a service that a management layer starts and stops after its
dependencies. `Address()` is nil and `Probe` reports `ErrServer` while it does
not serve; `Start` returns `ErrServer` when it already serves, when the start
is not deferred, or when the address cannot be bound (nothing is left open).
Each serving counts its own requests, so a request that outlived an earlier
serving's abort wait cannot disturb the next. The application's drain and
close hooks stop a server that serves, and do nothing for one that does not.

The server that starts with the module stops once: a later `Drain`, `Shutdown` or `Close`, the module's
hooks included, returns the first stop's result, so draining earlier from a
pre-shutdown hook of your own (`rest.ResolveServer(values).Drain()`) is safe.
Within the pre-shutdown group the lifecycle runs hooks in reverse
registration order, so a pre-shutdown hook registered after the server was
built runs before its drain. Don't call `Drain` from a request (an admin
drain endpoint) and wait for it there: the drain waits for that request too,
runs out both timeouts and reports `ErrAbandoned`; start it in a goroutine
and answer at once. `Server.Shutdown(ctx)` is the same stop with the drain
bounded by `ctx`; `Server.Close()` skips the drain. When the application runs
no shutdown hooks (`application.Options().WithShutdownHooks(false)`), neither
hook runs: the server closes without a drain when the application context
ends.

## Errors

`RegisterOptions.WithDefaultAnswer(func(ctx, request, err) IResponse)` replaces
the answer the server gives when no exception filter did. It applies to every
error a request ends with, including the ones no route or filter sees: a
request no route matched (404, 405), a body over the limit (413) and a panic.
Exception filters stay per resource and endpoint, and answer first; the server
logs a failure before it asks the default answer, which keeps the built-in
answer when it returns nil or panics (logged).

| Error | When |
| --- | --- |
| `ErrRegistration` | an empty, duplicate or reserved token (the module's own and `ServerInjections`), a nil or zero provider, constructor or handler, a handler with an invalid config, an empty injection, a constructor returning nil, an invalid prefix or middleware route |
| `ErrRoute` | no resources, a nil or repeated resource, a malformed path or constraint arguments (see Paths), no or a nil endpoint, an unknown or a repeated method, a nil handler, a nil middleware, guard, interceptor or filter, two resources for one method whose paths are equal but for parameter names, constraints, `?` or letter case (constraints are not compared) |
| `ErrConfig` | a nil or invalid `*Config` (a `*react.FieldError`) |
| `ErrServer` | the address cannot be bound; `Start` of a server that serves, or that does not defer its start; `Probe` once the server stops or before a deferred start |
| `ErrAbandoned` | requests kept running after a stop ended their context and `abortTimeout` ran out |
| `ErrPanic` | wrapped by the `*PanicError` (value and stack) of a recovered panic: from the pipeline, a handler, a filter or the response's encoding |

Composition reports every registration problem at once, joined.

## Not supported

- Reflection-driven mapping: no decorators, struct scanning or parameter
  injection by type. Binding uses fiber's tag-based decoders.
- Several REST modules in one container, and so several listeners.
- Request-scoped (per-request) providers: controllers and enhancers are
  singletons and must be safe for concurrent requests.
- Route versioning, OpenAPI generation and WebSockets.

## Layout

```text
rest/
├── README.md          # REST guide
├── rest.accesslog.go  # AccessLog, AccessLogConfig, NewAccessLogConfig and its With methods
├── rest.config.go     # ProvideConfig, Config, DefaultReadTimeout, DefaultIdleTimeout, DefaultShutdownTimeout, DefaultAbortTimeout
├── rest.cors.go       # CORS, CORSConfig, NewCORSConfig and its With methods
├── rest.errors.go     # ErrConfig, ErrRegistration, ErrRoute, ErrServer, ErrAbandoned, ErrPanic
├── rest.exception.go  # Exception, NewException, BadRequest, NotFound, …
├── rest.handler.go    # Handler, NewHandler
├── rest.helmet.go     # Helmet, HelmetConfig, NewHelmetConfig and its With methods
├── rest.module.go     # Register, Provider, Controller, Middleware, Guard, Interceptor, ResolveServer
├── rest.options.go    # RegisterOptions, Options and its With methods
├── rest.pattern.go    # the resource path syntax and its compilation to fiber routes
├── rest.pipeline.go   # the request lifecycle, its pooled per-request state, PanicError and the default exception answer
├── rest.request.go    # the IRequest implementation, Body, Query, Params
├── rest.requestid.go  # RequestId, RequestIdConfig, NewRequestIdConfig and its With methods, DefaultRequestIdHeader, DefaultMaxRequestIdLength
├── rest.endpoint.go   # Operation, Endpoint, Get, Post, Put, Patch, Delete and its With methods
├── rest.resource.go   # Resource, NewResource, WithEndpoint and its With methods
├── rest.response.go   # Response, Respond, OK, Created, Accepted, NoContent
├── rest.server.go     # Server, ServerInjections, Route
├── rest.shutdown.go   # Server.Drain, Server.Shutdown, Server.Close, the request count and streamed bodies
└── rest.types.go      # ConfigToken, ServerToken, IController, IRequestHandler, the Method constants, IRequest, IResponse, IMiddleware, IGuard, IInterceptor, IExceptionFilter, IPipe, IValidator, Next, *Func adapters
```
