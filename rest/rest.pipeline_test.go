package rest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/valyala/fasthttp"
)

// rolesKey is the resource value guards read the required role from.
type rolesKey struct{}

// principalKey is the request value the authentication middleware sets.
type principalKey struct{}

func TestPipelineRunsGlobalThenControllerStagesInNestOrder(t *testing.T) {
	trace := &trace{}
	stage := func(name string) MiddlewareFunc {
		return func(ctx context.Context, request IRequest, next Next) (IResponse, error) {
			trace.add(name + ":before")
			response, err := next(ctx)
			trace.add(name + ":after")
			return response, err
		}
	}
	guard := func(name string) GuardFunc {
		return func(context.Context, IRequest) (bool, error) {
			trace.add(name)
			return true, nil
		}
	}
	resource := NewResource("/orders").
		WithMiddlewares(stage("resource-middleware")).
		WithGuards(guard("first-guard"), guard("second-guard")).
		WithInterceptors(InterceptorFunc(stage("resource-interceptor")))
	harness := mustCompose(t, Options().
		WithMiddlewares(
			Middleware("FirstMiddleware", nil, value[IMiddleware](stage("first-middleware"))),
			Middleware("SecondMiddleware", nil, value[IMiddleware](stage("second-middleware"))),
		).
		WithInterceptors(Interceptor("GlobalInterceptor", nil, value[IInterceptor](InterceptorFunc(stage("global-interceptor"))))).
		WithControllers(static("Orders", MethodGet, resource, func(context.Context, IRequest) (IResponse, error) {
			trace.add("controller")
			return OK("orders"), nil
		})))

	harness.call(t, http.MethodGet, "/orders", "").expect(t, http.StatusOK, "orders")
	want := []string{
		"first-middleware:before", "second-middleware:before", "resource-middleware:before",
		"first-guard", "second-guard",
		"global-interceptor:before", "resource-interceptor:before",
		"controller",
		"resource-interceptor:after", "global-interceptor:after",
		"resource-middleware:after", "second-middleware:after", "first-middleware:after",
	}
	if stages := trace.all(); !slices.Equal(stages, want) {
		t.Fatalf("stages = %v, want %v", stages, want)
	}
}

func TestPipelineGuardsReadResourceValuesAndRequestValues(t *testing.T) {
	authenticate := MiddlewareFunc(func(ctx context.Context, request IRequest, next Next) (IResponse, error) {
		if role, ok := strings.CutPrefix(request.Header("Authorization"), "Role "); ok {
			request.SetValue(principalKey{}, role)
		}
		return next(ctx)
	})
	authorize := GuardFunc(func(_ context.Context, request IRequest) (bool, error) {
		role, _ := request.Value(principalKey{}).(string)
		if role == "" {
			return false, Unauthorized("sign in first")
		}
		required, _ := request.Resource().Value(rolesKey{}).(string)
		return required == "" || role == required, nil
	})
	harness := mustCompose(t, Options().
		WithMiddlewares(Middleware("Authenticate", nil, value[IMiddleware](authenticate))).
		WithControllers(static("Admin", MethodGet, NewResource("/admin").WithGuards(authorize).WithValue(rolesKey{}, "admin"), func(_ context.Context, request IRequest) (IResponse, error) {
			return OK("hello " + request.Value(principalKey{}).(string)), nil
		})))

	harness.call(t, http.MethodGet, "/admin", "").expect(t, http.StatusUnauthorized, `{"statusCode":401,"message":"sign in first"}`)
	harness.call(t, http.MethodGet, "/admin", "", "Authorization", "Role user").expect(t, http.StatusForbidden, `{"statusCode":403,"message":"Forbidden"}`)
	harness.call(t, http.MethodGet, "/admin", "", "Authorization", "Role admin").expect(t, http.StatusOK, "hello admin")
}

func TestPipelineControllerMiddlewaresRunOnlyForTheirController(t *testing.T) {
	tag := MiddlewareFunc(func(ctx context.Context, request IRequest, next Next) (IResponse, error) {
		response, err := next(ctx)
		if err == nil {
			response.Header().Set("X-Users", "yes")
		}
		return response, err
	})
	answer := func(context.Context, IRequest) (IResponse, error) { return NoContent(), nil }
	harness := mustCompose(t, Options().WithPrefix("/api").WithControllers(
		static("Users", MethodGet, NewResource("/users").WithMiddlewares(tag), answer),
		static("Usernames", MethodGet, NewResource("/usernames"), answer),
	))

	for path, want := range map[string]string{"/api/users": "yes", "/api/usernames": ""} {
		if got := harness.call(t, http.MethodGet, path, "").header.Get("X-Users"); got != want {
			t.Fatalf("X-Users of %s = %q, want %q", path, got, want)
		}
	}
}

func TestPipelineInterceptorsMapResponsesAndAnswerWithoutTheController(t *testing.T) {
	envelope := InterceptorFunc(func(ctx context.Context, _ IRequest, next Next) (IResponse, error) {
		response, err := next(ctx)
		if err != nil {
			return nil, err
		}
		return Respond(response.Status(), map[string]any{"data": response.Body()}), nil
	})
	cached := InterceptorFunc(func(context.Context, IRequest, Next) (IResponse, error) {
		return OK("cached"), nil
	})
	harness := mustCompose(t, Options().
		WithInterceptors(Interceptor("Envelope", nil, value[IInterceptor](envelope))).
		WithControllers(
			static("Fresh", MethodGet, NewResource("/fresh"), func(context.Context, IRequest) (IResponse, error) { return Created("fresh"), nil }),
			static("Cached", MethodGet, NewResource("/cached").WithInterceptors(cached), func(context.Context, IRequest) (IResponse, error) {
				t.Error("the controller ran behind a caching interceptor")
				return nil, nil
			}),
		))

	harness.call(t, http.MethodGet, "/fresh", "").expect(t, http.StatusCreated, `{"data":"fresh"}`)
	harness.call(t, http.MethodGet, "/cached", "").expect(t, http.StatusOK, `{"data":"cached"}`)
}

func TestPipelineFiltersRunInOrderBeforeTheDefaultAnswer(t *testing.T) {
	errMissing := errors.New("missing")
	errTaken := errors.New("taken")
	missing := FilterFunc(func(_ context.Context, _ IRequest, err error) IResponse {
		if errors.Is(err, errMissing) {
			return NotFound("first filter").Response()
		}
		return nil
	})
	taken := FilterFunc(func(_ context.Context, _ IRequest, err error) IResponse {
		switch {
		case errors.Is(err, errMissing):
			return NotFound("second filter").Response()
		case errors.Is(err, errTaken):
			return Conflict("taken").Response()
		}
		return nil
	})
	fail := func(_ context.Context, request IRequest) (IResponse, error) {
		switch {
		case request.Query("taken") != "":
			return nil, errTaken
		case request.Query("gone") != "":
			return nil, NewException(http.StatusGone, "")
		}
		return nil, errMissing
	}
	harness := mustCompose(t, Options().WithControllers(
		static("Filtered", MethodGet, NewResource("/filtered").WithFilters(missing, taken), fail),
		static("Plain", MethodGet, NewResource("/plain"), fail),
	))

	harness.call(t, http.MethodGet, "/filtered", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"first filter"}`)
	harness.call(t, http.MethodGet, "/filtered?taken=1", "").expect(t, http.StatusConflict, `{"statusCode":409,"message":"taken"}`)
	harness.call(t, http.MethodGet, "/filtered?gone=1", "").expect(t, http.StatusGone, `{"statusCode":410,"message":"Gone"}`)
	harness.call(t, http.MethodGet, "/plain", "").expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
}

func TestPipelineAnswersUnknownErrorsAndPanicsWith500AndLogsThem(t *testing.T) {
	panicking := FilterFunc(func(context.Context, IRequest, error) IResponse { panic("filter broke") })
	harness := mustCompose(t, Options().
		WithControllers(
			static("Failing", MethodGet, NewResource("/failing/{secret}").WithFilters(panicking), func(context.Context, IRequest) (IResponse, error) {
				return nil, errors.New("database is down")
			}),
			static("Panicking", MethodGet, NewResource("/panicking"), func(context.Context, IRequest) (IResponse, error) {
				panic("controller broke")
			}),
		))

	internal := `{"statusCode":500,"message":"Internal Server Error"}`
	harness.call(t, http.MethodGet, "/failing/key-123", "").expect(t, http.StatusInternalServerError, internal)
	harness.call(t, http.MethodGet, "/panicking", "").expect(t, http.StatusInternalServerError, internal)

	logged := strings.Join(harness.logger.logged(), "\n")
	for _, part := range []string{"GET /failing/{secret} failed: database is down", "filter panicked", "panicked: controller broke"} {
		if !strings.Contains(logged, part) {
			t.Fatalf("logged %q, want it to contain %q", logged, part)
		}
	}
	if strings.Contains(logged, "key-123") {
		t.Fatalf("logged %q, which holds the request path", logged)
	}
}

func TestPipelineControllersMayWriteThroughTheNativeContext(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(
		static("Native", MethodGet, NewResource("/native"), func(_ context.Context, request IRequest) (IResponse, error) {
			return nil, request.Native().Status(http.StatusTeapot).SendString("brewed")
		}),
	))

	harness.call(t, http.MethodGet, "/native", "").expect(t, http.StatusTeapot, "brewed")
}

func TestPipelineControllersTakeEnhancersFromImportedModules(t *testing.T) {
	const guardToken gioc.Token = "ApiKeyGuard"
	keys := gioc.NewModule("KeysModule").Provide(gioc.ValueProvider[IGuard](guardToken, GuardFunc(func(_ context.Context, request IRequest) (bool, error) {
		return request.Header("X-Api-Key") == "secret", nil
	}), true))
	newPing := func(values gioc.Injections) (IController, error) {
		guard := gioc.MustResolve[IGuard](guardToken, values)
		ping := NewResource("/ping").WithGuards(guard).
			WithEndpoint(Get(func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }))
		return &controller{resources: []*Resource{ping}}, nil
	}
	harness := mustCompose(t, Options().WithControllers(Controller("Ping", []gioc.Token{guardToken}, newPing)), keys)

	harness.call(t, http.MethodGet, "/ping", "").expect(t, http.StatusForbidden, `{"statusCode":403,"message":"Forbidden"}`)
	harness.call(t, http.MethodGet, "/ping", "", "X-Api-Key", "secret").expect(t, http.StatusOK, "pong")
}

func TestPipelineLogsServerExceptionsThatCarryACause(t *testing.T) {
	cause := errors.New("database is down")
	harness := mustCompose(t, Options().WithControllers(
		static("Caused", MethodGet, NewResource("/caused"), func(context.Context, IRequest) (IResponse, error) {
			return nil, InternalServerError("").WithCause(cause)
		}),
		static("Unavailable", MethodGet, NewResource("/unavailable"), func(context.Context, IRequest) (IResponse, error) {
			return nil, NewException(http.StatusServiceUnavailable, "try later")
		}),
		static("Missing", MethodGet, NewResource("/missing"), func(context.Context, IRequest) (IResponse, error) {
			return nil, NotFound("no such thing").WithCause(cause)
		}),
	))

	harness.call(t, http.MethodGet, "/caused", "").expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	harness.call(t, http.MethodGet, "/unavailable", "").expect(t, http.StatusServiceUnavailable, `{"statusCode":503,"message":"try later"}`)
	harness.call(t, http.MethodGet, "/missing", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"no such thing"}`)
	logged := harness.logger.logged()
	if len(logged) != 1 || !strings.Contains(logged[0], "GET /caused failed") || !strings.Contains(logged[0], "database is down") {
		t.Fatalf("logged %q, want only the 500's cause", logged)
	}
}

// contextReader reads from reader while ctx lasts.
type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (stream *contextReader) Read(buffer []byte) (int, error) {
	if err := stream.ctx.Err(); err != nil {
		return 0, err
	}
	return stream.reader.Read(buffer)
}

func TestPipelineStreamsBodiesThatReadTheRequestContextUnderARequestTimeout(t *testing.T) {
	config := localConfig()
	config.RequestTimeout = react.Duration(time.Minute)
	harness, err := compose(t, config, Register(Options().WithControllers(
		static("Stream", MethodGet, NewResource("/stream"), func(ctx context.Context, request IRequest) (IResponse, error) {
			return nil, request.Native().SendStream(&contextReader{ctx: ctx, reader: strings.NewReader("streamed")})
		}),
	)))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}

	harness.call(t, http.MethodGet, "/stream", "").expect(t, http.StatusOK, "streamed")
}

func TestHandlersThatRunAfterThePipelineSeeARequestContextThatDidNotEnd(t *testing.T) {
	config := localConfig()
	config.RequestTimeout = react.Duration(time.Minute)
	after := make(chan error, 1)
	harness, err := compose(t, config, Register(Options().
		WithHandlers(NewHandler(func(native fiberext.Context) error {
			err := native.Next()
			after <- native.Context().Err()
			return err
		})).
		WithControllers(static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }))))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}

	harness.call(t, http.MethodGet, "/ping", "").expect(t, http.StatusOK, "pong")
	if err := <-after; err != nil {
		t.Fatalf("context after the pipeline = %v, want it still live", err)
	}
}

// BenchmarkPipelineServesARequest measures one request through a global
// middleware, a guard, a global interceptor and the handler, without the
// network: the allocations are the server's and fiber's.
func BenchmarkPipelineServesARequest(b *testing.B) {
	pass := MiddlewareFunc(func(ctx context.Context, request IRequest, next Next) (IResponse, error) { return next(ctx) })
	harness := mustCompose(b, Options().
		WithMiddlewares(Middleware("Pass", nil, value[IMiddleware](pass))).
		WithInterceptors(Interceptor("Wrap", nil, value[IInterceptor](InterceptorFunc(pass)))).
		WithControllers(Controller("Ping", nil, value[IController](&controller{resources: []*Resource{
			NewResource("/ping").
				WithGuards(GuardFunc(func(context.Context, IRequest) (bool, error) { return true, nil })).
				WithEndpoint(Get(func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil })),
		}}))))
	handler := harness.server.running().app.Handler()
	native := &fasthttp.RequestCtx{}
	native.Request.SetRequestURI("/ping")
	b.ReportAllocs()
	for b.Loop() {
		handler(native)
		if native.Response.StatusCode() != http.StatusOK {
			b.Fatalf("status = %d, want 200", native.Response.StatusCode())
		}
		native.Response.Reset()
		native.Request.ResetUserValues()
	}
}

// publicKey marks a resource or an endpoint a global guard lets through.
type publicKey struct{}

func TestGlobalGuardsRunBeforeTheResourceAndEndpointGuards(t *testing.T) {
	trace := &trace{}
	guard := func(name string) GuardFunc {
		return func(context.Context, IRequest) (bool, error) {
			trace.add(name)
			return true, nil
		}
	}
	harness := mustCompose(t, Options().
		WithGuards(Guard("First", nil, value[IGuard](guard("global:1"))), Guard("Second", nil, value[IGuard](guard("global:2")))).
		WithControllers(Controller("Orders", nil, value[IController](&controller{resources: []*Resource{
			NewResource("/orders").WithGuards(guard("resource")).
				WithEndpoint(Get(func(context.Context, IRequest) (IResponse, error) { return OK("orders"), nil }).WithGuards(guard("endpoint"))),
		}}))))

	harness.call(t, http.MethodGet, "/orders", "").expect(t, http.StatusOK, "orders")
	if want := []string{"global:1", "global:2", "resource", "endpoint"}; !slices.Equal(trace.all(), want) {
		t.Fatalf("guards ran %v, want %v", trace.all(), want)
	}
}

func TestGlobalGuardsProtectEveryControllerUnlessMarkedPublic(t *testing.T) {
	authenticated := GuardFunc(func(_ context.Context, request IRequest) (bool, error) {
		if request.Operation().Value(publicKey{}) == true || request.Resource().Value(publicKey{}) == true {
			return true, nil
		}
		if request.Header("Authorization") == "" {
			return false, Unauthorized("")
		}
		return true, nil
	})
	answer := func(context.Context, IRequest) (IResponse, error) { return OK("ok"), nil }
	harness := mustCompose(t, Options().
		WithGuards(Guard("Authenticated", nil, value[IGuard](authenticated))).
		WithControllers(Controller("Articles", nil, value[IController](&controller{resources: []*Resource{
			NewResource("/articles").
				WithEndpoint(Get(answer).WithValue(publicKey{}, true)).
				WithEndpoint(Post(answer)),
			NewResource("/health").WithValue(publicKey{}, true).WithEndpoint(Get(answer)),
			NewResource("/admin").WithEndpoint(Get(answer)),
		}}))))

	unauthorized := `{"statusCode":401,"message":"Unauthorized"}`
	harness.call(t, http.MethodGet, "/articles", "").expect(t, http.StatusOK, "ok")
	harness.call(t, http.MethodHead, "/articles", "").expect(t, http.StatusOK, "")
	harness.call(t, http.MethodGet, "/health", "").expect(t, http.StatusOK, "ok")
	harness.call(t, http.MethodPost, "/articles", "x").expect(t, http.StatusUnauthorized, unauthorized)
	harness.call(t, http.MethodGet, "/admin", "").expect(t, http.StatusUnauthorized, unauthorized)
	harness.call(t, http.MethodGet, "/admin", "", "Authorization", "Bearer token").expect(t, http.StatusOK, "ok")
}

func TestPanicsAreLoggedWithTheirStackButAnsweredWithout(t *testing.T) {
	var caught error
	harness := mustCompose(t, Options().WithControllers(
		static("Panicking", MethodGet, NewResource("/panicking"), func(context.Context, IRequest) (IResponse, error) {
			panic("controller broke")
		}),
		Controller("Filtered", nil, value[IController](&controller{resources: []*Resource{
			NewResource("/filtered").
				WithFilters(FilterFunc(func(_ context.Context, _ IRequest, err error) IResponse {
					caught = err
					return nil
				})).
				WithEndpoint(Get(func(context.Context, IRequest) (IResponse, error) { panic("filtered broke") })),
		}})),
	))

	for _, path := range []string{"/panicking", "/filtered"} {
		reply := harness.call(t, http.MethodGet, path, "")
		reply.expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
		if strings.Contains(reply.body, "goroutine") || strings.Contains(reply.body, "broke") {
			t.Fatalf("%s answered %q, which reveals the panic", path, reply.body)
		}
	}
	logged := harness.logger.logged()
	if len(logged) != 2 {
		t.Fatalf("logged %q, want both panics", logged)
	}
	for _, entry := range logged {
		if !strings.Contains(entry, "panicked:") || !strings.Contains(entry, "goroutine ") || !strings.Contains(entry, "rest.pipeline_test.go") {
			t.Fatalf("logged %q, want the panic with the stack of the panicking handler", entry)
		}
	}
	panicked, ok := errors.AsType[*PanicError](caught)
	if !ok || !errors.Is(caught, ErrPanic) || panicked.Value != "filtered broke" || len(panicked.Stack) == 0 {
		t.Fatalf("the filter caught %v, want a *PanicError of ErrPanic with the value and the stack", caught)
	}
	if strings.Contains(caught.Error(), "goroutine") {
		t.Fatalf("the panic's text %q holds the stack", caught.Error())
	}
}

func TestPanicsOutsideThePipelineAreLoggedWithTheirStack(t *testing.T) {
	harness := mustCompose(t, Options().WithHandlers(NewHandler(func(fiberext.Context) error { panic("handler broke") })))

	reply := harness.call(t, http.MethodGet, "/anything", "")
	reply.expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	if logged := harness.logger.logged(); len(logged) != 1 || !strings.Contains(logged[0], "handler broke") || !strings.Contains(logged[0], "rest.pipeline_test.go") {
		t.Fatalf("logged %q, want the panic with the stack of the panicking handler", logged)
	}
}
