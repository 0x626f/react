package rest

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/0x626f/gioc"
)

func TestEndpointStagesWrapTheResourcesInNestOrder(t *testing.T) {
	trace := &trace{}
	stage := func(name string) MiddlewareFunc {
		return func(ctx context.Context, _ IRequest, next Next) (IResponse, error) {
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
		WithGuards(guard("resource-guard")).
		WithInterceptors(InterceptorFunc(stage("resource-interceptor"))).
		WithEndpoint(Get(func(context.Context, IRequest) (IResponse, error) {
			trace.add("handler")
			return OK("orders"), nil
		}).
			WithMiddlewares(stage("endpoint-middleware")).
			WithGuards(guard("endpoint-guard")).
			WithInterceptors(InterceptorFunc(stage("endpoint-interceptor"))))
	harness := mustCompose(t, Options().
		WithMiddlewares(Middleware("Global", nil, value[IMiddleware](stage("global-middleware")))).
		WithInterceptors(Interceptor("GlobalInterceptor", nil, value[IInterceptor](InterceptorFunc(stage("global-interceptor"))))).
		WithControllers(Controller("Orders", nil, value[IController](&controller{resources: []*Resource{resource}}))))

	harness.call(t, http.MethodGet, "/orders", "").expect(t, http.StatusOK, "orders")
	want := []string{
		"global-middleware:before", "resource-middleware:before", "endpoint-middleware:before",
		"resource-guard", "endpoint-guard",
		"global-interceptor:before", "resource-interceptor:before", "endpoint-interceptor:before",
		"handler",
		"endpoint-interceptor:after", "resource-interceptor:after", "global-interceptor:after",
		"endpoint-middleware:after", "resource-middleware:after", "global-middleware:after",
	}
	if stages := trace.all(); !slices.Equal(stages, want) {
		t.Fatalf("stages = %q, want %q", stages, want)
	}
}

func TestEndpointEnhancersApplyToTheirMethodOnly(t *testing.T) {
	deny := GuardFunc(func(context.Context, IRequest) (bool, error) { return false, nil })
	tag := MiddlewareFunc(func(ctx context.Context, request IRequest, next Next) (IResponse, error) {
		request.Native().Set("X-Tagged", "yes")
		return next(ctx)
	})
	handler := func(context.Context, IRequest) (IResponse, error) { return OK("done"), nil }
	harness := mustCompose(t, Options().WithControllers(
		Controller("Items", nil, value[IController](&controller{resources: []*Resource{
			NewResource("/items").
				WithEndpoint(Get(handler)).
				WithEndpoint(Delete(handler).WithGuards(deny)).
				WithEndpoint(Endpoint(MethodPost, handler).WithMiddlewares(tag)),
		}})),
	))

	harness.call(t, http.MethodGet, "/items", "").expect(t, http.StatusOK, "done")
	harness.call(t, http.MethodDelete, "/items", "").expect(t, http.StatusForbidden, `{"statusCode":403,"message":"Forbidden"}`)
	for method, want := range map[string]string{http.MethodGet: "", http.MethodPost: "yes"} {
		if got := harness.call(t, method, "/items", "").header.Get("X-Tagged"); got != want {
			t.Fatalf("%s X-Tagged = %q, want %q", method, got, want)
		}
	}
}

func TestEndpointFiltersAnswerBeforeTheResourcesAndOnlyForTheirMethod(t *testing.T) {
	errMissing := errors.New("missing")
	filter := func(message string) FilterFunc {
		return func(_ context.Context, _ IRequest, err error) IResponse {
			if errors.Is(err, errMissing) {
				return NotFound(message).Response()
			}
			return nil
		}
	}
	fail := func(context.Context, IRequest) (IResponse, error) { return nil, errMissing }
	harness := mustCompose(t, Options().WithControllers(
		Controller("Items", nil, value[IController](&controller{resources: []*Resource{
			NewResource("/items").
				WithFilters(filter("resource filter")).
				WithEndpoint(Get(fail).WithFilters(filter("endpoint filter"))).
				WithEndpoint(Delete(fail)),
		}})),
	))

	harness.call(t, http.MethodGet, "/items", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"endpoint filter"}`)
	harness.call(t, http.MethodDelete, "/items", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"resource filter"}`)
}

func TestResourcesOfOnePathWithDifferentMethodsTakeDifferentEnhancers(t *testing.T) {
	deny := GuardFunc(func(context.Context, IRequest) (bool, error) { return false, nil })
	handler := func(context.Context, IRequest) (IResponse, error) { return OK("done"), nil }
	harness := mustCompose(t, Options().WithControllers(
		Controller("Items", nil, value[IController](&controller{resources: []*Resource{
			NewResource("/items").WithEndpoint(Get(handler)),
			NewResource("/items").WithGuards(deny).WithEndpoint(Delete(handler)),
		}})),
	))

	harness.call(t, http.MethodGet, "/items", "").expect(t, http.StatusOK, "done")
	harness.call(t, http.MethodDelete, "/items", "").expect(t, http.StatusForbidden, `{"statusCode":403,"message":"Forbidden"}`)
}

func TestEndpointsAreCopiedWhenTheServerMountsThem(t *testing.T) {
	var resource *Resource
	harness := mustCompose(t, Options().WithControllers(
		Controller("Items", nil, func(gioc.Injections) (IController, error) {
			resource = NewResource("/items").WithEndpoint(Get(func(context.Context, IRequest) (IResponse, error) { return OK("done"), nil }))
			return &controller{resources: []*Resource{resource}}, nil
		}),
	))
	resource.WithEndpoint(Delete(func(context.Context, IRequest) (IResponse, error) { return OK("late"), nil }))

	harness.call(t, http.MethodDelete, "/items", "").expect(t, http.StatusMethodNotAllowed, `{"statusCode":405,"message":"Method Not Allowed"}`)
	if methods := resource.Methods(); !slices.Equal(methods, []string{MethodGet, MethodDelete}) {
		t.Fatalf("Methods() = %q, want the endpoints in the order added", methods)
	}
}

func TestMethodConstantsAreNetHTTPs(t *testing.T) {
	for rest, std := range map[string]string{
		MethodGet: http.MethodGet, MethodHead: http.MethodHead, MethodPost: http.MethodPost,
		MethodPut: http.MethodPut, MethodPatch: http.MethodPatch, MethodDelete: http.MethodDelete,
		MethodOptions: http.MethodOptions, MethodConnect: http.MethodConnect, MethodTrace: http.MethodTrace,
	} {
		if rest != std {
			t.Fatalf("constant %q, want %q", rest, std)
		}
	}
	if operation := Patch(nil); operation.Method() != MethodPatch {
		t.Fatalf("Patch method = %q, want PATCH", operation.Method())
	}
}
