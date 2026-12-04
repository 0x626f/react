package rest

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

const (
	usersToken     gioc.Token = "UsersController"
	directoryToken gioc.Token = "UserDirectory"
)

// directory is a service the users controller injects from another module.
type directory struct{ names map[string]string }

// usersController serves a user (GET, DELETE) and the user's preferences
// (GET), through the directory.
type usersController struct {
	directory *directory
}

func newUsersController(values gioc.Injections) (IController, error) {
	return &usersController{directory: gioc.MustResolve[*directory](directoryToken, values)}, nil
}

func (controller *usersController) Resources() []*Resource {
	return []*Resource{
		NewResource("/users/{id}").
			WithEndpoint(Get(controller.find)).
			WithEndpoint(Delete(controller.remove)),
		NewResource("/users/{id}/preferences").WithEndpoint(Get(controller.preferences)),
	}
}

// name is the name of the user the request names.
func (controller *usersController) name(request IRequest) (string, error) {
	name, ok := controller.directory.names[request.Param("id")]
	if !ok {
		return "", NotFound("no such user")
	}
	return name, nil
}

func (controller *usersController) find(_ context.Context, request IRequest) (IResponse, error) {
	name, err := controller.name(request)
	if err != nil {
		return nil, err
	}
	return OK(map[string]string{"name": name}), nil
}

func (controller *usersController) remove(_ context.Context, request IRequest) (IResponse, error) {
	if _, err := controller.name(request); err != nil {
		return nil, err
	}
	return NoContent(), nil
}

func (controller *usersController) preferences(_ context.Context, request IRequest) (IResponse, error) {
	name, err := controller.name(request)
	if err != nil {
		return nil, err
	}
	return OK(map[string]string{"theme": "dark", "owner": name}), nil
}

func TestRegisterServesControllersThatInjectImportedServices(t *testing.T) {
	directoryModule := gioc.NewModule("DirectoryModule").Provide(
		gioc.ValueProvider(directoryToken, &directory{names: map[string]string{"7": "Ada"}}, true),
	)
	harness := mustCompose(t, Options().WithPrefix("/api").WithControllers(
		Controller(usersToken, []gioc.Token{directoryToken}, newUsersController),
	), directoryModule)

	harness.call(t, http.MethodGet, "/api/users/7", "").expect(t, http.StatusOK, `{"name":"Ada"}`)
	harness.call(t, http.MethodDelete, "/api/users/7", "").expect(t, http.StatusNoContent, "")
	harness.call(t, http.MethodGet, "/api/users/7/preferences", "").expect(t, http.StatusOK, `{"owner":"Ada","theme":"dark"}`)
	harness.call(t, http.MethodGet, "/api/users/8", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"no such user"}`)
	want := []Route{
		{Method: http.MethodDelete, Path: "/api/users/{id}"},
		{Method: http.MethodGet, Path: "/api/users/{id}"},
		{Method: http.MethodHead, Path: "/api/users/{id}"},
		{Method: http.MethodGet, Path: "/api/users/{id}/preferences"},
		{Method: http.MethodHead, Path: "/api/users/{id}/preferences"},
	}
	if routes := harness.server.Routes(); !slices.Equal(routes, want) {
		t.Fatalf("routes = %v, want %v", routes, want)
	}
}

func TestRegisterNilOptionsComposeAServerWithoutRoutes(t *testing.T) {
	harness, err := compose(t, localConfig(), Register(nil))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	if routes := harness.server.Routes(); len(routes) != 0 {
		t.Fatalf("routes = %v, want none", routes)
	}
	harness.call(t, http.MethodGet, "/anything", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"Not Found"}`)
}

func TestRegisterDoesNotAliasTheOptions(t *testing.T) {
	options := Options().WithControllers(static("Hello", MethodGet, NewResource("/hello"), func(context.Context, IRequest) (IResponse, error) {
		return OK("hello"), nil
	}))
	module := Register(options)
	options.WithPrefix("/later").WithControllers(static("Late", MethodGet, NewResource("/late"), nil))

	harness, err := compose(t, localConfig(), module)
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	harness.call(t, http.MethodGet, "/hello", "").expect(t, http.StatusOK, "hello")
	want := []Route{{Method: http.MethodGet, Path: "/hello"}, {Method: http.MethodHead, Path: "/hello"}}
	if routes := harness.server.Routes(); !slices.Equal(routes, want) {
		t.Fatalf("routes = %v, want only %v", routes, want)
	}
}

func TestRegisterTwiceInOneContainerIsADuplicateModule(t *testing.T) {
	if _, err := compose(t, localConfig(), Register(nil), Register(nil)); !errors.Is(err, gioc.ErrDuplicateModule) {
		t.Fatalf("compose = %v, want gioc.ErrDuplicateModule", err)
	}
}

func TestRegisterRejectsInvalidRegistrations(t *testing.T) {
	answer := func(context.Context, IRequest) (IResponse, error) { return NoContent(), nil }
	cases := []struct {
		name    string
		options *RegisterOptions
		config  *Config
		want    error
	}{
		{"empty token", Options().WithControllers(static("", MethodGet, NewResource("/a"), answer)), localConfig(), ErrRegistration},
		{"server token", Options().WithControllers(static(ServerToken, MethodGet, NewResource("/a"), answer)), localConfig(), ErrRegistration},
		{"config token", Options().WithControllers(static(ConfigToken, MethodGet, NewResource("/a"), answer)), localConfig(), ErrRegistration},
		{"injected logger token", Options().WithMiddlewares(Middleware(react.LoggerToken, nil, func(gioc.Injections) (IMiddleware, error) { return nil, nil })), localConfig(), ErrRegistration},
		{"nil constructor", Options().WithMiddlewares(Middleware("Middleware", nil, nil)), localConfig(), ErrRegistration},
		{"nil provider", Options().WithInterceptors(nil), localConfig(), ErrRegistration},
		{"nil guard provider", Options().WithGuards(nil), localConfig(), ErrRegistration},
		{"nil guard constructor result", Options().WithGuards(Guard("Guard", nil, value[IGuard](nil))), localConfig(), ErrRegistration},
		{"empty injection", Options().WithInterceptors(Interceptor("Interceptor", []gioc.Token{""}, value[IInterceptor](InterceptorFunc(nil)))), localConfig(), ErrRegistration},
		{"duplicate token", Options().WithControllers(static("Same", MethodGet, NewResource("/a"), answer), static("Same", MethodGet, NewResource("/b"), answer)), localConfig(), ErrRegistration},
		{"prefix without slash", Options().WithPrefix("api"), localConfig(), ErrRegistration},
		{"prefix with trailing slash", Options().WithPrefix("/api/"), localConfig(), ErrRegistration},
		{"nil handler", Options().WithHandlers(nil), localConfig(), ErrRegistration},
		{"nil fiber handler", Options().WithHandlers(NewHandler(nil)), localConfig(), ErrRegistration},
		{"credentials with every origin", Options().WithHandlers(CORS(NewCORSConfig().WithAllowCredentials(true))), localConfig(), ErrRegistration},
		{"malformed origin", Options().WithHandlers(CORS(NewCORSConfig().WithAllowOrigins("shop.example"))), localConfig(), ErrRegistration},
		{"negative HSTS", Options().WithHandlers(Helmet(NewHelmetConfig().WithStrictTransportSecurity(-time.Second, false, false))), localConfig(), ErrRegistration},
		{"HSTS preload without subdomains", Options().WithHandlers(Helmet(NewHelmetConfig().WithStrictTransportSecurity(time.Hour, true, true))), localConfig(), ErrRegistration},
		{"nil constructor result", Options().WithControllers(Controller("Nil", nil, value[IController](nil))), localConfig(), ErrRegistration},
		{"nil resource", Options().WithControllers(static("NilResource", MethodGet, nil, answer)), localConfig(), ErrRoute},
		{"no resources", Options().WithControllers(Controller("NoResources", nil, value[IController](&controller{}))), localConfig(), ErrRoute},
		{"resource twice", Options().WithControllers(Controller("Twice", nil, func(gioc.Injections) (IController, error) {
			resource := NewResource("/a").WithEndpoint(Get(answer))
			return &controller{resources: []*Resource{resource, resource}}, nil
		})), localConfig(), ErrRoute},
		{"malformed path", Options().WithControllers(static("Malformed", MethodGet, NewResource("/users/{id"), answer)), localConfig(), ErrRoute},
		{"fiber syntax", Options().WithControllers(static("FiberSyntax", MethodGet, NewResource("/users/:id"), answer)), localConfig(), ErrRoute},
		{"unknown constraint", Options().WithControllers(static("Constraint", MethodGet, NewResource("/users/{id:number}"), answer)), localConfig(), ErrRoute},
		{"same pattern with other names", Options().WithControllers(static("ById", MethodGet, NewResource("/users/{id}"), answer), static("ByName", MethodGet, NewResource("/users/{name}"), answer)), localConfig(), ErrRoute},
		{"prefix with a parameter", Options().WithPrefix("/tenants/{tenant}"), localConfig(), ErrRegistration},
		{"relative path", Options().WithControllers(static("Relative", MethodGet, NewResource("users"), answer)), localConfig(), ErrRoute},
		{"no endpoint", Options().WithControllers(Controller("NoEndpoint", nil, value[IController](&controller{resources: []*Resource{NewResource("/a")}}))), localConfig(), ErrRoute},
		{"nil endpoint", Options().WithControllers(Controller("NilEndpoint", nil, value[IController](&controller{resources: []*Resource{NewResource("/a").WithEndpoint(nil)}}))), localConfig(), ErrRoute},
		{"unknown method", Options().WithControllers(static("Unknown", "FETCH", NewResource("/a"), answer)), localConfig(), ErrRoute},
		{"method twice", Options().WithControllers(Controller("MethodTwice", nil, value[IController](&controller{resources: []*Resource{NewResource("/a").WithEndpoint(Get(answer)).WithEndpoint(Get(answer))}}))), localConfig(), ErrRoute},
		{"nil handler", Options().WithControllers(static("NilHandler", MethodGet, NewResource("/a"), nil)), localConfig(), ErrRoute},
		{"nil method value", Options().WithControllers(static("NilMethodValue", MethodGet, NewResource("/a"), HandlerFunc(nil))), localConfig(), ErrRoute},
		{"nil endpoint middleware", Options().WithControllers(Controller("NilEndpointMiddleware", nil, value[IController](&controller{resources: []*Resource{NewResource("/a").WithEndpoint(Get(answer).WithMiddlewares(nil))}}))), localConfig(), ErrRoute},
		{"nil endpoint guard", Options().WithControllers(Controller("NilEndpointGuard", nil, value[IController](&controller{resources: []*Resource{NewResource("/a").WithEndpoint(Get(answer).WithGuards(nil))}}))), localConfig(), ErrRoute},
		{"nil endpoint interceptor", Options().WithControllers(Controller("NilEndpointInterceptor", nil, value[IController](&controller{resources: []*Resource{NewResource("/a").WithEndpoint(Get(answer).WithInterceptors(InterceptorFunc(nil)))}}))), localConfig(), ErrRoute},
		{"nil endpoint filter", Options().WithControllers(Controller("NilEndpointFilter", nil, value[IController](&controller{resources: []*Resource{NewResource("/a").WithEndpoint(Get(answer).WithFilters(nil))}}))), localConfig(), ErrRoute},
		{"equally specific routes", Options().WithControllers(static("Ints", MethodGet, NewResource("/a/{id:int}"), answer), static("Alphas", MethodGet, NewResource("/a/{name:alpha}"), answer)), localConfig(), ErrRoute},
		{"optional and required parameter", Options().WithControllers(static("Optional", MethodGet, NewResource("/a/{id?}"), answer), static("Required", MethodGet, NewResource("/a/{id}"), answer)), localConfig(), ErrRoute},
		{"conflicting routes", Options().WithControllers(static("First", MethodGet, NewResource("/a"), answer), Controller("Second", nil, value[IController](&controller{resources: []*Resource{NewResource("/a").WithEndpoint(Post(answer)).WithEndpoint(Get(answer))}}))), localConfig(), ErrRoute},
		{"head route shadowed by the one fiber adds for a get", Options().WithControllers(static("Get", MethodGet, NewResource("/users/{id}"), answer), static("Head", MethodHead, NewResource("/users/{uid}"), answer)), localConfig(), ErrRoute},
		{"routes that differ in case", Options().WithControllers(static("Lower", MethodGet, NewResource("/users/me"), answer), static("Upper", MethodGet, NewResource("/Users/ME"), answer)), localConfig(), ErrRoute},
		{"nil middleware", Options().WithControllers(static("NilMiddleware", MethodGet, NewResource("/a").WithMiddlewares(MiddlewareFunc(nil)), answer)), localConfig(), ErrRoute},
		{"nil guard", Options().WithControllers(static("NilGuard", MethodGet, NewResource("/a").WithGuards(nil), answer)), localConfig(), ErrRoute},
		{"nil interceptor", Options().WithControllers(static("NilInterceptor", MethodGet, NewResource("/a").WithInterceptors(InterceptorFunc(nil)), answer)), localConfig(), ErrRoute},
		{"nil filter", Options().WithControllers(static("NilFilter", MethodGet, NewResource("/a").WithFilters(nil), answer)), localConfig(), ErrRoute},
		{"zero handler", Options().WithHandlers(&Handler{}), localConfig(), ErrRegistration},
		{"zero provider", Options().WithControllers(&Provider[IController]{}), localConfig(), ErrRegistration},
		{"nil config", Options(), nil, ErrConfig},
		{"invalid config", Options(), &Config{Host: "127.0.0.1", BodyLimit: -1}, ErrConfig},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := compose(t, test.config, Register(test.options))
			if !errors.Is(err, test.want) {
				t.Fatalf("compose error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestRegisterReportsEveryInvalidRegistration(t *testing.T) {
	_, err := compose(t, localConfig(), Register(Options().WithPrefix("api").WithControllers(nil, static("", MethodGet, NewResource("/a"), nil))))
	if !errors.Is(err, ErrRegistration) {
		t.Fatalf("compose error = %v, want ErrRegistration", err)
	}
	for _, part := range []string{`prefix "api"`, "a nil controller provider", "a provider needs a token"} {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("compose error = %v, want it to mention %s", err, part)
		}
	}
}

func TestRegisterFailsWhenTheAddressIsTaken(t *testing.T) {
	first := mustCompose(t, Options())
	port := uint16(first.server.Address().(*net.TCPAddr).Port)
	_, err := compose(t, &Config{Host: "127.0.0.1", Port: port}, Register(Options()))
	if !errors.Is(err, ErrServer) {
		t.Fatalf("compose error = %v, want ErrServer", err)
	}
}
