package rest

import (
	"testing"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/gioc"
)

func TestOptionsDefaultsAreEmpty(t *testing.T) {
	options := Options()
	if options.prefix != "" || options.controllers != nil || options.middlewares != nil ||
		options.guards != nil || options.interceptors != nil || options.handlers != nil {
		t.Fatalf("Options() = %+v, want every property empty", options)
	}
}

func TestOptionsBuildersReturnTheOptionsAndAppendOrReplace(t *testing.T) {
	options := Options()
	controller := Controller("A", nil, value[IController](nil))
	middleware := Middleware("B", nil, value[IMiddleware](nil))
	guard := Guard("C", nil, value[IGuard](nil))
	interceptor := Interceptor("D", nil, value[IInterceptor](nil))
	handler := NewHandler(func(native fiberext.Context) error { return native.Next() })

	chained := options.
		WithPrefix("/v1").WithPrefix("/v2").
		WithControllers(controller).WithControllers(controller).
		WithMiddlewares(middleware).WithMiddlewares(middleware).
		WithGuards(guard).WithGuards(guard).
		WithInterceptors(interceptor).WithInterceptors(interceptor).
		WithHandlers(handler).WithHandlers(handler)

	if chained != options {
		t.Fatal("the With methods returned other options")
	}
	if options.prefix != "/v2" {
		t.Fatalf("prefix = %q, want the replacing /v2", options.prefix)
	}
	for name, count := range map[string]int{
		"controllers":  len(options.controllers),
		"middlewares":  len(options.middlewares),
		"guards":       len(options.guards),
		"interceptors": len(options.interceptors),
		"handlers":     len(options.handlers),
	} {
		if count != 2 {
			t.Fatalf("%s = %d entries, want 2 appended", name, count)
		}
	}
}

func TestProvidersCopyTheirInjections(t *testing.T) {
	injections := []gioc.Token{"Users"}
	provider := Middleware("Audit", injections, value[IMiddleware](nil))
	injections[0] = "Changed"

	if provider.injections[0] != "Users" {
		t.Fatalf("provider injections = %v, want the values given", provider.injections)
	}
}
