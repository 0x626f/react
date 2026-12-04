package rest

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
)

func TestServerShutdownDrainsOpenRequests(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	harness := mustCompose(t, Options().WithControllers(
		static("Slow", MethodGet, NewResource("/slow"), func(ctx context.Context, _ IRequest) (IResponse, error) {
			close(started)
			<-release
			return OK("done"), ctx.Err()
		}),
	))
	if err := harness.server.Probe(t.Context()); err != nil {
		t.Fatalf("probe while serving = %v, want nil", err)
	}

	replies := make(chan reply, 1)
	go func() { replies <- harness.call(t, http.MethodGet, "/slow", "") }()
	<-started
	stopped := make(chan error, 1)
	go func() { stopped <- harness.server.Shutdown(t.Context()) }()
	close(release)

	(<-replies).expect(t, http.StatusOK, "done")
	if err := <-stopped; err != nil {
		t.Fatalf("shutdown = %v, want nil", err)
	}
	if err := harness.server.Probe(t.Context()); !errors.Is(err, ErrServer) {
		t.Fatalf("probe after shutdown = %v, want ErrServer", err)
	}
	if err := harness.server.Shutdown(t.Context()); err != nil {
		t.Fatalf("second shutdown = %v, want the first result, nil", err)
	}
}

func TestServerShutdownEndsTheContextOfRequestsThatOutliveTheDrain(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan error, 1)
	harness := mustCompose(t, Options().WithControllers(
		static("Stuck", MethodGet, NewResource("/stuck"), func(ctx context.Context, _ IRequest) (IResponse, error) {
			close(started)
			<-ctx.Done()
			canceled <- ctx.Err()
			return nil, ctx.Err()
		}),
	))

	go func() {
		request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+harness.server.Address().String()+"/stuck", nil)
		if response, err := http.DefaultClient.Do(request); err == nil {
			response.Body.Close()
		}
	}()
	<-started
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := harness.server.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown = %v, want the drain's deadline", err)
	}
	if err := <-canceled; !errors.Is(err, context.Canceled) {
		t.Fatalf("request context = %v, want canceled", err)
	}
}

func TestServerRunsAndStopsWithTheApplication(t *testing.T) {
	var server *Server
	capture := gioc.FactoryProvider("ServerCapture", gioc.NewFactory(gioc.Inject(ServerToken), gioc.Singleton, func(values gioc.Injections) (*Server, error) {
		server = ResolveServer(values)
		return server, nil
	}), false)
	root := gioc.NewModule("ShopModule").
		Import(application.Register(application.Options().WithName("shop").WithContext(t.Context()))).
		Import(observability.LoggerModule()).
		Import(gioc.NewModule("ShopConfigModule").Global().Provide(
			ProvideConfig(localConfig()),
			gioc.ValueProvider(react.LoggerConfigToken, &observability.LoggerConfig{}, true),
		)).
		Import(Register(Options().WithControllers(
			static("Health", MethodGet, NewResource("/health"), func(context.Context, IRequest) (IResponse, error) { return OK("ok"), nil }),
		))).
		Provide(capture)
	process, err := application.Setup(root)
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	harness := &harness{server: server}
	harness.call(t, http.MethodGet, "/health", "").expect(t, http.StatusOK, "ok")

	if err := process.Shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if err := server.Probe(t.Context()); !errors.Is(err, ErrServer) {
		t.Fatalf("probe after the application ended = %v, want ErrServer", err)
	}
}

func TestServerClosesWithTheApplicationContextWhenShutdownHooksAreDisabled(t *testing.T) {
	var server *Server
	capture := gioc.FactoryProvider("ServerCapture", gioc.NewFactory(gioc.Inject(ServerToken), gioc.Singleton, func(values gioc.Injections) (*Server, error) {
		server = ResolveServer(values)
		return server, nil
	}), false)
	ctx, end := context.WithCancel(t.Context())
	defer end()
	root := gioc.NewModule("ShopModule").
		Import(application.Register(application.Options().WithName("shop").WithContext(ctx).WithShutdownHooks(false))).
		Import(observability.LoggerModule()).
		Import(gioc.NewModule("ShopConfigModule").Global().Provide(
			ProvideConfig(localConfig()),
			gioc.ValueProvider(react.LoggerConfigToken, &observability.LoggerConfig{}, true),
		)).
		Import(Register(Options().WithControllers(
			static("Health", MethodGet, NewResource("/health"), func(context.Context, IRequest) (IResponse, error) { return OK("ok"), nil }),
		))).
		Provide(capture)
	if _, err := application.Setup(root); err != nil {
		t.Fatalf("setup: %v", err)
	}
	harness := &harness{server: server}
	harness.call(t, http.MethodGet, "/health", "").expect(t, http.StatusOK, "ok")

	end()
	eventually(t, func() bool { return errors.Is(server.Probe(t.Context()), ErrServer) })
	if connection, err := net.Dial("tcp", server.Address().String()); err == nil {
		connection.Close()
		t.Fatal("the listener accepts connections after the application context ended")
	}
}

func TestServerRoutesListTheHeadRoutesFiberAddsForGetRoutes(t *testing.T) {
	answer := func(context.Context, IRequest) (IResponse, error) { return OK("ok"), nil }
	harness := mustCompose(t, Options().WithControllers(
		static("Users", MethodGet, NewResource("/users/{id}"), answer),
		static("Files", MethodGet, NewResource("/files").WithEndpoint(Endpoint(MethodHead, answer)), answer),
	))

	harness.call(t, http.MethodHead, "/users/1", "").expect(t, http.StatusOK, "")
	want := []Route{
		{Method: http.MethodGet, Path: "/files"},
		{Method: http.MethodHead, Path: "/files"},
		{Method: http.MethodGet, Path: "/users/{id}"},
		{Method: http.MethodHead, Path: "/users/{id}"},
	}
	if routes := harness.server.Routes(); !slices.Equal(routes, want) {
		t.Fatalf("routes = %v, want %v", routes, want)
	}
}
