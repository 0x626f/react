package rest

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"
)

func deferredHarness(t *testing.T, handle HandlerFunc) *harness {
	t.Helper()
	return mustCompose(t, Options().WithPrefix("/api").WithDeferredStart().WithControllers(
		static("Ping", MethodGet, NewResource("/ping/{name}"), handle),
	))
}

func echo(_ context.Context, request IRequest) (IResponse, error) {
	return OK(request.Param("name")), nil
}

func TestDeferredServerDoesNotListenUntilStarted(t *testing.T) {
	harness := deferredHarness(t, echo)
	server := harness.server
	if server.Address() != nil {
		t.Fatalf("address before start = %v, want nil", server.Address())
	}
	if err := server.Probe(t.Context()); !errors.Is(err, ErrServer) {
		t.Fatalf("probe before start = %v, want ErrServer", err)
	}
	if routes := server.Routes(); len(routes) != 2 || routes[0].Path != "/api/ping/{name}" {
		t.Fatalf("routes before start = %v, want the GET and HEAD of the route", routes)
	}
	if err := server.Shutdown(t.Context()); err != nil {
		t.Fatalf("stop before start = %v, want nil", err)
	}
	if err := server.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := server.Probe(t.Context()); err != nil {
		t.Fatalf("probe while serving = %v, want nil", err)
	}
	harness.call(t, http.MethodGet, "/api/ping/a", "").expect(t, http.StatusOK, "a")
	if err := server.Start(); !errors.Is(err, ErrServer) {
		t.Fatalf("second start = %v, want ErrServer", err)
	}
}

func TestDeferredServerStopsAndStartsAgain(t *testing.T) {
	harness := deferredHarness(t, echo)
	server := harness.server
	for round := range 3 {
		if err := server.Start(); err != nil {
			t.Fatalf("round %d: start: %v", round, err)
		}
		address := server.Address().String()
		harness.call(t, http.MethodGet, "/api/ping/x", "").expect(t, http.StatusOK, "x")
		if err := server.Shutdown(t.Context()); err != nil {
			t.Fatalf("round %d: stop: %v", round, err)
		}
		if server.Address() != nil {
			t.Fatalf("round %d: address after stop = %v, want nil", round, server.Address())
		}
		if connection, err := net.DialTimeout("tcp", address, 200*time.Millisecond); err == nil {
			connection.Close()
			t.Fatalf("round %d: %s still accepts connections after stop", round, address)
		}
		if err := server.Probe(t.Context()); !errors.Is(err, ErrServer) {
			t.Fatalf("round %d: probe after stop = %v, want ErrServer", round, err)
		}
	}
}

// A stop drains the requests of its serving, and the next serving counts its
// own requests: a request that outlived the abort wait cannot unbalance it.
func TestDeferredServersCountEachServingsRequestsAlone(t *testing.T) {
	started, release := make(chan struct{}, 2), make(chan struct{})
	harness := deferredHarness(t, func(ctx context.Context, request IRequest) (IResponse, error) {
		started <- struct{}{}
		<-release
		return OK(request.Param("name")), nil
	})
	server := harness.server
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	first := server.running()
	replies := make(chan reply, 1)
	go func() { replies <- harness.call(t, http.MethodGet, "/api/ping/slow", "") }()
	<-started
	stopped := make(chan error, 1)
	go func() { stopped <- server.Shutdown(t.Context()) }()
	eventually(t, first.stopping.Load)
	close(release)
	(<-replies).expect(t, http.StatusOK, "slow")
	if err := <-stopped; err != nil {
		t.Fatalf("stop = %v, want nil", err)
	}
	if err := server.Start(); err != nil {
		t.Fatalf("start after a drained stop: %v", err)
	}
	second := server.running()
	if second == first {
		t.Fatal("the second start reused the first instance")
	}
	second.handlers.mu.Lock()
	running := second.handlers.running
	second.handlers.mu.Unlock()
	if running != 0 {
		t.Fatalf("the new serving counts %d running requests, want 0", running)
	}
}

func TestDeferredServerIsDrainedByTheApplicationOnlyWhileServing(t *testing.T) {
	harness := deferredHarness(t, echo)
	if err := harness.lifecycle.Shutdown(); err != nil {
		t.Fatalf("shutdown of a server that never started: %v", err)
	}
	if got := harness.logger.logged(); len(got) != 0 {
		t.Fatalf("logged %q, want nothing", got)
	}

	harness = deferredHarness(t, echo)
	if err := harness.server.Start(); err != nil {
		t.Fatal(err)
	}
	address := harness.server.Address().String()
	if err := harness.lifecycle.Shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if connection, err := net.DialTimeout("tcp", address, 200*time.Millisecond); err == nil {
		connection.Close()
		t.Fatal("the application shutdown left the started server listening")
	}
}

func TestServerThatStartsWithTheModuleCannotBeStartedAgain(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(static("Ping", MethodGet, NewResource("/ping/{name}"), echo)))
	if err := harness.server.Start(); !errors.Is(err, ErrServer) {
		t.Fatalf("start of a server that listens already = %v, want ErrServer", err)
	}
	if err := harness.server.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := harness.server.Start(); !errors.Is(err, ErrServer) {
		t.Fatalf("start after a stop without WithDeferredStart = %v, want ErrServer", err)
	}
	if harness.server.Address() == nil {
		t.Fatal("a stopped server that started with the module keeps its address")
	}
}

func TestDeferredStartReportsAnAddressItCannotBind(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	_, port, _ := net.SplitHostPort(busy.Addr().String())
	config := localConfig()
	config.Port = mustPort(t, port)
	harness, err := compose(t, config, Register(Options().WithDeferredStart().WithControllers(static("Ping", MethodGet, NewResource("/ping/{name}"), echo))))
	if err != nil {
		t.Fatalf("a deferred server must compose without binding: %v", err)
	}
	if err = harness.server.Start(); !errors.Is(err, ErrServer) {
		t.Fatalf("start on a busy port = %v, want ErrServer", err)
	}
	if harness.server.Address() != nil {
		t.Fatal("a failed start left an address")
	}
}

func mustPort(t *testing.T, port string) uint16 {
	t.Helper()
	var value uint16
	for _, digit := range port {
		value = value*10 + uint16(digit-'0')
	}
	return value
}
