package rest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/react"
)

// blocking is a controller of GET /slow that signals started and returns 200
// once release closes, ignoring its context unless honor is set.
func blocking(started, release chan struct{}, honor bool) *Provider[IController] {
	return static("Slow", MethodGet, NewResource("/slow"), func(ctx context.Context, _ IRequest) (IResponse, error) {
		close(started)
		if honor {
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		} else {
			<-release
		}
		return OK("done"), nil
	})
}

// callAsync sends GET path in the background and delivers its reply.
func (harness *harness) callAsync(t *testing.T, path string) <-chan reply {
	replies := make(chan reply, 1)
	go func() { replies <- harness.call(t, http.MethodGet, path, "") }()
	return replies
}

func TestDrainWaitsForPendingRequestsAndRefusesNewOnes(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var others atomic.Int32
	harness := mustCompose(t, Options().WithControllers(
		blocking(started, release, true),
		static("Other", MethodGet, NewResource("/other"), func(context.Context, IRequest) (IResponse, error) {
			others.Add(1)
			return OK("other"), nil
		}),
	))
	slow := harness.callAsync(t, "/slow")
	<-started

	stopped := make(chan error, 1)
	go func() { stopped <- harness.server.Drain() }()
	eventually(t, harness.server.running().stopping.Load)
	request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+harness.server.Address().String()+"/other", nil)
	if response, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(request); err == nil {
		response.Body.Close()
		if response.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("a request after the drain started = %d, want refused or 503", response.StatusCode)
		}
	}
	if err := harness.server.Probe(t.Context()); !errors.Is(err, ErrServer) {
		t.Fatalf("probe while draining = %v, want ErrServer", err)
	}

	close(release)
	(<-slow).expect(t, http.StatusOK, "done")
	if err := <-stopped; err != nil {
		t.Fatalf("drain = %v, want nil after a full drain", err)
	}
	if others.Load() != 0 {
		t.Fatalf("the controller served %d requests after the drain started, want 0", others.Load())
	}
	if err := harness.server.Drain(); err != nil {
		t.Fatalf("second drain = %v, want the first result, nil", err)
	}
}

func TestStoppingServerAnswers503OnOpenConnections(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(
		static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }),
	))
	harness.server.running().stopping.Store(true)

	reply := harness.call(t, http.MethodGet, "/ping", "")
	reply.expect(t, http.StatusServiceUnavailable, `{"statusCode":503,"message":"Server is shutting down"}`)
	if !reply.closed {
		t.Fatal("the 503 kept the connection open, want Connection: close")
	}
}

func TestApplicationShutdownDrainsTheServerBeforeClosingIt(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	harness := mustCompose(t, Options().WithControllers(blocking(started, release, true)))
	slow := harness.callAsync(t, "/slow")
	<-started

	shutdown := make(chan error, 1)
	go func() { shutdown <- harness.lifecycle.Shutdown() }()
	eventually(t, harness.server.running().stopping.Load)
	close(release)

	(<-slow).expect(t, http.StatusOK, "done")
	if err := <-shutdown; err != nil {
		t.Fatalf("lifecycle shutdown = %v, want nil", err)
	}
	if err := harness.server.Probe(t.Context()); !errors.Is(err, ErrServer) {
		t.Fatalf("probe after the application shut down = %v, want ErrServer", err)
	}
	if logged := harness.logger.logged(); len(logged) != 0 {
		t.Fatalf("logged %v, want nothing after a full drain", logged)
	}
}

func TestApplicationShutdownAfterAnEarlierDrainLogsNothingMore(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	config := localConfig()
	config.ShutdownTimeout = react.Duration(10 * time.Millisecond)
	config.AbortTimeout = react.Duration(10 * time.Millisecond)
	harness, err := compose(t, config, Register(Options().WithControllers(blocking(started, release, false))))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	slow := harness.callAsync(t, "/slow")
	<-started

	if err := harness.server.Drain(); !errors.Is(err, ErrAbandoned) {
		t.Fatalf("drain = %v, want ErrAbandoned", err)
	}
	if err := harness.lifecycle.Shutdown(); err != nil {
		t.Fatalf("lifecycle shutdown = %v, want nil", err)
	}
	if logged := harness.logger.logged(); len(logged) != 1 || !strings.Contains(logged[0], "abandoned 1 requests") {
		t.Fatalf("logged %q, want only the drain's abandoned request", logged)
	}
	close(release)
	(<-slow).expect(t, http.StatusOK, "done")
}

func TestRequestTimeoutEndsTheRequestContextWith503(t *testing.T) {
	config := localConfig()
	config.RequestTimeout = react.Duration(20 * time.Millisecond)
	harness, err := compose(t, config, Register(Options().WithControllers(
		static("Wait", MethodGet, NewResource("/wait"), func(ctx context.Context, _ IRequest) (IResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}),
	)))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}

	harness.call(t, http.MethodGet, "/wait", "").expect(t, http.StatusServiceUnavailable, `{"statusCode":503,"message":"Request timed out"}`)
	if logged := harness.logger.logged(); len(logged) != 0 {
		t.Fatalf("logged %v, want nothing for a timed-out request", logged)
	}
}

func TestShutdownReportsRequestsThatIgnoreTheirContext(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	config := localConfig()
	config.AbortTimeout = react.Duration(20 * time.Millisecond)
	harness, err := compose(t, config, Register(Options().WithControllers(blocking(started, release, false))))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	slow := harness.callAsync(t, "/slow")
	<-started

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err = harness.server.Shutdown(ctx)
	if !errors.Is(err, ErrAbandoned) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown = %v, want the drain's deadline and ErrAbandoned", err)
	}
	if logged := strings.Join(harness.logger.logged(), "\n"); !strings.Contains(logged, "abandoned 1 requests") {
		t.Fatalf("logged %q, want the abandoned request", logged)
	}
	if err := harness.server.Close(); !errors.Is(err, ErrAbandoned) {
		t.Fatalf("close after shutdown = %v, want the first stop's ErrAbandoned", err)
	}
	close(release)
	(<-slow).expect(t, http.StatusOK, "done")
}

func TestDrainWaitsForRequestsStillInAGlobalHandler(t *testing.T) {
	inHandler, release := make(chan struct{}), make(chan struct{})
	slowAuth := NewHandler(func(native fiberext.Context) error {
		if native.Path() == "/ping" {
			close(inHandler)
			<-release
		}
		return native.Next()
	})
	harness := mustCompose(t, Options().WithHandlers(slowAuth).WithControllers(
		static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }),
	))
	pending := harness.callAsync(t, "/ping")
	<-inHandler

	stopped := make(chan error, 1)
	go func() { stopped <- harness.server.Drain() }()
	eventually(t, harness.server.running().stopping.Load)
	close(release)
	(<-pending).expect(t, http.StatusOK, "pong")
	if err := <-stopped; err != nil {
		t.Fatalf("drain = %v, want nil after a full drain", err)
	}
}

// blockingError is an error whose text waits for release, so that its
// answer is still being written when the test looks.
type blockingError struct {
	started func()
	release chan struct{}
}

func (err *blockingError) Error() string {
	err.started()
	<-err.release
	return "handler failed"
}

func TestHandlerErrorsAreAnsweredWhileTheRequestStillCounts(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	failing := &blockingError{started: sync.OnceFunc(func() { close(started) }), release: release}
	harness := mustCompose(t, Options().WithHandlers(NewHandler(func(fiberext.Context) error { return failing })))
	pending := harness.callAsync(t, "/anything")
	<-started

	harness.server.running().handlers.mu.Lock()
	running := harness.server.running().handlers.running
	harness.server.running().handlers.mu.Unlock()
	close(release)
	if running != 1 {
		t.Fatalf("running requests while the error is answered = %d, want 1", running)
	}
	(<-pending).expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
}

func TestRequestTimeoutDuringADrainAnswersTimedOut(t *testing.T) {
	started, proceed := make(chan struct{}), make(chan struct{})
	config := localConfig()
	config.RequestTimeout = react.Duration(20 * time.Millisecond)
	harness, err := compose(t, config, Register(Options().WithControllers(
		static("Wait", MethodGet, NewResource("/wait"), func(ctx context.Context, _ IRequest) (IResponse, error) {
			close(started)
			<-proceed
			<-ctx.Done()
			return nil, ctx.Err()
		}),
	)))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	pending := harness.callAsync(t, "/wait")
	<-started

	stopped := make(chan error, 1)
	go func() { stopped <- harness.server.Drain() }()
	eventually(t, harness.server.running().stopping.Load)
	close(proceed)
	(<-pending).expect(t, http.StatusServiceUnavailable, `{"statusCode":503,"message":"Request timed out"}`)
	if err := <-stopped; err != nil {
		t.Fatalf("drain = %v, want nil after a full drain", err)
	}
}

func TestRequestTimeoutBoundsTheNativeContext(t *testing.T) {
	config := localConfig()
	config.RequestTimeout = react.Duration(time.Minute)
	harness, err := compose(t, config, Register(Options().WithControllers(
		static("Deadline", MethodGet, NewResource("/deadline"), func(_ context.Context, request IRequest) (IResponse, error) {
			if _, ok := request.Native().Context().Deadline(); !ok {
				return OK("unbounded"), nil
			}
			return OK("bounded"), nil
		}),
	)))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}

	harness.call(t, http.MethodGet, "/deadline", "").expect(t, http.StatusOK, "bounded")
}

// drainedContext ends as the last request returns: its Done leaves handlers
// and answers a closed channel, so wait sees the idle and ended signals ready
// together.
type drainedContext struct {
	context.Context
	handlers *handlers
}

func (ctx drainedContext) Done() <-chan struct{} {
	ctx.handlers.leave()
	done := make(chan struct{})
	close(done)
	return done
}

func (ctx drainedContext) Err() error { return context.Canceled }

func TestHandlersWaitReportsNoRequestsWhenTheLastOneReturnedAsTheContextEnded(t *testing.T) {
	// select picks a ready case at random, so repeat to make a wrong pick certain.
	for range 100 {
		running := &handlers{}
		running.enter()
		left, err := running.wait(drainedContext{Context: t.Context(), handlers: running})
		if left != 0 || err != nil {
			t.Fatalf("wait = %d, %v, want 0, nil: no request was running", left, err)
		}
	}
}

// blockingStream is a streamed body that signals started on its first read
// and ends once release closes.
type blockingStream struct {
	started func()
	release chan struct{}
	sent    bool
}

func (stream *blockingStream) Read(buffer []byte) (int, error) {
	if stream.sent {
		return 0, io.EOF
	}
	stream.started()
	<-stream.release
	stream.sent = true
	return copy(buffer, "streamed"), io.EOF
}

// streaming is a controller of GET /stream that answers with a body stream
// that fasthttp reads after the pipeline returned; the first read closes
// started.
func streaming(started, release chan struct{}) *Provider[IController] {
	signal := sync.OnceFunc(func() { close(started) })
	return static("Stream", MethodGet, NewResource("/stream"), func(_ context.Context, request IRequest) (IResponse, error) {
		stream := &blockingStream{started: signal, release: release}
		return nil, request.Native().SendStream(stream)
	})
}

// running is how many requests the server counts.
func (harness *harness) running() int {
	harness.server.running().handlers.mu.Lock()
	defer harness.server.running().handlers.mu.Unlock()
	return harness.server.running().handlers.running
}

func TestDrainWaitsForAStreamedBodyToBeWritten(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	harness := mustCompose(t, Options().WithControllers(streaming(started, release)))
	pending := harness.callAsync(t, "/stream")
	<-started
	if running := harness.running(); running != 1 {
		t.Fatalf("running requests while the body streams = %d, want 1", running)
	}

	stopped := make(chan error, 1)
	go func() { stopped <- harness.server.Drain() }()
	eventually(t, harness.server.running().stopping.Load)
	close(release)

	(<-pending).expect(t, http.StatusOK, "streamed")
	if err := <-stopped; err != nil {
		t.Fatalf("drain = %v, want nil after the stream was written", err)
	}
	if running := harness.running(); running != 0 {
		t.Fatalf("running requests after the drain = %d, want 0", running)
	}
}

func TestCloseWaitsForAStreamedBodyUpToTheAbortTimeout(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	config := localConfig()
	config.AbortTimeout = react.Duration(20 * time.Millisecond)
	harness, err := compose(t, config, Register(Options().WithControllers(streaming(started, release))))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	pending := harness.callAsync(t, "/stream")
	<-started

	if err := harness.server.Close(); !errors.Is(err, ErrAbandoned) {
		t.Fatalf("close = %v, want ErrAbandoned for the body still streaming", err)
	}
	close(release)
	(<-pending).expect(t, http.StatusOK, "streamed")
	eventually(t, func() bool { return harness.running() == 0 })
}

func TestKeepAliveRequestsAfterAStreamAreCountedOnce(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	close(release)
	harness := mustCompose(t, Options().WithControllers(
		streaming(started, release),
		static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }),
	))

	for range 3 {
		harness.call(t, http.MethodGet, "/stream", "").expect(t, http.StatusOK, "streamed")
		harness.call(t, http.MethodGet, "/ping", "").expect(t, http.StatusOK, "pong")
	}
	eventually(t, func() bool { return harness.running() == 0 })
	if err := harness.server.Drain(); err != nil {
		t.Fatalf("drain = %v, want nil with no request left", err)
	}
}
