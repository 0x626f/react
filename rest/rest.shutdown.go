package rest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/0x626f/fiberext"
	"github.com/valyala/fasthttp"
)

// handlers counts the requests running, so that the server can wait for
// them: from enter until it returns, or, for a streamed body, until fasthttp
// has written it (streams).
type handlers struct {
	mu      sync.Mutex
	running int
	idle    []chan struct{}
}

// enter records a request that starts.
func (handlers *handlers) enter() {
	handlers.mu.Lock()
	defer handlers.mu.Unlock()
	handlers.running++
}

// leave records a request that returned and wakes the waiters when none is
// left.
func (handlers *handlers) leave() {
	handlers.mu.Lock()
	defer handlers.mu.Unlock()
	handlers.running--
	if handlers.running == 0 {
		for _, idle := range handlers.idle {
			close(idle)
		}
		handlers.idle = nil
	}
}

// wait blocks until no request runs or ctx ends; then it returns how many
// still run, and ctx's error.
func (handlers *handlers) wait(ctx context.Context) (int, error) {
	handlers.mu.Lock()
	if handlers.running == 0 {
		handlers.mu.Unlock()
		return 0, nil
	}
	idle := make(chan struct{})
	handlers.idle = append(handlers.idle, idle)
	handlers.mu.Unlock()
	select {
	case <-idle:
		return 0, nil
	case <-ctx.Done():
		handlers.mu.Lock()
		defer handlers.mu.Unlock()
		// The last request may have returned as ctx ended; select picks at random.
		if handlers.running == 0 {
			return 0, nil
		}
		return handlers.running, ctx.Err()
	}
}

// streams are the connections whose request answered with a streamed body
// that fasthttp writes after enter returned, each with the request's
// exchange (nil before a pipeline). Such a request still counts in handlers
// until its connection goes idle, closes or is hijacked, which fasthttp
// reports once the body is written or its writing failed.
type streams struct {
	mu      sync.Mutex
	pending map[net.Conn]*exchange
}

// hold records the streaming request of conn.
func (streams *streams) hold(conn net.Conn, held *exchange) {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	if streams.pending == nil {
		streams.pending = map[net.Conn]*exchange{}
	}
	streams.pending[conn] = held
}

// release forgets the streaming request of conn and returns its exchange,
// and whether there was one.
func (streams *streams) release(conn net.Conn) (*exchange, bool) {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	held, ok := streams.pending[conn]
	delete(streams.pending, conn)
	return held, ok
}

// leave ends the request native carries when enter returns: it releases its
// exchange and stops counting it, at once or, for a streamed body, once
// fasthttp has written it (connState), as the body may still read the
// request.
func (server *instance) leave(native fiberext.Context) {
	held := exchangeOf(native)
	if conn := native.RequestCtx().Conn(); conn != nil && native.Response().IsBodyStream() {
		server.streams.hold(conn, held)
		return
	}
	server.done(held)
}

// done releases held, when not nil, and stops counting its request.
func (server *instance) done(held *exchange) {
	if held != nil {
		held.release()
	}
	server.handlers.leave()
}

// connState is the fasthttp ConnState callback of the server. fasthttp writes
// a response, its streamed body included, before the connection goes idle
// for the next request, closes or is hijacked: the streaming request of the
// connection is then done.
func (server *instance) connState(conn net.Conn, state fasthttp.ConnState) {
	switch state {
	case fasthttp.StateIdle, fasthttp.StateClosed, fasthttp.StateHijacked:
		if held, ok := server.streams.release(conn); ok {
			server.done(held)
		}
	}
}

// stopResult is the outcome of the one stop of a server.
type stopResult struct {
	// drained is the drain's failure: nil when every request finished in it.
	drained error
	// abandoned reports requests still running after the abort wait.
	abandoned error
	// closed is a failure to close the listener.
	closed error
}

// Shutdown stops the server gracefully, with the drain bounded by ctx: it
// refuses new requests (the listener closes, and requests that still arrive
// on open connections answer 503), waits for the pending ones until ctx
// ends, then ends the context of those still running and waits up to
// Config.AbortTimeout for them to return. The error wraps ctx's error when the
// drain was cut short, and ErrAbandoned when requests outlived the abort
// wait. Later calls, and Close, return what the first stop found; a deferred
// server that does not serve returns nil, and can be started again.
func (server *Server) Shutdown(ctx context.Context) error {
	current := server.running()
	if current == nil {
		return nil
	}
	result := current.stop(ctx)
	server.ended(current)
	var failure error
	if result.drained != nil {
		failure = fmt.Errorf("rest: drain open requests: %w", result.drained)
	}
	return errors.Join(failure, result.abandoned, result.closed)
}

// Close stops the server without a drain: it refuses new requests, ends the
// context of the running ones at once and waits up to Config.AbortTimeout for
// them to return. It returns ErrAbandoned when requests outlived the wait.
// The module calls it when the application closes its resources, after its
// Drain; after a stop it returns what that stop found, minus the drain's
// outcome.
//
// Don't call it from a request (an admin stop endpoint) and wait for it
// there: the request's own context ends too, and the abort wait waits for
// that request, so it runs out the abort timeout and reports ErrAbandoned.
// Start it in a goroutine and answer at once.
func (server *Server) Close() error {
	current := server.running()
	if current == nil {
		return nil
	}
	// An ended drain context: the stop skips the drain.
	ctx, cancel := context.WithCancel(current.ctx)
	cancel()
	result := current.stop(ctx)
	server.ended(current)
	return errors.Join(result.abandoned, result.closed)
}

// Drain is Shutdown with the drain bounded by Config.ShutdownTimeout. The
// module calls it from a pre-shutdown hook of the application lifecycle, so
// that requests finish before the resources they use close, and logs its
// failure. Call it earlier, for example from a pre-shutdown hook of your
// own, to drain before something else stops: later calls, and the module's,
// return the first call's result.
//
// Don't call it from a request (an admin drain endpoint) and wait for it
// there: the drain waits for that request too, so it runs out both timeouts
// and reports ErrAbandoned. Start it in a goroutine and answer at once.
func (server *Server) Drain() error {
	current := server.running()
	if current == nil {
		return nil
	}
	// The drain bound must outlive the instance's abort, which a stop calls
	// before it returns, and the application context, which ends before the
	// hook runs.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(current.ctx), current.shutdownTimeout)
	defer cancel()
	return server.Shutdown(ctx)
}

// stop runs the instance's one stop, with the drain bounded by drain.
func (server *instance) stop(drain context.Context) stopResult {
	server.stopOnce.Do(func() {
		server.stopping.Store(true)
		result := &server.stopped
		// Closes the listener and idle connections, then waits for the open
		// ones; the requests themselves are waited for below.
		result.drained = server.app.ShutdownWithContext(drain)
		if result.drained == nil {
			_, result.drained = server.handlers.wait(drain)
		}
		if result.drained != nil {
			server.abort()
			result.abandoned = server.awaitAborted()
		}
		server.abort()
		// Serve may not have taken the listener yet; closing it ends Serve.
		if err := server.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			result.closed = fmt.Errorf("rest: close listener: %w", err)
		}
		<-server.served
	})
	return server.stopped
}

// awaitAborted waits up to the abort timeout for the requests whose context
// just ended, and reports those that outlive it.
func (server *instance) awaitAborted() error {
	// The wait follows server.abort, which ended server.ctx: its bound must
	// not end with it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(server.ctx), server.abortTimeout)
	defer cancel()
	running, err := server.handlers.wait(ctx)
	if err == nil {
		return nil
	}
	server.logger.Error("REST server abandoned %d requests that kept running %s after their context ended", running, server.abortTimeout)
	return fmt.Errorf("%w: %d requests still running %s after their context ended", ErrAbandoned, running, server.abortTimeout)
}
