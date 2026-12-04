package rest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/0x626f/gioc"
)

// ShutdownHook stops the server gracefully: it refuses new requests, waits
// up to Config.ShutdownTimeout for the pending ones, then ends the context of
// those still running and waits up to Config.AbortTimeout for them to
// return. It returns nil when every request finished in the drain; later
// calls return the first call's result. ShutdownHookToken resolves it.
//
// The module never calls it: the consumer decides when the server drains,
// for example from a pre-shutdown hook, so that requests finish before the
// infrastructure they use closes:
//
//	lifecycle.AddPreShutdownHook(func() {
//		if err := hook(); err != nil {
//			logger.Error("REST drain: %s", err)
//		}
//	})
//
// Without that, the server stops only when the application closes its
// resources (Server.Close), without a drain.
//
// Don't call it from a request (an admin drain endpoint) and wait for it
// there: the drain waits for that request too, so it runs out both timeouts
// and reports ErrAbandoned. Start it in a goroutine and answer at once.
type ShutdownHook func() error

// ResolveShutdownHook returns the ShutdownHook injected as
// ShutdownHookToken. It panics when ShutdownHookToken is not provided.
func ResolveShutdownHook(injections gioc.Injections) ShutdownHook {
	return gioc.MustResolve[ShutdownHook](ShutdownHookToken, injections)
}

// handlers counts the requests running in a pipeline, so that the server can
// wait for them.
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
// wait. Later calls, and Close, return what the first stop found.
func (server *Server) Shutdown(ctx context.Context) error {
	result := server.stop(ctx)
	var failure error
	if result.drained != nil {
		failure = fmt.Errorf("rest: drain open requests: %w", result.drained)
	}
	return errors.Join(failure, result.abandoned, result.closed)
}

// Close stops the server without a drain: it refuses new requests, ends the
// context of the running ones at once and waits up to Config.AbortTimeout for
// them to return. It returns ErrAbandoned when requests outlived the wait.
// The module calls it when the application closes its resources; after
// Shutdown or the ShutdownHook it returns what that stop found, minus the
// drain's outcome.
//
// Don't call it from a request (an admin stop endpoint) and wait for it
// there: the request's own context ends too, and the abort wait waits for
// that request, so it runs out the abort timeout and reports ErrAbandoned.
// Start it in a goroutine and answer at once.
func (server *Server) Close() error {
	// An ended drain context: the stop skips the drain.
	ctx, cancel := context.WithCancel(server.ctx)
	cancel()
	result := server.stop(ctx)
	return errors.Join(result.abandoned, result.closed)
}

// shutdownHook is the ShutdownHook of the server.
func (server *Server) shutdownHook() error {
	// The drain bound must outlive server.abort, which a stop calls before
	// it returns, and the application context, which ends before the hook
	// runs.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(server.ctx), server.shutdownTimeout)
	defer cancel()
	return server.Shutdown(ctx)
}

// stop runs the server's one stop, with the drain bounded by drain.
func (server *Server) stop(drain context.Context) stopResult {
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
func (server *Server) awaitAborted() error {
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
