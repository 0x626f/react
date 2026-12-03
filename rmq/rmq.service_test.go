package rmq

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestWaitReadyContextHonorsCallerCancellation(t *testing.T) {
	serviceCtx := t.Context()
	ready := make(chan struct{})
	close(ready)
	service := &Service{ready: ready}
	service.Ctx = serviceCtx

	requestCtx, cancelRequest := context.WithCancel(t.Context())
	cancelRequest()
	if err := service.WaitReadyContext(requestCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReadyContext() = %v, want context.Canceled", err)
	}
}

func TestWaitReadyContextHonorsServiceCancellation(t *testing.T) {
	serviceCtx, stopService := context.WithCancel(t.Context())
	service := &Service{ready: make(chan struct{})}
	service.Ctx = serviceCtx
	stopService()

	if err := service.WaitReadyContext(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReadyContext() = %v, want context.Canceled", err)
	}
}

func TestWaitReadyContextRejectsNilContext(t *testing.T) {
	service := &Service{ready: make(chan struct{})}
	service.Ctx = context.Background()
	if err := service.WaitReadyContext(nil); err == nil {
		t.Fatal("WaitReadyContext(nil) succeeded")
	}
}

func TestSetConnectionClosesTheConnectionItReplaces(t *testing.T) {
	service := &Service{}
	service.Ctx = t.Context()
	first, second := &fakeConnection{}, &fakeConnection{}
	service.setConnection(first)
	if first.IsClosed() {
		t.Fatal("the first connection was closed")
	}
	// A reconnect after a client-side error replaces a connection that is
	// still open.
	service.setConnection(second)
	if !first.IsClosed() || second.IsClosed() {
		t.Fatalf("replaced connection closed %v, current closed %v; want true, false", first.IsClosed(), second.IsClosed())
	}
}

func TestMarkReadyReconnectsWhenTheConnectionDroppedDuringTheReapplication(t *testing.T) {
	service := &Service{reconnectRequests: make(chan struct{}, 1)}
	service.Ctx = t.Context()
	connection := &fakeConnection{}
	service.setConnection(connection)
	// The gate is still open while the registry is reapplied, so the
	// interruption of a connection lost now is ignored.
	_ = connection.Close()
	service.requestReconnect()
	if len(service.reconnectRequests) != 0 {
		t.Fatal("a reconnect was requested while the service was not ready")
	}
	service.markReady()
	if !service.Restarting() || len(service.reconnectRequests) != 1 {
		t.Fatalf("restarting %v, requests %d; want a reconnect for the dead connection", service.Restarting(), len(service.reconnectRequests))
	}
}

func TestMarkReadyKeepsAHealthyConnectionReady(t *testing.T) {
	service := &Service{reconnectRequests: make(chan struct{}, 1)}
	service.Ctx = t.Context()
	service.setConnection(&fakeConnection{})
	service.markReady()
	if service.Restarting() || len(service.reconnectRequests) != 0 {
		t.Fatal("a healthy connection was reconnected")
	}
}

// withoutHooks is a lifecycle that runs no shutdown hooks.
type withoutHooks struct{ recordingLifecycle }

func (*withoutHooks) ShutdownHooksEnabled() bool { return false }

func TestServiceClosesItsConnectionWithTheApplicationWhenHooksAreDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		application, end := context.WithCancel(context.Background())
		connection := &fakeConnection{}
		service := &Service{}
		service.Ctx, service.Stop = context.WithCancel(context.Background())
		service.Lifecycle = &withoutHooks{}
		service.connection = connection
		service.endWithApplication(application)
		end()
		synctest.Wait()
		if service.Ctx.Err() == nil || !connection.IsClosed() {
			t.Fatalf("service ended %v, connection closed %v; want both", service.Ctx.Err() != nil, connection.IsClosed())
		}
	})
}
