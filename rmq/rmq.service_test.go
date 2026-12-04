package rmq

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/react"
	"github.com/rabbitmq/amqp091-go"
)

func TestWaitReadyHonorsCallerCancellation(t *testing.T) {
	serviceCtx := t.Context()
	ready := make(chan struct{})
	close(ready)
	service := &Service{ready: ready}
	service.Ctx = serviceCtx

	requestCtx, cancelRequest := context.WithCancel(t.Context())
	cancelRequest()
	if err := service.WaitReady(requestCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReady() = %v, want context.Canceled", err)
	}
}

func TestWaitReadyHonorsServiceCancellation(t *testing.T) {
	serviceCtx, stopService := context.WithCancel(t.Context())
	service := &Service{ready: make(chan struct{})}
	service.Ctx = serviceCtx
	stopService()

	if err := service.WaitReady(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReady() = %v, want context.Canceled", err)
	}
}

func TestWaitReadyRejectsNilContext(t *testing.T) {
	service := &Service{ready: make(chan struct{})}
	service.Ctx = context.Background()
	if err := service.WaitReady(nil); err == nil {
		t.Fatal("WaitReady(nil) succeeded")
	}
}

func TestSetConnectionsClosesThePairItReplaces(t *testing.T) {
	service := &Service{}
	service.Ctx = t.Context()
	first, firstPublisher := &fakeConnection{}, &fakeConnection{}
	second, secondPublisher := &fakeConnection{}, &fakeConnection{}
	service.setConnections(first, firstPublisher)
	if first.IsClosed() || firstPublisher.IsClosed() {
		t.Fatal("the first pair was closed")
	}
	// A reconnect after a client-side error replaces a pair that is still
	// open.
	service.setConnections(second, secondPublisher)
	if !first.IsClosed() || !firstPublisher.IsClosed() || second.IsClosed() || secondPublisher.IsClosed() {
		t.Fatalf("replaced pair closed %v %v, current pair closed %v %v; want true, false",
			first.IsClosed(), firstPublisher.IsClosed(), second.IsClosed(), secondPublisher.IsClosed())
	}
}

func TestMarkReadyReconnectsWhenTheConnectionDroppedDuringTheReapplication(t *testing.T) {
	for name, lose := range map[string]func(consumer, publisher *fakeConnection){
		"consumer":  func(consumer, _ *fakeConnection) { _ = consumer.Close() },
		"publisher": func(_, publisher *fakeConnection) { _ = publisher.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			service := &Service{reconnectRequests: make(chan struct{}, 1)}
			service.Ctx = t.Context()
			consumer, publisher := &fakeConnection{}, &fakeConnection{}
			service.setConnections(consumer, publisher)
			// The gate is still closed while the registry is reapplied, so
			// the interruption of a connection lost now is ignored.
			lose(consumer, publisher)
			service.requestReconnect()
			if len(service.reconnectRequests) != 0 {
				t.Fatal("a reconnect was requested while the service was not ready")
			}
			service.markReady()
			if !service.Restarting() || len(service.reconnectRequests) != 1 {
				t.Fatalf("restarting %v, requests %d; want a reconnect for the dead connection", service.Restarting(), len(service.reconnectRequests))
			}
		})
	}
}

func TestARetiredPairRequestsNoReconnectWhenItCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := &Service{reconnectRequests: make(chan struct{}, 1)}
		service.Ctx = t.Context()
		consumer, publisher := &fakeConnection{}, &fakeConnection{}
		service.setConnections(consumer, publisher)
		retired := service.generation
		if err := service.retireConnection(); err != nil {
			t.Fatal(err)
		}
		if service.isCurrent(retired) || !consumer.IsClosed() || !publisher.IsClosed() {
			t.Fatalf("retired pair current %v, closed %v %v; want stale and closed", service.isCurrent(retired), consumer.IsClosed(), publisher.IsClosed())
		}
		service.setConnections(&fakeConnection{}, &fakeConnection{})
		service.markReady()
		synctest.Wait()
		if service.Restarting() || len(service.reconnectRequests) != 0 {
			t.Fatal("the retired pair requested a reconnect of the ready one")
		}
	})
}

func TestMarkReadyKeepsAHealthyConnectionReady(t *testing.T) {
	service := &Service{reconnectRequests: make(chan struct{}, 1)}
	service.Ctx = t.Context()
	service.setConnections(&fakeConnection{}, &fakeConnection{})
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

// refusingBroker is a service whose every dial fails with refusal.
func refusingBroker(t *testing.T, refusal error) (*Service, *atomic.Int32, *recordingLogger) {
	t.Helper()
	logger := &recordingLogger{}
	service := &Service{reconnectRequests: make(chan struct{}, 1)}
	service.Ctx, service.Stop = context.WithCancel(t.Context())
	service.Logger = logger
	// The zero configuration: before the backoff, it reconnected at full
	// speed.
	service.Config = &ModuleConfig{}
	dials := &atomic.Int32{}
	service.dial = func(context.Context, *ModuleConfig, string) (IConnection, error) {
		dials.Add(1)
		return nil, refusal
	}
	return service, dials, logger
}

func TestReconnectBacksOffAndWarnsSparinglyWithTheDefaultConfig(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, dials, logger := refusingBroker(t, errors.New("connection refused"))
		go service.reconnect()
		// The waits are at least 0.5, 1, 2, 4, 8, then 15 seconds, and at
		// most 1, 2, 4, 8, 16, then 30.
		time.Sleep(time.Minute)
		synctest.Wait()
		if attempts := dials.Load(); attempts < 6 || attempts > 8 {
			t.Fatalf("%d attempts in a minute, want 6 to 8", attempts)
		}
		if warned := logger.warned(); len(warned) != 1 || !strings.Contains(warned[0], "attempt 1 failed") {
			t.Fatalf("warned %q, want the first failure only", warned)
		}
		time.Sleep(9 * time.Minute)
		synctest.Wait()
		attempts := int(dials.Load())
		if attempts < 8+9*60/30 || attempts > 8+9*60/15 {
			t.Fatalf("%d attempts in ten minutes, want the 30 second cap", attempts)
		}
		if warned := len(logger.warned()); warned != 1+attempts/reconnectLogInterval {
			t.Fatalf("%d warnings for %d attempts, want one every %d", warned, attempts, reconnectLogInterval)
		}
		if len(logger.logged()) != 0 {
			t.Fatalf("errors %q, want warnings only", logger.logged())
		}
		service.Stop()
	})
}

func TestRetryWaitIsJitteredWithinTheBackoff(t *testing.T) {
	service := &Service{}
	service.Config = &ModuleConfig{}
	for attempt, want := range map[int]time.Duration{0: time.Second, 1: 2 * time.Second, 4: 16 * time.Second, 5: DefaultMaxRetryDelay, 1000: DefaultMaxRetryDelay} {
		for range 100 {
			if wait := service.retryWait(attempt); wait < want/2 || wait > want {
				t.Fatalf("attempt %d waits %v, want %v to %v", attempt, wait, want/2, want)
			}
		}
	}
	service.Config = &ModuleConfig{RetryDelay: react.Duration(time.Hour), MaxRetryDelay: react.Duration(time.Hour)}
	if wait := service.retryWait(62); wait < 30*time.Minute || wait > time.Hour {
		t.Fatalf("a long delay overflowed: %v", wait)
	}
}

func TestReconnectContinuesTheBackoffWhenARestoredPairDropsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := &Service{reconnectRequests: make(chan struct{}, 1)}
		service.Ctx = t.Context()
		service.Config = &ModuleConfig{}
		var dials atomic.Int32
		service.dial = func(context.Context, *ModuleConfig, string) (IConnection, error) {
			dials.Add(1)
			return &fakeConnection{}, nil
		}
		service.restored, service.restoredAttempt = time.Now(), 3
		service.markRestarting()
		go service.reconnect()
		synctest.Wait()
		if dials.Load() != 0 {
			t.Fatal("a pair lost right after its restoration was dialled at once")
		}
		// The fifth step of the backoff is 16 seconds, less the jitter.
		time.Sleep(16 * time.Second)
		synctest.Wait()
		if dials.Load() != 2 || service.Restarting() {
			t.Fatalf("dialled %d connections, restarting %v; want one pair, ready", dials.Load(), service.Restarting())
		}
	})
}

func TestStartupRetriesAnUnreachableBroker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, dials, _ := refusingBroker(t, errors.New("connection refused"))
		refuse := service.dial
		service.dial = func(ctx context.Context, config *ModuleConfig, name string) (IConnection, error) {
			if dials.Load() < 2 {
				return refuse(ctx, config, name)
			}
			return &fakeConnection{}, nil
		}
		started := time.Now()
		if err := service.establish(t.Context(), 0, true); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(started); waited < 1500*time.Millisecond {
			t.Fatalf("connected after %v, want two paced retries", waited)
		}
		service.Stop()
	})
}

func TestStartupGivesUpAtItsTimeoutOrOnRejectedCredentials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refused := errors.New("connection refused")
		service, _, _ := refusingBroker(t, refused)
		startup, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		started := time.Now()
		err := service.establish(startup, 0, true)
		if !errors.Is(err, refused) || !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != 5*time.Second {
			t.Fatalf("establish() = %v after %v, want the refusal at the 5s timeout", err, time.Since(started))
		}
		service, dials, _ := refusingBroker(t, amqp091.ErrCredentials)
		if err = service.establish(t.Context(), 0, true); !errors.Is(err, amqp091.ErrCredentials) || dials.Load() != 1 {
			t.Fatalf("establish() = %v after %d attempts, want rejected credentials at once", err, dials.Load())
		}
	})
}

func TestConnectNamesThePairAfterItsRoles(t *testing.T) {
	service := &Service{name: "orders"}
	service.Ctx = t.Context()
	var names []string
	service.dial = func(_ context.Context, _ *ModuleConfig, name string) (IConnection, error) {
		names = append(names, name)
		return &fakeConnection{}, nil
	}
	if err := service.connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, []string{"orders/consumer", "orders/publisher"}) {
		t.Fatalf("names %q", names)
	}
	if (&Service{}).connectionName(publisherRole) != "" {
		t.Fatal("an unnamed service named its connection")
	}
}

func TestPublishingFailsFastWhileTheBrokerBlocksThePublisherConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := &Service{reconnectRequests: make(chan struct{}, 1)}
		service.Ctx = t.Context()
		consumer, publisher := &fakeConnection{}, &fakeConnection{}
		service.setConnections(consumer, publisher)
		service.markReady()
		publication := NewPublication("jobs", Mandatory, OutcomeMessage{})

		publisher.block(amqp091.Blocking{Active: true, Reason: "low on memory"})
		synctest.Wait()
		if err := PublishConfirmed(t.Context(), service, "", publication); !errors.Is(err, ErrBlocked) || !strings.Contains(err.Error(), "low on memory") {
			t.Fatalf("PublishConfirmed() = %v, want ErrBlocked with the reason", err)
		}
		if consumer.blocks != nil {
			t.Fatal("the consumer connection is watched for blocks")
		}

		publisher.block(amqp091.Blocking{Active: false})
		synctest.Wait()
		if err := service.checkBlocked(); err != nil {
			t.Fatalf("an unblocked connection: %v", err)
		}
		// Confirm channels open on the publisher connection, never on the
		// consumer's.
		_ = PublishConfirmed(t.Context(), service, "", publication)
		if publisher.opened() != 1 || consumer.opened() != 0 {
			t.Fatalf("channels on the publisher %d, on the consumer %d; want 1, 0", publisher.opened(), consumer.opened())
		}

		// A replaced pair's block is ignored, and a new pair starts unblocked.
		publisher.block(amqp091.Blocking{Active: true, Reason: "disk"})
		synctest.Wait()
		service.setConnections(&fakeConnection{}, &fakeConnection{})
		if err := service.checkBlocked(); err != nil {
			t.Fatalf("a new pair: %v", err)
		}
		publisher.block(amqp091.Blocking{Active: true, Reason: "disk"})
		synctest.Wait()
		if err := service.checkBlocked(); err != nil {
			t.Fatalf("a block of the replaced pair: %v", err)
		}
	})
}
