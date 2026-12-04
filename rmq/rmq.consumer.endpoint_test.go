package rmq

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/react"
	"github.com/rabbitmq/amqp091-go"
)

func startEndpoint(t *testing.T, channel *fakeChannel, consumers ...IConsumer) *consumerEndpoint {
	t.Helper()
	endpoint := newConsumerEndpoint("test", fakeBroker(t, channel), t.Context(), len(consumers) != 1, func(context.Context) ([]IConsumer, error) { return consumers, nil })
	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = endpoint.Stop(context.Background()) })
	return endpoint
}

func TestHandleNormalizesOutcomes(t *testing.T) {
	failure := errors.New("failed")
	tests := []struct {
		name        string
		disposition Disposition
		err         error
		panics      bool
		want        Disposition
	}{
		{"accepted", Accepted, nil, false, Accepted},
		{"accepted with an error retries", Accepted, failure, false, Retrying},
		{"rejected keeps its outcome", Rejected, failure, false, Rejected},
		{"retrying", Retrying, failure, false, Retrying},
		{"unknown retries", Disposition(0), nil, false, Retrying},
		{"panic retries", Accepted, nil, true, Retrying},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			consumer := jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, func(context.Context, Message) (Disposition, error) {
				if test.panics {
					panic("boom")
				}
				return test.disposition, test.err
			})
			got, _ := handle(t.Context(), consumer, Message{})
			if got != test.want {
				t.Fatalf("handle() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestConsumerAcksAcceptedAndRejectsRejected(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 2)}
	acknowledger := newAcknowledger()
	startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, func(_ context.Context, message Message) (Disposition, error) {
		if message.ID == "bad" {
			return Rejected, errors.New("undecodable")
		}
		return Accepted, nil
	}))
	channel.incoming <- deliveryOf(acknowledger, "good", 0)
	channel.incoming <- deliveryOf(acknowledger, "bad", 0)
	if first, second := <-acknowledger.settling, <-acknowledger.settling; first != "ack" || second != "reject" {
		t.Fatalf("settled %q then %q", first, second)
	}
	if got := channel.recorded(); got[0] != "queue jobs" {
		t.Fatalf("declared %v", got)
	}
}

func TestConsumerRunsConcurrencyHandlersAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 8)}
		acknowledger := newAcknowledger()
		const concurrency = 3
		var running, peak atomic.Int32
		release := make(chan struct{})
		startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: concurrency, Retry: testRetry, DiscardRejected: true}, func(context.Context, Message) (Disposition, error) {
			now := running.Add(1)
			for {
				seen := peak.Load()
				if now <= seen || peak.CompareAndSwap(seen, now) {
					break
				}
			}
			<-release
			running.Add(-1)
			return Accepted, nil
		}))
		if channel.qos != concurrency {
			t.Fatalf("prefetch = %d, want %d", channel.qos, concurrency)
		}
		for range 2 * concurrency {
			channel.incoming <- deliveryOf(acknowledger, "m", 0)
		}
		synctest.Wait()
		if got := running.Load(); got != concurrency {
			t.Fatalf("%d handlers ran at once, want %d", got, concurrency)
		}
		close(release)
		for range 2 * concurrency {
			<-acknowledger.settling
		}
		if peak.Load() != concurrency {
			t.Fatalf("peak concurrency = %d, want %d", peak.Load(), concurrency)
		}
	})
}

func TestConsumerPanicDoesNotStallSiblings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// fakeChannel has no publisher confirms: the retry copy of the
		// panicking message fails, and it is requeued after a pause.
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 2)}
		acknowledger := newAcknowledger()
		startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, func(_ context.Context, message Message) (Disposition, error) {
			if message.ID == "panic" {
				panic("boom")
			}
			return Accepted, nil
		}))
		channel.incoming <- deliveryOf(acknowledger, "panic", 0)
		channel.incoming <- deliveryOf(acknowledger, "fine", 0)
		if first, second := <-acknowledger.settling, <-acknowledger.settling; first != "requeue" || second != "ack" {
			t.Fatalf("settled %q then %q", first, second)
		}
	})
}

func TestConsumerNeedsADeadLetterRouteUnlessItDiscards(t *testing.T) {
	tests := []struct {
		name    string
		queue   *Queue
		discard bool
		started bool
	}{
		{"no route", NewQueue("jobs"), false, false},
		{"dead-letter queue", NewQueue("jobs").WithDeadLetterQueue(), false, true},
		{"discard", NewQueue("jobs"), true, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			consumer := jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: test.discard}, nil)
			consumer.topology = Topology{Queues: Queues(test.queue)}
			endpoint := newConsumerEndpoint("test", fakeBroker(t, &fakeChannel{incoming: make(chan amqp091.Delivery)}), t.Context(), false, func(context.Context) ([]IConsumer, error) {
				return []IConsumer{consumer}, nil
			})
			err := endpoint.Start(t.Context())
			t.Cleanup(func() { _ = endpoint.Stop(context.Background()) })
			if started := err == nil; started != test.started || !started && !errors.Is(err, ErrEndpoint) {
				t.Fatalf("Start() = %v, want started %v", err, test.started)
			}
		})
	}
}

func TestConsumerStatusReportsALostSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		broker := fakeBroker(t, channel)
		broker.Config = &ModuleConfig{RetryDelay: react.Duration(time.Second)}
		endpoint := newConsumerEndpoint("test", broker, t.Context(), false, func(context.Context) ([]IConsumer, error) {
			return []IConsumer{jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, nil)}, nil
		})
		if err := endpoint.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer endpoint.Stop(context.Background())
		subscribed := func() (bool, bool) { return broker.Endpoints()[0].Subscribed, broker.Readiness().Consumers }
		if status, ready := subscribed(); !status || !ready {
			t.Fatalf("a fresh consumer: subscribed %v, readiness %v", status, ready)
		}
		channel.lose(errors.New("no queue 'jobs'"))
		synctest.Wait()
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		if status, ready := subscribed(); status || ready {
			t.Fatalf("a consumer that cannot resubscribe: subscribed %v, readiness %v", status, ready)
		}
		if !broker.Endpoints()[0].Running {
			t.Fatal("a restoring consumer stopped running")
		}
		channel.accept()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if status, ready := subscribed(); !status || !ready {
			t.Fatalf("a restored consumer: subscribed %v, readiness %v", status, ready)
		}
	})
}

func TestConsumerStopCancelsTheHandlersItGivesUpOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		entered, cancelled := make(chan struct{}), make(chan error, 1)
		endpoint := startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: 1, DrainTimeout: time.Second, Retry: testRetry, DiscardRejected: true}, func(ctx context.Context, _ Message) (Disposition, error) {
			close(entered)
			<-ctx.Done()
			cancelled <- ctx.Err()
			return Accepted, nil
		}))
		channel.incoming <- deliveryOf(newAcknowledger(), "stuck", 0)
		<-entered
		if err := endpoint.Stop(context.Background()); err == nil {
			t.Fatal("Stop reported a clean drain with a handler still running")
		}
		if err := <-cancelled; !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context ended with %v, want cancelled", err)
		}
	})
}

func TestConsumerStopDrainsActiveHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		acknowledger := newAcknowledger()
		entered, release := make(chan struct{}), make(chan struct{})
		endpoint := startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, func(context.Context, Message) (Disposition, error) {
			close(entered)
			<-release
			return Accepted, nil
		}))
		channel.incoming <- deliveryOf(acknowledger, "slow", 0)
		<-entered
		stopped := make(chan error, 1)
		go func() { stopped <- endpoint.Stop(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-stopped:
			t.Fatalf("Stop returned while a handler ran: %v", err)
		default:
		}
		if last := channel.lastCall(); last != "consume jobs" {
			t.Fatalf("the channel saw %q before the handler settled", last)
		}
		close(release)
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
		if last := channel.lastCall(); last != "close" {
			t.Fatalf("the subscription was not closed after the drain: %q", last)
		}
		if got := <-acknowledger.settling; got != "ack" {
			t.Fatalf("the drained message settled as %q", got)
		}
		if err := endpoint.Stop(context.Background()); err != nil {
			t.Fatalf("second Stop() = %v", err)
		}
	})
}

func TestConsumerStartAfterAFailedStartWaitsForItsHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		entered, release := make(chan struct{}), make(chan struct{})
		busy := jobsConsumer(ConsumerPolicy{Concurrency: 1, DrainTimeout: time.Second, Retry: testRetry, DiscardRejected: true}, func(context.Context, Message) (Disposition, error) {
			close(entered)
			<-release
			return Accepted, nil
		})
		failing := &gatedConsumer{
			scriptedConsumer: scriptedConsumer{queue: "other", policy: ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, topology: Topology{Queues: Queues(NewQueue("other"))}},
			gate:             entered,
		}
		members := []IConsumer{busy, failing}
		// The busy member subscribes and takes a message before the failing
		// member's declaration is reached.
		channel.rejected = map[string]error{"queue other": errors.New("precondition failed")}
		channel.incoming <- deliveryOf(newAcknowledger(), "busy", 0)
		endpoint := newConsumerEndpoint("test", fakeBroker(t, channel), t.Context(), true, func(context.Context) ([]IConsumer, error) {
			return members, nil
		})
		if err := endpoint.Start(t.Context()); err == nil {
			t.Fatal("a failing member started")
		}
		// The drain gave up after one second with the handler still running.
		members = []IConsumer{failing}
		channel.mu.Lock()
		channel.rejected = nil
		channel.mu.Unlock()
		restarted := make(chan error, 1)
		go func() { restarted <- endpoint.Start(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-restarted:
			t.Fatalf("a new start overlapped running handlers: %v", err)
		default:
		}
		close(release)
		if err := <-restarted; err != nil {
			t.Fatal(err)
		}
		_ = endpoint.Stop(context.Background())
	})
}

func TestConsumerStopGivesUpAfterTheDrainTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		entered, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		endpoint := startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: 1, DrainTimeout: 20 * time.Second, Retry: testRetry, DiscardRejected: true}, func(context.Context, Message) (Disposition, error) {
			close(entered)
			<-release
			return Accepted, nil
		}))
		channel.incoming <- deliveryOf(newAcknowledger(), "stuck", 0)
		<-entered
		started := time.Now()
		if err := endpoint.Stop(context.Background()); err == nil {
			t.Fatal("Stop reported a clean drain with a handler still running")
		}
		if waited := time.Since(started); waited != 20*time.Second {
			t.Fatalf("Stop waited %v, want the 20s drain timeout", waited)
		}
	})
}

func TestConsumerSourceDrainWaitsWhenAnyMemberHasNoDrainTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		entered, release := make(chan struct{}), make(chan struct{})
		// The fake serves both queues from one stream, so either member may
		// take the delivery; the drain covers the whole source either way.
		block := func(context.Context, Message) (Disposition, error) {
			close(entered)
			<-release
			return Accepted, nil
		}
		patient := jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, block)
		hasty := &scriptedConsumer{queue: "other", policy: ConsumerPolicy{Concurrency: 1, DrainTimeout: time.Second, Retry: testRetry, DiscardRejected: true}, topology: Topology{Queues: Queues(NewQueue("other"))}, handle: block}
		endpoint := startEndpoint(t, channel, patient, hasty)
		channel.incoming <- deliveryOf(newAcknowledger(), "slow", 0)
		<-entered
		stopped := make(chan error, 1)
		go func() { stopped <- endpoint.Stop(context.Background()) }()
		time.Sleep(time.Hour)
		select {
		case err := <-stopped:
			t.Fatalf("Stop gave up on a member without a drain timeout: %v", err)
		default:
		}
		close(release)
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
	})
}

func TestConsumerHandlerContextIsDetachedFromIntakeAndBounded(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
	acknowledger := newAcknowledger()
	entered, proceed := make(chan struct{}), make(chan struct{})
	type observation struct {
		err         error
		hasDeadline bool
	}
	observed := make(chan observation, 1)
	endpoint := startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: 1, HandlerTimeout: time.Minute, Retry: testRetry, DiscardRejected: true}, func(ctx context.Context, _ Message) (Disposition, error) {
		close(entered)
		<-proceed
		_, has := ctx.Deadline()
		observed <- observation{err: ctx.Err(), hasDeadline: has}
		return Accepted, nil
	}))
	channel.incoming <- deliveryOf(acknowledger, "late", 0)
	<-entered
	endpoint.active.cancel()
	close(proceed)
	if got := <-observed; got.err != nil || !got.hasDeadline {
		t.Fatalf("handler context after intake ended: %+v", got)
	}
	if got := <-acknowledger.settling; got != "ack" {
		t.Fatalf("settled as %q", got)
	}
}

func TestConsumerStartFailuresReleasePartialWork(t *testing.T) {
	first := jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, nil)
	second := &scriptedConsumer{queue: "other", policy: ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, topology: Topology{Queues: Queues(NewQueue("other"))}}
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery), rejected: map[string]error{"consume other": errors.New("no such queue")}}
	endpoint := newConsumerEndpoint("test", fakeBroker(t, channel), t.Context(), true, func(context.Context) ([]IConsumer, error) { return []IConsumer{first, second}, nil })
	if err := endpoint.Start(t.Context()); err == nil {
		t.Fatal("a failing subscription started")
	}
	if endpoint.active != nil {
		t.Fatal("a failed start stayed active")
	}
}

func TestConsumerSourceRejectsTwoConsumersOfOneQueue(t *testing.T) {
	endpoint := newConsumerEndpoint("test", fakeBroker(t, &fakeChannel{}), t.Context(), true, func(context.Context) ([]IConsumer, error) {
		return []IConsumer{jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, nil), jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, nil)}, nil
	})
	if err := endpoint.Start(t.Context()); !errors.Is(err, ErrEndpoint) {
		t.Fatalf("Start() = %v, want ErrEndpoint", err)
	}
}

func TestConsumerRejectsAQueueMissingFromItsTopology(t *testing.T) {
	consumer := jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, nil)
	consumer.topology = Topology{}
	endpoint := newConsumerEndpoint("test", fakeBroker(t, &fakeChannel{}), t.Context(), false, func(context.Context) ([]IConsumer, error) { return []IConsumer{consumer}, nil })
	if err := endpoint.Start(t.Context()); !errors.Is(err, ErrEndpoint) {
		t.Fatalf("Start() = %v, want ErrEndpoint", err)
	}
}

func TestConsumerRestartReadsPolicyAgain(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery)}
	consumer := jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, nil)
	endpoint := startEndpoint(t, channel, consumer)
	if channel.qos != 1 {
		t.Fatalf("prefetch = %d", channel.qos)
	}
	if err := endpoint.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	channel.incoming = make(chan amqp091.Delivery)
	consumer.policy.Concurrency = 5
	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if channel.qos != 5 {
		t.Fatalf("prefetch after restart = %d, want 5", channel.qos)
	}
}

func TestConsumerStopIsBoundedByItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		entered, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		endpoint := startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, func(context.Context, Message) (Disposition, error) {
			close(entered)
			<-release
			return Accepted, nil
		}))
		channel.incoming <- deliveryOf(newAcknowledger(), "hung", 0)
		<-entered
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		started := time.Now()
		if err := endpoint.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop() = %v, want the context's deadline", err)
		}
		if waited := time.Since(started); waited != 10*time.Second {
			t.Fatalf("Stop waited %v, want the 10s context", waited)
		}
	})
}

func TestConsumerStopInterruptsTheRetryPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// fakeChannel has no publisher confirms, so every retry copy fails
		// and the handler pauses for the retry delay before requeuing.
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		acknowledger := newAcknowledger()
		endpoint := startEndpoint(t, channel, jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: RetryPolicy{Budget: 3, Delay: time.Hour}, DiscardRejected: true}, func(context.Context, Message) (Disposition, error) {
			return Retrying, nil
		}))
		channel.incoming <- deliveryOf(acknowledger, "m1", 0)
		synctest.Wait()
		started := time.Now()
		if err := endpoint.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(started); waited != 0 {
			t.Fatalf("Stop waited %v for a paused retry", waited)
		}
		if got := <-acknowledger.settling; got != "requeue" {
			t.Fatalf("settled as %q, want requeue", got)
		}
	})
}

func TestSourcesRejectATypedNilMember(t *testing.T) {
	consumers := newConsumerEndpoint("Consumers", fakeBroker(t, &fakeChannel{}), t.Context(), true, func(context.Context) ([]IConsumer, error) {
		return []IConsumer{(*scriptedConsumer)(nil)}, nil
	})
	if err := consumers.Start(t.Context()); !errors.Is(err, ErrEndpoint) {
		t.Fatalf("consumer source Start() = %v, want ErrEndpoint", err)
	}
	producers := newProducerEndpoint("Producers", fakeBroker(t, &fakeChannel{}), true, func(context.Context) ([]IProducer, error) {
		return []IProducer{(*staticProvider)(nil)}, nil
	})
	if err := producers.Start(t.Context()); !errors.Is(err, ErrEndpoint) {
		t.Fatalf("producer source Start() = %v, want ErrEndpoint", err)
	}
}

func TestConsumerWarnsOnceAboutASlowHandler(t *testing.T) {
	for name, test := range map[string]struct {
		runs     time.Duration
		warnings int
	}{
		"fast": {runs: 59 * time.Second, warnings: 0},
		"slow": {runs: 3 * time.Minute, warnings: 1},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				broker := fakeBroker(t, &fakeChannel{})
				logger := &recordingLogger{}
				broker.Logger = logger
				broker.Config = &ModuleConfig{SlowHandlerThreshold: react.Duration(time.Minute)}
				endpoint := newConsumerEndpoint("jobs", broker, t.Context(), false, nil)
				policy := ConsumerPolicy{Concurrency: 1, Retry: testRetry}
				consumer := jobsConsumer(policy, func(context.Context, Message) (Disposition, error) {
					time.Sleep(test.runs)
					return Accepted, nil
				})
				delivery := jobsDelivery(deliveryOf(newAcknowledger(), "m1", 0))
				delivery.service = broker
				endpoint.settle(t.Context(), nil, consumer, policy, delivery)
				synctest.Wait()
				warned := logger.warned()
				if len(warned) != test.warnings || test.warnings > 0 && !strings.Contains(warned[0], "HandlerTimeout") {
					t.Fatalf("warned %q, want %d warnings", warned, test.warnings)
				}
			})
		})
	}
}
