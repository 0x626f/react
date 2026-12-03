package rmq

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

// reopeningBroker serves a new fake channel on each open.
func reopeningBroker(t *testing.T, channels ...*fakeChannel) *Service {
	t.Helper()
	service := fakeBroker(t, nil)
	service.Config = &ModuleConfig{RetryDelay: 1}
	next := 0
	service.open = func() (IChannel, error) {
		channel := channels[min(next, len(channels)-1)]
		next++
		return channel, nil
	}
	return service
}

func TestSubscriptionRestoresBehindTheSameStream(t *testing.T) {
	first := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
	second := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
	subscription, err := reopeningBroker(t, first, second).Consume(t.Context(), "jobs", ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true})
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Close(context.Background())
	stream := subscription.Deliveries()
	first.incoming <- deliveryOf(newAcknowledger(), "before", 0)
	if delivery := <-stream; delivery.Message.ID != "before" {
		t.Fatalf("first delivery %q", delivery.Message.ID)
	}
	close(first.incoming) // the channel is lost
	second.incoming <- deliveryOf(newAcknowledger(), "after", 0)
	select {
	case delivery := <-stream:
		if delivery.Message.ID != "after" {
			t.Fatalf("restored delivery %q", delivery.Message.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the subscription was not restored")
	}
}

func TestSubscriptionReportsAMissingQueueFromConsume(t *testing.T) {
	channel := &fakeChannel{rejected: map[string]error{"consume missing": context.Canceled}}
	if _, err := fakeBroker(t, channel).Consume(t.Context(), "missing", ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}); err == nil {
		t.Fatal("a missing queue subscribed")
	}
}

func TestSubscriptionCloseEndsTheStreamAndIsIdempotent(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery)}
	subscription, err := fakeBroker(t, channel).Consume(t.Context(), "jobs", ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true})
	if err != nil {
		t.Fatal(err)
	}
	if err = subscription.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, open := <-subscription.Deliveries(); open {
		t.Fatal("the stream stayed open after Close")
	}
	if err = subscription.Close(t.Context()); err != nil {
		t.Fatalf("second Close() = %v", err)
	}
	if !channel.IsClosed() {
		t.Fatal("Close left the channel open")
	}
}

func TestSubscriptionRejectsAnInvalidPolicy(t *testing.T) {
	if _, err := fakeBroker(t, &fakeChannel{}).Consume(t.Context(), "jobs", ConsumerPolicy{}); err == nil {
		t.Fatal("an invalid policy subscribed")
	}
}

func TestSubscriptionCloseWhileRestoringReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := &fakeChannel{incoming: make(chan amqp091.Delivery)}
		service := fakeBroker(t, nil)
		opened := 0
		service.open = func() (IChannel, error) {
			opened++
			if opened == 1 {
				return first, nil
			}
			return nil, errors.New("queue is gone")
		}
		subscription, err := service.Consume(t.Context(), "jobs", ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true})
		if err != nil {
			t.Fatal(err)
		}
		close(first.incoming)
		time.Sleep(10 * DefaultResubscribeDelay) // fake time: several failed restores
		if err = subscription.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, open := <-subscription.Deliveries(); open {
			t.Fatal("the stream stayed open")
		}
	})
}

func TestSubscriptionStopsRestoringWhenTheServiceEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := &fakeChannel{incoming: make(chan amqp091.Delivery)}
		service := fakeBroker(t, first)
		serviceCtx, stopService := context.WithCancel(context.Background())
		service.Ctx = serviceCtx
		subscription, err := service.Consume(context.Background(), "jobs", ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true})
		if err != nil {
			t.Fatal(err)
		}
		defer subscription.Close(context.Background())
		stopService()
		close(first.incoming)
		if _, open := <-subscription.Deliveries(); open {
			t.Fatal("a delivery arrived after the service ended")
		}
		synctest.Wait()
	})
}

func TestSubscriptionCloseIsBoundedByItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery), cancelling: make(chan struct{})}
		subscription, err := fakeBroker(t, channel).Consume(t.Context(), "jobs", ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		started := time.Now()
		if err = subscription.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close() = %v, want context.DeadlineExceeded", err)
		}
		if waited := time.Since(started); waited != time.Second {
			t.Fatalf("Close waited %v, want 1s", waited)
		}
		if channel.IsClosed() {
			t.Fatal("the channel closed before the broker cancelled the consumer")
		}
		close(channel.cancelling)
		if err = subscription.Close(t.Context()); err != nil {
			t.Fatalf("Close() after the cancellation = %v", err)
		}
		if !channel.IsClosed() {
			t.Fatal("the channel stayed open after the cancellation")
		}
	})
}

func TestSubscriptionLossIsAnErrorOnlyWhileTheServiceRuns(t *testing.T) {
	// lost runs a subscription, optionally ends the service, loses the
	// channel and returns what was logged.
	lost := func(t *testing.T, endService bool) []string {
		logger := &recordingLogger{}
		first := &fakeChannel{incoming: make(chan amqp091.Delivery)}
		service := fakeBroker(t, first)
		service.Logger = logger
		serviceCtx, stopService := context.WithCancel(context.Background())
		service.Ctx = serviceCtx
		subscription, err := service.Consume(context.Background(), "jobs", ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true})
		if err != nil {
			t.Fatal(err)
		}
		defer subscription.Close(context.Background())
		if endService {
			stopService()
		}
		first.lose(errors.New("queue is gone"))
		time.Sleep(time.Second)
		synctest.Wait()
		stopService()
		return logger.logged()
	}
	t.Run("service running", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			if got := lost(t, false); len(got) == 0 {
				t.Fatal("a lost subscription was not logged")
			}
		})
	})
	t.Run("service ended", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			if got := lost(t, true); len(got) != 0 {
				t.Fatalf("shutdown logged %q", got)
			}
		})
	})
}

func TestConsumeStopsWaitingForTheConnectionAtSubscribeTimeout(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	service.ready = make(chan struct{}) // the connection is down
	policy := ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true, SubscribeTimeout: 20 * time.Millisecond}
	if _, err := service.Consume(t.Context(), "jobs", policy); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("consume = %v, want %v", err, context.DeadlineExceeded)
	}
}

func TestSubscribeTimeoutDoesNotLimitTheSubscriptionLife(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
		policy := ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true, SubscribeTimeout: time.Second}
		subscription, err := fakeBroker(t, channel).Consume(t.Context(), "jobs", policy)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * policy.SubscribeTimeout)
		channel.incoming <- deliveryOf(newAcknowledger(), "late", 0)
		if delivery := <-subscription.Deliveries(); delivery.Message.ID != "late" {
			t.Fatalf("delivery %q, want late", delivery.Message.ID)
		}
		if err = subscription.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
