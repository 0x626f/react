package rmq

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

func TestDeliveryRetryRejectsOnceTheBudgetIsSpent(t *testing.T) {
	acknowledger := newAcknowledger()
	delivery := jobsDelivery(deliveryOf(acknowledger, "m1", 3))
	if outcome, err := delivery.Retry(t.Context(), RetryPolicy{Budget: 3, Delay: time.Second}); err != nil || outcome != Rejected {
		t.Fatalf("Retry() = %v, %v; want rejected", outcome, err)
	}
	if got := <-acknowledger.settling; got != "reject" {
		t.Fatalf("settled as %q, want reject", got)
	}
}

func TestDeliveryRetryPacesTheRequeueOfAnInvalidPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acknowledger := newAcknowledger()
		delivery := jobsDelivery(deliveryOf(acknowledger, "m1", 0))
		delivery.service = fakeBroker(t, &fakeChannel{})
		started := time.Now()
		outcome, err := delivery.Retry(t.Context(), RetryPolicy{})
		if outcome != Retrying || !errors.Is(err, ErrPolicy) {
			t.Fatalf("Retry() = %v, %v; want retrying with ErrPolicy", outcome, err)
		}
		if waited := time.Since(started); waited != DefaultResubscribeDelay {
			t.Fatalf("requeued after %v, want %v", waited, DefaultResubscribeDelay)
		}
		if got := <-acknowledger.settling; got != "requeue" {
			t.Fatalf("settled as %q, want requeue", got)
		}
	})
}

func TestDeliveryRetryCopyKeepsTheMessageAndCountsTheRetry(t *testing.T) {
	acknowledger := newAcknowledger()
	raw := deliveryOf(acknowledger, "m1", 2)
	raw.Headers["trace"] = "abc"
	delivery := jobsDelivery(raw)
	copied := delivery.copy(3, 1500*time.Millisecond)
	if copied.MessageId != "m1" || copied.Headers[RetryCountHeader] != int64(3) || copied.Headers["trace"] != "abc" || copied.Expiration != "1500" || string(copied.Body) != "m1" {
		t.Fatalf("copy = %+v", copied)
	}
	if raw.Headers[RetryCountHeader] != int64(2) {
		t.Fatal("the copy changed the original headers")
	}
	if immediate := delivery.copy(3, 0); immediate.Expiration != "" {
		t.Fatalf("an undelayed copy expires: %q", immediate.Expiration)
	}
}

func TestDeliveryUndelayedRetryCopyKeepsTheOriginalExpiration(t *testing.T) {
	raw := deliveryOf(newAcknowledger(), "m1", 0)
	raw.Expiration = "60000"
	delivery := jobsDelivery(raw)
	if immediate := delivery.copy(1, 0); immediate.Expiration != "60000" {
		t.Fatalf("expiration = %q, want 60000", immediate.Expiration)
	}
	if delayed := delivery.copy(1, 1500*time.Millisecond); delayed.Expiration != "1500" {
		t.Fatalf("delayed expiration = %q, want 1500", delayed.Expiration)
	}
}

func TestDeliveryRetryCopyKeepsTheOriginalRoute(t *testing.T) {
	raw := deliveryOf(newAcknowledger(), "m1", 0)
	raw.Exchange, raw.RoutingKey = "documents", "document.created"
	copied := jobsDelivery(raw).copy(1, time.Second)
	// The copy comes back through the default exchange, from the retry queue.
	retried := amqp091.Delivery{Acknowledger: newAcknowledger(), MessageId: "m1", RoutingKey: "jobs", Headers: copied.Headers}
	message := newMessage(&retried, "jobs")
	if message.Exchange != "documents" || message.RoutingKey != "document.created" || message.RetryCount != 1 {
		t.Fatalf("retried message route %q %q, count %d", message.Exchange, message.RoutingKey, message.RetryCount)
	}
	again := jobsDelivery(retried).copy(2, 0)
	if again.Headers[OriginalExchangeHeader] != "documents" || again.Headers[OriginalRoutingKeyHeader] != "document.created" {
		t.Fatalf("second copy headers %v", again.Headers)
	}
	if first := newMessage(&raw, "jobs"); first.Exchange != "documents" || first.RoutingKey != "document.created" {
		t.Fatalf("first delivery route %q %q", first.Exchange, first.RoutingKey)
	}
}

func TestMessageReadsTheRetryCountAndCopiesTheBody(t *testing.T) {
	raw := deliveryOf(newAcknowledger(), "m1", 4)
	message := newMessage(&raw, "jobs")
	message.Body[0] = 'x'
	if message.RetryCount != 4 || message.ID != "m1" || message.Queue != "jobs" || raw.Body[0] != 'm' {
		t.Fatalf("message = %+v, raw body %q", message, raw.Body)
	}
}

func TestDeliveryRetryRequeuesAfterTheResubscribeDelayWhenTheCopyFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acknowledger := newAcknowledger()
		raw := deliveryOf(acknowledger, "m1", 0)
		broker := fakeBroker(t, &fakeChannel{})
		broker.Config = &ModuleConfig{RetryDelay: 0}
		delivery := jobsDelivery(raw)
		delivery.service = broker
		done := make(chan error, 1)
		started := time.Now()
		go func() {
			// fakeChannel has no publisher confirms, so the copy fails. The
			// retry delay of an hour must not hold the handler.
			_, err := delivery.Retry(context.Background(), RetryPolicy{Budget: 2, Delay: time.Hour})
			done <- err
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the failed copy was requeued without a pause")
		default:
		}
		if err := <-done; err == nil {
			t.Fatal("a failed copy reported success")
		}
		if waited := time.Since(started); waited != DefaultResubscribeDelay {
			t.Fatalf("requeued after %v, want the resubscribe delay %v", waited, DefaultResubscribeDelay)
		}
		if got := <-acknowledger.settling; got != "requeue" {
			t.Fatalf("settled as %q, want requeue", got)
		}
	})
}

var _ amqp091.Acknowledger = (*recordedAcknowledger)(nil)

func TestDeliveryRetryPublishesACountedCopyThenAcks(t *testing.T) {
	tests := []struct {
		name        string
		policy      RetryPolicy
		destination string
		expiration  string
	}{
		{"delayed copy to the retry queue", RetryPolicy{Budget: 3, Delay: 2 * time.Second, MaxDelay: time.Minute}, "jobs.retry", "4000"},
		{"undelayed copy to the queue itself", RetryPolicy{Budget: 3}, "jobs", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			acknowledger := newAcknowledger()
			raw := deliveryOf(acknowledger, "m1", 1)
			var published *Publication
			delivery := jobsDelivery(raw)
			delivery.publish = func(_ context.Context, _ *Service, exchange string, publication *Publication) error {
				if exchange != "" {
					t.Errorf("published to exchange %q, want the default exchange", exchange)
				}
				published = publication
				return nil
			}
			outcome, err := delivery.Retry(t.Context(), test.policy)
			if err != nil || outcome != Retrying {
				t.Fatalf("Retry() = %v, %v", outcome, err)
			}
			if published == nil || published.Destination != test.destination || published.Routing != Mandatory ||
				published.Message.Expiration != test.expiration || published.Message.Headers[RetryCountHeader] != int64(2) {
				t.Fatalf("published %+v", published)
			}
			if got := <-acknowledger.settling; got != "ack" {
				t.Fatalf("the original settled as %q, want ack after the copy", got)
			}
		})
	}
}

func TestMessageIgnoresANegativeRetryCount(t *testing.T) {
	for _, count := range []any{int64(-1000), int32(-1), -5, "-3", "x", int64(1) << 40} {
		raw := deliveryOf(newAcknowledger(), "m1", 0)
		raw.Headers[RetryCountHeader] = count
		if got := newMessage(&raw, "jobs").RetryCount; got < 0 || got > 1<<31-1 {
			t.Fatalf("header %v read as retry count %d", count, got)
		}
	}
}
