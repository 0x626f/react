package rmq

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

// Delivery is one message of a Subscription with the means to settle it. A
// settlement runs on the channel the message arrived on; when that channel is
// gone, the settlement fails and the broker redelivers the message, which is
// the subscription's to recover, never a reason to fail other deliveries.
type Delivery struct {
	Message Message

	raw     amqp091.Delivery
	service *Service
	queue   string
	// publish sends a retry copy; nil means PublishConfirmed. Tests replace it.
	publish func(context.Context, *Service, string, *Publication) error
}

// Ack acknowledges the message.
func (delivery *Delivery) Ack() error { return delivery.raw.Ack(false) }

// Reject dead-letters the message through the queue's dead-letter route.
func (delivery *Delivery) Reject() error { return delivery.raw.Reject(false) }

// Retry delivers the message again according to policy and settles the
// original. It returns Retrying, or Rejected when the message had spent
// policy.Budget retries and was dead-lettered instead.
//
// An invalid policy (see RetryPolicy: a zero budget needs a delay) fails
// with ErrPolicy, and the original is requeued after the service's resubscribe
// delay. Otherwise a confirmed copy with the retry count incremented goes to the queue (zero
// delay) or to its retry queue (positive delay), within policy.PublishTimeout,
// and only then is the original acknowledged. When the copy cannot be
// confirmed (a recovering connection, a resource alarm, or a retry queue
// deleted on the broker), Retry waits for the service's resubscribe delay,
// never the retry delay, then requeues the original and returns the error, so
// the handler is free again soon and the broker redelivers. The wait ends
// early when ctx or the service ends, or, inside a consumer endpoint, when it
// stops. Such an attempt does not spend the budget, because the count travels
// in the copy; the wait keeps the message from cycling at full speed.
func (delivery *Delivery) Retry(ctx context.Context, policy RetryPolicy) (Disposition, error) {
	return delivery.retry(ctx, nil, policy)
}

// retry is Retry whose wait after a failed copy also ends when stop closes
// (the consumer stops) or the service ends.
func (delivery *Delivery) retry(ctx context.Context, stop <-chan struct{}, policy RetryPolicy) (Disposition, error) {
	if err := policy.validate(); err != nil {
		// An invalid policy cannot spend a budget: requeue, paced, so the
		// message does not cycle at full speed.
		pause(ctx, delivery.service.resubscribeDelay(), stop, delivery.service.done())
		return Retrying, errors.Join(err, delivery.raw.Nack(false, true))
	}
	count := delivery.Message.RetryCount
	if policy.Budget > 0 && count >= policy.Budget {
		return Rejected, delivery.Reject()
	}
	destination, wait := delivery.queue, policy.delay(count)
	if wait > 0 {
		destination = retryQueue(delivery.queue)
	}
	publishCtx, cancel := withTimeout(ctx, policy.PublishTimeout)
	publish := delivery.publish
	if publish == nil {
		publish = PublishConfirmed
	}
	err := publish(publishCtx, delivery.service, "", NewPublication(destination, Mandatory, delivery.copy(count+1, wait)))
	cancel()
	if err != nil {
		// The retry delay may be long (MaxDelay): holding the handler for it
		// would stall the consumer, so only the short resubscribe delay paces
		// the requeue.
		pause(ctx, delivery.service.resubscribeDelay(), stop, delivery.service.done())
		return Retrying, errors.Join(err, delivery.raw.Nack(false, true))
	}
	return Retrying, delivery.raw.Ack(false)
}

// pause waits for duration, until ctx ends, or until stop or done closes. It
// reports whether the whole duration passed.
func pause(ctx context.Context, duration time.Duration, stop, done <-chan struct{}) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
	case <-stop:
	case <-done:
	}
	return false
}

// withTimeout bounds ctx by timeout when timeout is positive.
func withTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout > 0 {
		return context.WithTimeout(ctx, timeout)
	}
	return ctx, func() {}
}

// copy builds the publication of a retry: the original with the retry count
// and its first route set and a per-message expiration: the wait when it is
// positive, otherwise the original's.
func (delivery *Delivery) copy(count int, wait time.Duration) OutcomeMessage {
	headers := make(Args, len(delivery.raw.Headers)+3)
	maps.Copy(headers, delivery.raw.Headers)
	headers[RetryCountHeader] = int64(count)
	headers[OriginalExchangeHeader], headers[OriginalRoutingKeyHeader] = originalRoute(&delivery.raw)
	message := OutcomeMessage{
		Headers:         headers,
		ContentType:     delivery.raw.ContentType,
		ContentEncoding: delivery.raw.ContentEncoding,
		DeliveryMode:    delivery.raw.DeliveryMode,
		Priority:        delivery.raw.Priority,
		CorrelationId:   delivery.raw.CorrelationId,
		ReplyTo:         delivery.raw.ReplyTo,
		MessageId:       delivery.raw.MessageId,
		Timestamp:       delivery.raw.Timestamp,
		Type:            delivery.raw.Type,
		UserId:          delivery.raw.UserId,
		AppId:           delivery.raw.AppId,
		Body:            delivery.raw.Body,
	}
	message.Expiration = delivery.raw.Expiration
	if wait > 0 {
		message.Expiration = strconv.FormatInt(max(wait.Milliseconds(), 1), 10)
	}
	return message
}
