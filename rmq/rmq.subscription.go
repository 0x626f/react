package rmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

// DefaultResubscribeDelay paces a subscription that lost its channel
// without a lost connection (for example a deleted queue).
const DefaultResubscribeDelay = time.Second

// maxBackoffShift caps backoff at 32 times its base delay.
const maxBackoffShift = 5

// Subscription is a stream of deliveries from one queue. It survives channel
// and connection loss until its context ends or Close is called.
type Subscription struct {
	service *Service
	queue   string
	// prefetch is the QoS of every channel the subscription opens.
	prefetch int

	out chan *Delivery
	// done closes when the pump goroutine has exited.
	done chan struct{}
	// drained closes when the last consumer's delivery channel has closed,
	// that is, when amqp091 finished cancelling the consumer.
	drained chan struct{}

	ctx    context.Context
	cancel context.CancelFunc

	// consuming is true while a consumer is subscribed on a live channel.
	consuming atomic.Bool

	mu      sync.Mutex
	channel IChannel

	// closing starts release once; released closes when it finished, with
	// its outcome in releaseErr.
	closing    sync.Once
	released   chan struct{}
	releaseErr error
}

// Consume subscribes to queue on a channel of its own with the policy's
// prefetch. The first subscription is made before Consume returns, so a
// missing queue fails here. Afterwards the stream restores itself behind the
// same Deliveries channel, until ctx ends or Close is called. The first
// subscription waits for the connection at most policy.SubscribeTimeout.
//
// When ctx ends, intake stops but the channel stays open, so handlers still
// settle the deliveries they hold; Deliveries closes, and Close releases the
// channel. Prefetched deliveries that were not forwarded return to the queue
// then.
func (service *Service) Consume(ctx context.Context, queue string, policy ConsumerPolicy) (*Subscription, error) {
	if ctx == nil || queue == "" {
		return nil, fmt.Errorf("%w: context and queue are required", ErrEndpoint)
	}
	if err := policy.validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	subscription := &Subscription{
		service:  service,
		queue:    queue,
		prefetch: policy.prefetch(),
		ctx:      ctx,
		cancel:   cancel,
		out:      make(chan *Delivery),
		done:     make(chan struct{}),
		drained:  make(chan struct{}),
		released: make(chan struct{}),
	}
	// The wait is a bounded child of ctx; the subscription itself keeps ctx.
	wait, endWait := withTimeout(ctx, policy.SubscribeTimeout)
	channel, source, err := subscription.subscribe(wait, ctx)
	endWait()
	if err != nil {
		cancel()
		return nil, err
	}
	go subscription.pump(channel, source)
	return subscription, nil
}

// Deliveries is the stream of messages. It closes when the subscription ends.
func (subscription *Subscription) Deliveries() <-chan *Delivery { return subscription.out }

// Consuming reports whether the subscription is subscribed on a live channel.
// It is false while it restores itself after a lost channel, for example
// while its queue is missing, and once it ended.
func (subscription *Subscription) Consuming() bool { return subscription.consuming.Load() }

// Close stops intake, waits within ctx for the broker to cancel the consumer
// and closes the channel. Deliveries not yet settled return to the queue.
// When ctx ends first, Close returns its error and the channel closes in the
// background once the cancellation finished or the service ended. It is
// idempotent: every call waits for the same release.
func (subscription *Subscription) Close(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: context is required", ErrEndpoint)
	}
	subscription.closing.Do(func() {
		go func() {
			subscription.releaseErr = subscription.release()
			close(subscription.released)
		}()
	})
	select {
	case <-subscription.released:
		return subscription.releaseErr
	case <-ctx.Done():
		return fmt.Errorf("rmq: close subscription of %q: %w", subscription.queue, ctx.Err())
	}
}

func (subscription *Subscription) release() error {
	// Cancelling the context makes amqp091 cancel the consumer. The channel
	// closes only after that call finished: two synchronous calls at once on
	// one amqp091 channel can take each other's replies and never return.
	subscription.cancel()
	<-subscription.done
	select {
	case <-subscription.drained:
	case <-subscription.service.done():
	}
	subscription.mu.Lock()
	channel := subscription.channel
	subscription.mu.Unlock()
	if channel == nil {
		return nil
	}
	if err := channel.Close(); err != nil && !errors.Is(err, amqp091.ErrClosed) {
		return err
	}
	return nil
}

// subscribe opens a channel, sets QoS and starts the consumer. wait bounds
// opening the channel; the consumer lives as long as life, because amqp091
// cancels it when its context ends.
func (subscription *Subscription) subscribe(wait, life context.Context) (IChannel, <-chan amqp091.Delivery, error) {
	opened, err := subscription.service.Channel(wait)
	if err != nil {
		return nil, nil, err
	}
	if err = opened.Qos(subscription.prefetch, 0, false); err != nil {
		_ = opened.Close()
		return nil, nil, fmt.Errorf("rmq: set prefetch of %q: %w", subscription.queue, err)
	}
	source, err := opened.ConsumeWithContext(life, subscription.queue, "", false, false, false, false, nil)
	if err != nil {
		_ = opened.Close()
		return nil, nil, fmt.Errorf("rmq: consume %q: %w", subscription.queue, err)
	}
	subscription.mu.Lock()
	subscription.channel = opened
	subscription.mu.Unlock()
	subscription.consuming.Store(true)
	return opened, source, nil
}

// pump forwards deliveries and restores the subscription behind the stream.
// Restoring backs off from the resubscribe delay up to 32 times it, and logs
// the loss, each new failure and the restoration once.
func (subscription *Subscription) pump(channel IChannel, source <-chan amqp091.Delivery) {
	defer close(subscription.done)
	defer close(subscription.out)
	defer subscription.consuming.Store(false)
	for {
		if !subscription.forward(source) {
			// amqp091 blocks the channel while a consumer's deliveries go
			// unread: discard them until the consumer is cancelled. They were
			// never handed to a handler, so they return to the queue when the
			// channel closes.
			go func() {
				defer close(subscription.drained)
				for range source {
				}
			}()
			return
		}
		// The channel ended while the subscription is still wanted: restore.
		subscription.consuming.Store(false)
		_ = channel.Close()
		select {
		case <-subscription.service.done():
			// The service ended and closed its connection: nothing was lost.
			close(subscription.drained)
			return
		default:
		}
		subscription.service.logError("RabbitMQ subscription to %s was lost; restoring it", subscription.queue)
		var last string
		for attempt := 0; ; attempt++ {
			// When the service ends, its connection is closed: nothing comes back.
			if !pause(subscription.ctx, backoff(subscription.service.resubscribeDelay(), attempt), nil, subscription.service.done()) {
				close(subscription.drained)
				return
			}
			var err error
			if channel, source, err = subscription.subscribe(subscription.ctx, subscription.ctx); err == nil {
				subscription.service.logInfo("RabbitMQ subscription to %s is restored", subscription.queue)
				break
			}
			if reason := err.Error(); reason != last {
				last = reason
				subscription.service.logError("RabbitMQ subscription to %s is not restored: %s", subscription.queue, err)
			}
		}
	}
}

// backoff is base doubled attempt times, at most 32 times base.
func backoff(base time.Duration, attempt int) time.Duration {
	return base << min(attempt, maxBackoffShift)
}

// forward passes deliveries on until source closes. It reports whether the
// subscription should be restored.
func (subscription *Subscription) forward(source <-chan amqp091.Delivery) bool {
	for {
		select {
		case raw, open := <-source:
			if !open {
				return subscription.ctx.Err() == nil
			}
			delivery := &Delivery{raw: raw, service: subscription.service, queue: subscription.queue}
			delivery.Message = newMessage(&delivery.raw, subscription.queue)
			select {
			case subscription.out <- delivery:
			case <-subscription.ctx.Done():
				return false
			}
		case <-subscription.ctx.Done():
			// Intake ended: messages the broker prefetched but nobody took
			// return to the queue when the channel closes.
			return false
		}
	}
}

// done ends with the service; a Service built without a context never ends.
func (service *Service) done() <-chan struct{} {
	if service.Ctx == nil {
		return nil
	}
	return service.Ctx.Done()
}

func (service *Service) resubscribeDelay() time.Duration {
	return service.config().retryDelay()
}

func (service *Service) logError(format string, args ...any) {
	if service.Logger != nil {
		service.Logger.Error(format, args...)
	}
}

func (service *Service) logWarning(format string, args ...any) {
	if service.Logger != nil {
		service.Logger.Warning(format, args...)
	}
}

func (service *Service) logInfo(format string, args ...any) {
	if service.Logger != nil {
		service.Logger.Info(format, args...)
	}
}
