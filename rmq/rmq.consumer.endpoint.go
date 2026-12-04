package rmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
)

// consumerEndpoint runs one consumer, or the consumers of one source, as a
// managed service: each start declares the topology, subscribes and starts the
// handlers; each stop ends intake, drains and releases the subscriptions.
type consumerEndpoint struct {
	fixedSettings
	owner   string
	broker  *Service
	stats   *endpointStats
	appCtx  context.Context
	members func(ctx context.Context) ([]IConsumer, error)
	// source names each member's registry owner after its queue.
	source bool

	mu     sync.Mutex
	active *activation
	// previous closes when the handlers of the last activation have all
	// returned, so a replacement never overlaps them.
	previous chan struct{}
}

func newConsumerEndpoint(owner string, broker *Service, appCtx context.Context, source bool, members func(context.Context) ([]IConsumer, error)) *consumerEndpoint {
	return &consumerEndpoint{owner: owner, broker: broker, stats: broker.endpoint(owner, ConsumerEndpoint), appCtx: appCtx, members: members, source: source}
}

// activation is the work of one start.
type activation struct {
	cancel context.CancelFunc
	// work is the handlers' context: detached from intake so accepted work
	// finishes on stop, and cancelled by abandon when the drain gives up.
	work          context.Context
	abandon       context.CancelFunc
	subscriptions []*Subscription
	handlers      sync.WaitGroup
	drain         time.Duration
	// unbounded is set when a member's DrainTimeout is zero: it waits until
	// its handlers settle, so the group does too.
	unbounded bool
	finished  chan struct{}
}

// settle closes done once every handler of current has returned.
func (current *activation) settle(done chan struct{}) {
	go func() {
		current.handlers.Wait()
		close(done)
	}()
}

// endpointSettings is the empty configuration of a managed endpoint: its
// topology and policy come from the endpoint's own methods at each start.
type endpointSettings struct{}

func (endpointSettings) Validate() error { return nil }

var _ config.IConfig = (*endpointSettings)(nil)

// fixedSettings gives an endpoint the Update of the empty configuration: it
// has nothing to change.
type fixedSettings struct{}

func (fixedSettings) Update(_ context.Context, value config.IConfig) (bool, error) {
	_, ok := value.(*endpointSettings)
	return ok, nil
}

// Start declares, subscribes and starts the handlers of every member, as one
// group. The subscription context derives from the application context, never
// from ctx, which bounds this call only. A failure releases the partial work.
func (endpoint *consumerEndpoint) Start(ctx context.Context) error {
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	if endpoint.active != nil {
		return nil
	}
	if endpoint.previous != nil {
		select {
		case <-endpoint.previous:
		case <-ctx.Done():
			return fmt.Errorf("rmq: start consumer %q: previous handlers are still running: %w", endpoint.owner, ctx.Err())
		}
	}
	if err := endpoint.startLocked(ctx); err != nil {
		endpoint.stats.fail(CodeStartFailed)
		endpoint.broker.report(endpoint.owner, CodeStartFailed, "consumer did not start: %s", err)
		return fmt.Errorf("rmq: start consumer %q: %w", endpoint.owner, err)
	}
	endpoint.stats.running.Store(true)
	endpoint.broker.report(endpoint.owner, "", "consumer started")
	return nil
}

// startLocked runs one activation; endpoint.mu is held.
func (endpoint *consumerEndpoint) startLocked(ctx context.Context) error {
	consumers, err := endpoint.members(ctx)
	if err != nil {
		return err
	}
	if err = uniqueQueues(consumers); err != nil {
		return err
	}
	owners := make([]string, len(consumers))
	for index, consumer := range consumers {
		owners[index] = endpoint.ownerOf(consumer.Queue())
	}
	// Members a source no longer returns leave the registry first.
	endpoint.broker.retainMembers(endpoint.owner, owners)
	intake, cancel := context.WithCancel(endpoint.appCtx)
	work, abandon := context.WithCancel(context.WithoutCancel(intake))
	current := &activation{cancel: cancel, work: work, abandon: abandon, finished: make(chan struct{})}
	defer func() {
		// Set before any release, so a later start waits for these handlers
		// even when this one failed and its drain timed out.
		current.settle(current.finished)
		endpoint.previous = current.finished
	}()
	for _, consumer := range consumers {
		if err = endpoint.subscribe(ctx, intake, current, consumer); err != nil {
			return errors.Join(err, endpoint.release(ctx, current))
		}
	}
	endpoint.active = current
	endpoint.stats.subscriptions.Store(&current.subscriptions)
	return nil
}

// ownerOf is the registry owner of the consumer of queue.
func (endpoint *consumerEndpoint) ownerOf(queue string) string {
	return ownerFor(endpoint.owner, endpoint.source, queue)
}

// subscribe declares the member's topology within ctx and subscribes it for
// the life of intake. Opening the subscription waits at most
// policy.SubscribeTimeout.
func (endpoint *consumerEndpoint) subscribe(ctx, intake context.Context, current *activation, consumer IConsumer) error {
	policy := consumer.Policy()
	if err := policy.validate(); err != nil {
		return err
	}
	queue, topology := consumer.Queue(), consumer.Topology()
	declared := declaredQueue(topology, queue)
	switch {
	case declared == nil:
		return fmt.Errorf("%w: queue %q is not declared in the topology", ErrEndpoint, queue)
	case !policy.DiscardRejected && !deadLettered(declared):
		return fmt.Errorf("%w: queue %q has no dead-letter route, so rejected messages would be discarded; declare one or set DiscardRejected", ErrEndpoint, queue)
	}
	if err := endpoint.broker.declare(ctx, endpoint.ownerOf(queue), withRetryQueue(topology, queue, policy.Retry)); err != nil {
		return err
	}
	subscription, err := endpoint.broker.Consume(intake, queue, policy)
	if err != nil {
		return err
	}
	current.subscriptions = append(current.subscriptions, subscription)
	current.drain = max(current.drain, policy.DrainTimeout)
	current.unbounded = current.unbounded || policy.DrainTimeout == 0
	for range policy.Concurrency {
		current.handlers.Go(func() {
			for delivery := range subscription.Deliveries() {
				endpoint.settle(current.work, intake.Done(), consumer, policy, delivery)
			}
		})
	}
	return nil
}

// Stop ends intake, waits up to the longest DrainTimeout of the members for
// the active handlers (until they settle when any member's is zero), bounded
// by ctx, then closes the subscriptions. It is idempotent and tolerates an
// endpoint that is not running.
func (endpoint *consumerEndpoint) Stop(ctx context.Context) error {
	endpoint.mu.Lock()
	current := endpoint.active
	endpoint.active = nil
	endpoint.mu.Unlock()
	if current == nil {
		return nil
	}
	endpoint.stats.running.Store(false)
	endpoint.stats.subscriptions.Store(nil)
	err := endpoint.release(ctx, current)
	endpoint.broker.report(endpoint.owner, "", "consumer stopped")
	return err
}

// release cancels intake, drains and closes the subscriptions of current. The
// drain ends at the longest DrainTimeout or when ctx ends, whichever comes
// first; handlers still running then see their context cancelled, and the
// next start waits for them.
func (endpoint *consumerEndpoint) release(ctx context.Context, current *activation) error {
	current.cancel()
	drained := make(chan struct{})
	current.settle(drained)
	var expiry <-chan time.Time
	if current.drain > 0 && !current.unbounded {
		timer := time.NewTimer(current.drain)
		defer timer.Stop()
		expiry = timer.C
	}
	var failure error
	select {
	case <-drained:
	case <-expiry:
		failure = fmt.Errorf("rmq: consumer %q: handlers still running after %s", endpoint.owner, current.drain)
	case <-ctx.Done():
		failure = fmt.Errorf("rmq: consumer %q: handlers still running: %w", endpoint.owner, ctx.Err())
	}
	current.abandon()
	// The closes are independent: run together, they share the deadline.
	closed := make([]error, len(current.subscriptions))
	var closing sync.WaitGroup
	for index, subscription := range current.subscriptions {
		closing.Go(func() { closed[index] = subscription.Close(ctx) })
	}
	closing.Wait()
	return errors.Join(failure, errors.Join(closed...))
}

// settle runs the handler for delivery and settles the outcome. ctx is the
// activation's work context, which outlives intake, so accepted work finishes
// on stop; stop closes when intake ends.
//
// A handler still running after the service's SlowHandlerThreshold is
// reported once: past the broker's consumer_timeout the broker closes the
// channel and redelivers its messages.
func (endpoint *consumerEndpoint) settle(ctx context.Context, stop <-chan struct{}, consumer IConsumer, policy ConsumerPolicy, delivery *Delivery) {
	handlerCtx, cancel := withTimeout(ctx, policy.HandlerTimeout)
	threshold := endpoint.broker.config().slowHandlerThreshold()
	slow := time.AfterFunc(threshold, func() {
		endpoint.broker.warn(endpoint.owner, "consumer handler still runs after %s; bound it with HandlerTimeout below the broker's consumer_timeout", threshold)
	})
	disposition, err := handle(handlerCtx, consumer, delivery.Message)
	slow.Stop()
	cancel()
	code := handlerCode(err)
	if code != "" {
		endpoint.stats.fail(code)
	}
	var settled error
	switch disposition {
	case Accepted:
		settled = delivery.Ack()
	case Rejected:
		settled = delivery.Reject()
	default:
		// The retry copy is published even when the handler deadline passed.
		disposition, settled = delivery.retry(ctx, stop, policy.Retry)
	}
	switch disposition {
	case Accepted:
		endpoint.stats.accepted.Add(1)
	case Rejected:
		endpoint.stats.rejected.Add(1)
	default:
		endpoint.stats.retried.Add(1)
	}
	if settled != nil {
		endpoint.stats.settleFailures.Add(1)
		endpoint.stats.fail(CodeSettleFailed)
		endpoint.broker.report(endpoint.owner, CodeSettleFailed, "consumer could not settle a message as %s: %s", disposition, settled)
	}
	switch code {
	case CodeHandlerPanic:
		endpoint.broker.report(endpoint.owner, code, "consumer recovered a handler panic: %s", err)
	case CodeHandlerError:
		endpoint.broker.report(endpoint.owner, code, "consumer handled a message as %s with an error: %s", disposition, err)
	}
}

// handlerCode is the status code of a handler error, or empty.
func handlerCode(err error) string {
	switch {
	case errors.Is(err, errHandlerPanic):
		return CodeHandlerPanic
	case err != nil:
		return CodeHandlerError
	}
	return ""
}

// errHandlerPanic marks a recovered handler panic.
var errHandlerPanic = errors.New("rmq: handler panicked")

// handle calls the handler and normalizes the outcome: an error with Accepted,
// an unknown disposition and a panic all become Retrying.
func handle(ctx context.Context, consumer IConsumer, message Message) (disposition Disposition, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			disposition, err = Retrying, fmt.Errorf("%w: %v", errHandlerPanic, recovered)
		}
	}()
	disposition, err = consumer.Handle(ctx, message)
	if disposition != Rejected && (disposition != Accepted || err != nil) {
		disposition = Retrying
	}
	return disposition, err
}

func uniqueQueues(consumers []IConsumer) error {
	seen := make(map[string]struct{}, len(consumers))
	for _, consumer := range consumers {
		if react.IsNil(consumer) {
			return fmt.Errorf("%w: a source returned a nil consumer", ErrEndpoint)
		}
		queue := consumer.Queue()
		if _, duplicate := seen[queue]; duplicate {
			return fmt.Errorf("%w: two consumers of queue %q", ErrEndpoint, queue)
		}
		seen[queue] = struct{}{}
	}
	return nil
}
