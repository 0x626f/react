package rmq

import (
	"fmt"
	"slices"
	"time"
)

// ConsumerPolicy is how a consumer runs. Every field has a documented zero
// value; nothing is defaulted silently.
//
// Delivery is at least once: a handler can see one message twice, for
// example when the acknowledgement of a confirmed retry copy fails, or when a
// stop gives up on a handler and its message is redelivered while it still
// runs. Handlers must be idempotent, keyed on Message.ID.
type ConsumerPolicy struct {
	// Concurrency is the number of handlers running at once; at least 1.
	// Messages are handled in queue order only when it is 1 and no message is
	// retried: a retry copy joins the back of the queue (or of the retry
	// queue).
	Concurrency int
	// Prefetch is the AMQP QoS count; zero means Concurrency.
	Prefetch int
	// HandlerTimeout bounds one Handle call; zero means no deadline. The
	// handler context is detached from intake so accepted work drains on stop.
	// Keep it below the broker's consumer_timeout (30 minutes by default):
	// past it the broker closes the channel and redelivers every message the
	// channel holds unacknowledged.
	HandlerTimeout time.Duration
	// SubscribeTimeout bounds opening the subscription, which waits for the
	// connection while it reconnects; zero means no deadline of its own, so
	// only the owner's context ends the wait. It does not limit the
	// subscription's life, nor the restores after a lost channel. A consumer
	// started by the runtime sets it below the runtime's start duration.
	SubscribeTimeout time.Duration
	// DrainTimeout bounds waiting for active handlers on stop; zero means wait
	// until they settle. When it passes, the handler contexts are cancelled.
	// With a zero DrainTimeout, a zero HandlerTimeout and no runtime stop
	// duration, one stuck handler holds shutdown forever: production
	// consumers set at least one of them.
	DrainTimeout time.Duration
	Retry        RetryPolicy
	// DiscardRejected lets the consumer run on a queue whose topology has no
	// dead-letter route (x-dead-letter-exchange): a Rejected message, or one
	// whose retry budget is spent, is then discarded by the broker. Set it
	// also when a broker policy, not the topology, routes dead letters.
	// Without it, such a queue fails the start with ErrEndpoint.
	DiscardRejected bool
}

// RetryPolicy is the retry budget and pacing of one consumer.
type RetryPolicy struct {
	// Budget is the number of retries before the message is rejected to the
	// queue's dead-letter route. Zero means no budget, which needs a positive
	// Delay: an unbounded, undelayed retry would cycle a message that always
	// fails at full speed and, with Concurrency 1, block the queue.
	Budget int
	// Delay is the first retry delay. Zero sends the retry copy to the back of
	// the queue itself, which needs a positive Budget. A positive Delay
	// uses the consumer's "<queue>.retry" queue: a confirmed copy with a
	// per-message expiration dead-letters back to the queue, then the original
	// is acknowledged. RabbitMQ expires only messages at the head of a queue,
	// so a copy behind a longer delay waits for it: the delay is a minimum.
	Delay time.Duration
	// MaxDelay caps the exponential growth of Delay (it doubles with each
	// retry); zero keeps Delay constant.
	MaxDelay time.Duration
	// PublishTimeout bounds publishing one retry copy and waiting for its
	// confirmation. It does not wait for a reconnect: a copy made while the
	// connection recovers fails at once with ErrTopologyNotReady, and the
	// original is requeued after the pause Delivery.Retry describes. Zero
	// means no deadline: the handler slot stays busy until the copy is
	// confirmed or the connection fails it.
	PublishTimeout time.Duration
}

func (policy ConsumerPolicy) validate() error {
	switch {
	case policy.Concurrency < 1:
		return fmt.Errorf("%w: concurrency must be at least 1", ErrPolicy)
	case policy.Prefetch < 0:
		return fmt.Errorf("%w: prefetch must not be negative", ErrPolicy)
	case policy.HandlerTimeout < 0 || policy.DrainTimeout < 0 || policy.SubscribeTimeout < 0:
		return fmt.Errorf("%w: timeouts must not be negative", ErrPolicy)
	}
	return policy.Retry.validate()
}

func (policy RetryPolicy) validate() error {
	switch {
	case policy.Budget < 0:
		return fmt.Errorf("%w: retry budget must not be negative", ErrPolicy)
	case policy.Delay < 0 || policy.MaxDelay < 0 || policy.PublishTimeout < 0:
		return fmt.Errorf("%w: retry delays must not be negative", ErrPolicy)
	case policy.Budget == 0 && policy.Delay == 0:
		return fmt.Errorf("%w: retry needs a budget or a delay", ErrPolicy)
	case policy.Delay > 0 && policy.Delay < time.Millisecond:
		return fmt.Errorf("%w: retry delay is at least one millisecond", ErrPolicy)
	case policy.MaxDelay > 0 && policy.MaxDelay < policy.Delay:
		return fmt.Errorf("%w: retry maxDelay must not be below delay", ErrPolicy)
	}
	return nil
}

// prefetch is the QoS count of the policy.
func (policy ConsumerPolicy) prefetch() int {
	if policy.Prefetch > 0 {
		return policy.Prefetch
	}
	return policy.Concurrency
}

// delay is the delay before retry number count (zero for the first retry).
func (policy RetryPolicy) delay(count int) time.Duration {
	if policy.MaxDelay == 0 || policy.Delay == 0 {
		return policy.Delay
	}
	delay := policy.Delay
	for range min(count, 62) {
		if delay >= policy.MaxDelay {
			break
		}
		delay *= 2
	}
	return min(delay, policy.MaxDelay)
}

// retryQueue is the delayed retry queue of queue.
func retryQueue(queue string) string { return queue + ".retry" }

// withRetryQueue adds the retry queue of queue to topology when the policy
// delays retries. The retry queue dead-letters through the default exchange
// back to queue.
func withRetryQueue(topology Topology, queue string, policy RetryPolicy) Topology {
	if policy.Delay <= 0 {
		return topology
	}
	declared := declaredQueue(topology, queue)
	// The retry queue lives as long as the queue it feeds, and is as private.
	retry := NewQueue(retryQueue(queue)).SetArgs(Args{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": queue,
	})
	if declared != nil {
		retry.Durable, retry.AutoDelete, retry.Exclusive = declared.Durable, declared.AutoDelete, declared.Exclusive
	}
	topology.Queues = append(slices.Clone(topology.Queues), retry)
	return topology
}

// declaredQueue is the descriptor of queue in topology, or nil.
func declaredQueue(topology Topology, queue string) *Queue {
	if index := slices.IndexFunc(topology.Queues, func(declared *Queue) bool { return declared != nil && declared.Name == queue }); index >= 0 {
		return topology.Queues[index]
	}
	return nil
}

// deadLettered reports whether queue declares a dead-letter route.
func deadLettered(queue *Queue) bool {
	_, routed := queue.Args["x-dead-letter-exchange"]
	return routed
}
