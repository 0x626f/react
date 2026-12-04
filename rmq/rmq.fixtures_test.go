package rmq

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/rabbitmq/amqp091-go"
)

// fakeChannel records declarations and serves deliveries from a channel.
type fakeChannel struct {
	plainChannel

	mu       sync.Mutex
	calls    []string
	rejected map[string]error
	incoming chan amqp091.Delivery
	qos      int
	// declaring, when set, runs before each recorded call.
	declaring func(call string)
	// cancelling, when set, holds the end of a cancelled consumer's stream
	// until it closes, as a broker slow to confirm the cancellation does.
	cancelling chan struct{}
}

func (channel *fakeChannel) record(call string) error {
	if channel.declaring != nil {
		channel.declaring(call)
	}
	channel.mu.Lock()
	defer channel.mu.Unlock()
	channel.calls = append(channel.calls, call)
	return channel.rejected[call]
}

// Close records the call; the fake stays usable, because the tests hand one
// channel to every caller.
func (channel *fakeChannel) Close() error {
	channel.mu.Lock()
	channel.plainChannel.closed = true
	channel.mu.Unlock()
	return channel.record("close")
}

func (channel *fakeChannel) IsClosed() bool {
	channel.mu.Lock()
	defer channel.mu.Unlock()
	return channel.plainChannel.closed
}

// declarations are the recorded calls without channel closes.
func (channel *fakeChannel) declarations() []string {
	return slices.DeleteFunc(channel.recorded(), func(call string) bool { return call == "close" })
}

// lastCall is the most recent recorded call.
func (channel *fakeChannel) lastCall() string {
	calls := channel.recorded()
	if len(calls) == 0 {
		return ""
	}
	return calls[len(calls)-1]
}

func (channel *fakeChannel) recorded() []string {
	channel.mu.Lock()
	defer channel.mu.Unlock()
	return slices.Clone(channel.calls)
}

func (channel *fakeChannel) QueueDeclare(name string, _, _, _, _ bool, _ Args) (amqp091.Queue, error) {
	return amqp091.Queue{Name: name}, channel.record("queue " + name)
}

func (channel *fakeChannel) ExchangeDeclare(name string, _ string, _, _, _, _ bool, _ Args) error {
	return channel.record("exchange " + name)
}

func (channel *fakeChannel) QueueBind(queue, key, exchange string, _ bool, _ Args) error {
	return channel.record(fmt.Sprintf("route %s>%s:%s", exchange, queue, key))
}

func (channel *fakeChannel) Qos(prefetch, _ int, _ bool) error {
	channel.mu.Lock()
	defer channel.mu.Unlock()
	channel.qos = prefetch
	return nil
}

func (channel *fakeChannel) ConsumeWithContext(ctx context.Context, queue string, _ string, _, _, _, _ bool, _ Args) (<-chan amqp091.Delivery, error) {
	if err := channel.record("consume " + queue); err != nil {
		return nil, err
	}
	// Like amqp091, the stream closes once ctx ends and the consumer is
	// cancelled, or when the channel is lost (incoming closed).
	channel.mu.Lock()
	incoming, stream, cancelling := channel.incoming, make(chan amqp091.Delivery), channel.cancelling
	channel.mu.Unlock()
	go func() {
		defer close(stream)
		defer func() {
			if cancelling != nil && ctx.Err() != nil {
				<-cancelling
			}
		}()
		for {
			select {
			case delivery, open := <-incoming:
				if !open {
					return
				}
				select {
				case stream <- delivery:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return stream, nil
}

// fakeBroker is a Service whose channels are the given fake.
func fakeBroker(t testing.TB, channel *fakeChannel) *Service {
	t.Helper()
	ready := make(chan struct{})
	close(ready)
	service := &Service{ready: ready}
	service.Ctx = t.Context()
	service.open = func() (IChannel, error) { return channel, nil }
	return service
}

// recordedAcknowledger records how deliveries were settled.
type recordedAcknowledger struct {
	mu       sync.Mutex
	settled  []string
	settling chan string
}

func newAcknowledger() *recordedAcknowledger {
	return &recordedAcknowledger{settling: make(chan string, 64)}
}

func (acknowledger *recordedAcknowledger) note(outcome string) error {
	acknowledger.mu.Lock()
	acknowledger.settled = append(acknowledger.settled, outcome)
	acknowledger.mu.Unlock()
	acknowledger.settling <- outcome
	return nil
}

func (acknowledger *recordedAcknowledger) Ack(uint64, bool) error { return acknowledger.note("ack") }
func (acknowledger *recordedAcknowledger) Nack(_ uint64, _ bool, requeue bool) error {
	if requeue {
		return acknowledger.note("requeue")
	}
	return acknowledger.note("nack")
}
func (acknowledger *recordedAcknowledger) Reject(_ uint64, requeue bool) error {
	if requeue {
		return acknowledger.note("requeue")
	}
	return acknowledger.note("reject")
}

func deliveryOf(acknowledger amqp091.Acknowledger, id string, retries int) amqp091.Delivery {
	headers := Args{}
	if retries > 0 {
		headers[RetryCountHeader] = int64(retries)
	}
	return amqp091.Delivery{Acknowledger: acknowledger, MessageId: id, Body: []byte(id), Headers: headers}
}

// recordingLifecycle is a react.ILifecycle that keeps its hooks.
type recordingLifecycle struct {
	mu          sync.Mutex
	preShutdown []func()
	shutdown    []func()
}

func (lifecycle *recordingLifecycle) Await()              {}
func (lifecycle *recordingLifecycle) AddHook(hook func()) { lifecycle.add(&lifecycle.shutdown, hook) }
func (lifecycle *recordingLifecycle) AddPreShutdownHook(hook func()) {
	lifecycle.add(&lifecycle.preShutdown, hook)
}
func (lifecycle *recordingLifecycle) DeriveContext() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}
func (lifecycle *recordingLifecycle) add(tier *[]func(), hook func()) {
	lifecycle.mu.Lock()
	defer lifecycle.mu.Unlock()
	*tier = append(*tier, hook)
}

// Shutdown runs the pre-shutdown hooks, then the shutdown hooks, each group in
// reverse registration order, as the application lifecycle does.
func (lifecycle *recordingLifecycle) Shutdown() error {
	lifecycle.mu.Lock()
	preShutdown, shutdown := slices.Clone(lifecycle.preShutdown), slices.Clone(lifecycle.shutdown)
	lifecycle.mu.Unlock()
	slices.Reverse(preShutdown)
	slices.Reverse(shutdown)
	hooks := slices.Concat(preShutdown, shutdown)
	for _, hook := range hooks {
		hook()
	}
	return nil
}

// fakeConnection is an IConnection whose channels come from Service.open.
type fakeConnection struct {
	mu     sync.Mutex
	closed bool
	// blocks is the listener NotifyBlocked registered; a test sends to it as
	// the broker does at a resource alarm.
	blocks chan amqp091.Blocking
	// channels counts the calls of Channel.
	channels int
	// closing closes with the connection; nil until whenClosed asks for it.
	closing chan struct{}
}

// whenClosed closes once the connection is closed.
func (connection *fakeConnection) whenClosed() <-chan struct{} {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	if connection.closing == nil {
		connection.closing = make(chan struct{})
		if connection.closed {
			close(connection.closing)
		}
	}
	return connection.closing
}

func (connection *fakeConnection) NotifyClose(notifications chan Error) chan Error {
	return notifications
}

func (connection *fakeConnection) NotifyBlocked(blocks chan amqp091.Blocking) chan amqp091.Blocking {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	connection.blocks = blocks
	return blocks
}

// block sends a block or an unblock to the registered listener.
func (connection *fakeConnection) block(block amqp091.Blocking) {
	connection.mu.Lock()
	blocks := connection.blocks
	connection.mu.Unlock()
	blocks <- block
}

func (connection *fakeConnection) IsClosed() bool {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	return connection.closed
}

func (connection *fakeConnection) Channel() (*amqp091.Channel, error) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	connection.channels++
	return nil, errConnectionLost
}

func (connection *fakeConnection) Close() error {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	if !connection.closed && connection.closing != nil {
		close(connection.closing)
	}
	connection.closed = true
	return nil
}

// opened is the number of channels asked of the connection.
func (connection *fakeConnection) opened() int {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	return connection.channels
}

// scriptedConsumer is an IConsumer whose handler is a function.
type scriptedConsumer struct {
	queue    string
	policy   ConsumerPolicy
	topology Topology
	handle   func(ctx context.Context, message Message) (Disposition, error)
}

func (consumer *scriptedConsumer) Topology() Topology     { return consumer.topology }
func (consumer *scriptedConsumer) Queue() string          { return consumer.queue }
func (consumer *scriptedConsumer) Policy() ConsumerPolicy { return consumer.policy }
func (consumer *scriptedConsumer) Handle(ctx context.Context, message Message) (Disposition, error) {
	return consumer.handle(ctx, message)
}

// gatedConsumer reads its topology only after gate closes.
type gatedConsumer struct {
	scriptedConsumer
	gate <-chan struct{}
}

func (consumer *gatedConsumer) Topology() Topology {
	<-consumer.gate
	return consumer.scriptedConsumer.Topology()
}

func jobsConsumer(policy ConsumerPolicy, handle func(context.Context, Message) (Disposition, error)) *scriptedConsumer {
	return &scriptedConsumer{
		queue:    "jobs",
		policy:   policy,
		topology: Topology{Queues: Queues(NewQueue("jobs").SetDurable(true))},
		handle:   handle,
	}
}

type staticProvider struct{ topology Topology }

func (provider *staticProvider) Topology() Topology                          { return provider.topology }
func (provider *staticProvider) Publish(context.Context, *Publication) error { return nil }

// documents is a topology with an exchange, a queue with a dead-letter queue
// and a route.
func documents() Topology {
	return Topology{
		Exchanges: Exchanges(NewExchange("documents").SetKind("topic").SetDurable(true)),
		Queues:    Queues(NewQueue("documents.index").SetDurable(true).WithDeadLetterQueue()),
		Routes:    Routes(&Route{Exchange: "documents", Queue: "documents.index", RoutingKey: "document.created"}),
	}
}

// jobsDelivery is raw as a delivery from the jobs queue.
func jobsDelivery(raw amqp091.Delivery) *Delivery {
	return &Delivery{Message: newMessage(&raw, "jobs"), raw: raw, queue: "jobs"}
}

// testRetry is a valid retry policy for tests that do not exercise retries.
var testRetry = RetryPolicy{Budget: 3}

// lose closes the stream of the current consumer, as a lost channel does,
// and makes the next consume fail with refusal when it is not nil.
func (channel *fakeChannel) lose(refusal error) {
	channel.mu.Lock()
	lost := channel.incoming
	channel.incoming = make(chan amqp091.Delivery, 1)
	channel.rejected = map[string]error{"consume jobs": refusal}
	channel.mu.Unlock()
	close(lost)
}

// accept clears every refusal.
func (channel *fakeChannel) accept() {
	channel.mu.Lock()
	channel.rejected = nil
	channel.mu.Unlock()
}

// plainChannel is an IChannel that declares and consumes nothing and has no
// publisher confirms; the fakes build on it.
type plainChannel struct {
	closed bool
}

func (channel *plainChannel) NotifyClose(notifications chan Error) chan Error { return notifications }
func (channel *plainChannel) IsClosed() bool                                  { return channel.closed }
func (channel *plainChannel) Close() error {
	channel.closed = true
	return nil
}
func (channel *plainChannel) QueueDeclare(string, bool, bool, bool, bool, Args) (amqp091.Queue, error) {
	return amqp091.Queue{}, nil
}
func (channel *plainChannel) ExchangeDeclare(string, string, bool, bool, bool, bool, Args) error {
	return nil
}
func (channel *plainChannel) QueueBind(string, string, string, bool, Args) error { return nil }
func (channel *plainChannel) ConsumeWithContext(context.Context, string, string, bool, bool, bool, bool, Args) (<-chan amqp091.Delivery, error) {
	return nil, nil
}
func (channel *plainChannel) Qos(int, int, bool) error                          { return nil }
func (channel *plainChannel) QueueDelete(string, bool, bool, bool) (int, error) { return 0, nil }
func (channel *plainChannel) QueueInspect(string) (amqp091.Queue, error)        { return amqp091.Queue{}, nil }
func (channel *plainChannel) Get(string, bool) (amqp091.Delivery, bool, error) {
	return amqp091.Delivery{}, false, nil
}
