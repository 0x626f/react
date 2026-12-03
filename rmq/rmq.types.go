package rmq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

type Args = amqp091.Table
type Error = *amqp091.Error

type OutcomeMessage = amqp091.Publishing

// readPositiveInt is value as an integer, zero when it is negative or not a
// number: a foreign header must not grant a message more retries.
func readPositiveInt(value any) int {
	var number int64
	switch x := value.(type) {
	case int:
		number = int64(x)
	case int32:
		number = int64(x)
	case int64:
		number = x
	case string:
		parsed, err := strconv.ParseInt(x, 10, 64)
		if err != nil {
			return 0
		}
		number = parsed
	}
	return int(max(min(number, math.MaxInt32), 0))
}

type Queue struct {
	Name       string
	Durable    bool
	AutoDelete bool
	Exclusive  bool
	NoWait     bool
	Args       Args

	Bindings []*Binding
	derived  []*Queue
}

func NewQueue(name string) *Queue {
	return &Queue{Name: name}
}

func (queue *Queue) SetName(name string) *Queue {
	queue.Name = name
	return queue
}

func (queue *Queue) SetDurable(durable bool) *Queue {
	queue.Durable = durable
	return queue
}

func (queue *Queue) SetAutoDelete(autoDelete bool) *Queue {
	queue.AutoDelete = autoDelete
	return queue
}

func (queue *Queue) SetExclusive(exclusive bool) *Queue {
	queue.Exclusive = exclusive
	return queue
}

func (queue *Queue) SetNoWait(noWait bool) *Queue {
	queue.NoWait = noWait
	return queue
}

func (queue *Queue) SetArgs(args Args) *Queue {
	queue.Args = args
	return queue
}

func (queue *Queue) SetBindings(bindings ...*Binding) *Queue {
	queue.Bindings = bindings
	return queue
}

func (queue *Queue) AddBindings(bindings ...*Binding) *Queue {
	queue.Bindings = append(queue.Bindings, bindings...)
	return queue
}

func (queue *Queue) SetMessageTTL(ttl time.Duration) *Queue {
	queue.ensureArgs()
	queue.Args["x-message-ttl"] = int32(ttl / time.Millisecond)
	return queue
}

func (queue *Queue) SetDLQ(exchange *Exchange, key string) *Queue {
	queue.ensureArgs()
	queue.Args["x-dead-letter-exchange"] = exchange.Name
	queue.Args["x-dead-letter-routing-key"] = key
	return queue
}

// WithDeadLetterQueue dead-letters rejected and expired messages of the queue
// into its own <name><suffix> queue (".dlq" without a suffix) through the
// default exchange. CreateQueues declares the dead-letter queue with the
// queue's durability.
func (queue *Queue) WithDeadLetterQueue(suffix ...string) *Queue {
	name := queue.Name + ".dlq"
	if len(suffix) > 0 && suffix[0] != "" {
		name = queue.Name + suffix[0]
	}
	queue.ensureArgs()
	queue.Args["x-dead-letter-exchange"] = ""
	queue.Args["x-dead-letter-routing-key"] = name
	queue.derived = append(queue.derived, &Queue{Name: name, Durable: queue.Durable, AutoDelete: queue.AutoDelete, NoWait: queue.NoWait})
	return queue
}

// DeadLetterQueues are the queues WithDeadLetterQueue added.
func (queue *Queue) DeadLetterQueues() []*Queue { return slices.Clone(queue.derived) }

func (queue *Queue) ensureArgs() {
	if queue.Args == nil {
		queue.Args = Args{}
	}
}

type Binding struct {
	Key      string
	Exchange *Exchange
	NoWait   bool
	Args     Args
}

func (binding *Binding) SetKey(key string) *Binding {
	binding.Key = key
	return binding
}

func (binding *Binding) SetExchange(exchange *Exchange) *Binding {
	binding.Exchange = exchange
	return binding
}

func (binding *Binding) SetNoWait(noWait bool) *Binding {
	binding.NoWait = noWait
	return binding
}

func (binding *Binding) SetArgs(args Args) *Binding {
	binding.Args = args
	return binding
}

type Exchange struct {
	Name       string
	Kind       string
	Durable    bool
	AutoDelete bool
	Internal   bool
	NoWait     bool
	Args       Args
}

func NewExchange(name string) *Exchange {
	return &Exchange{Name: name}
}

func (exchange *Exchange) SetName(name string) *Exchange {
	exchange.Name = name
	return exchange
}

func (exchange *Exchange) SetKind(kind string) *Exchange {
	exchange.Kind = kind
	return exchange
}

func (exchange *Exchange) SetDurable(durable bool) *Exchange {
	exchange.Durable = durable
	return exchange
}

func (exchange *Exchange) SetAutoDelete(autoDelete bool) *Exchange {
	exchange.AutoDelete = autoDelete
	return exchange
}

func (exchange *Exchange) SetInternal(internal bool) *Exchange {
	exchange.Internal = internal
	return exchange
}

func (exchange *Exchange) SetNoWait(noWait bool) *Exchange {
	exchange.NoWait = noWait
	return exchange
}

func (exchange *Exchange) SetArgs(args Args) *Exchange {
	exchange.Args = args
	return exchange
}

// Routing says what the broker does with a publication no queue takes. Its
// zero value is invalid, so every publication states it.
type Routing uint8

const (
	// Mandatory makes the broker return a publication no queue takes:
	// PublishConfirmed fails with ErrUnroutable. Produce does not wait for
	// the broker, so it never sees the return.
	Mandatory Routing = iota + 1
	// Discardable lets the broker drop a publication no queue takes; a
	// confirmed publication still succeeds.
	Discardable
)

// Publication is one message to publish. Build it with NewPublication, which
// takes every property; a publication without a Routing fails to publish
// with ErrPublication.
type Publication struct {
	// Destination is the routing key; on the default exchange, the queue.
	Destination string
	Routing     Routing
	Message     OutcomeMessage
}

// NewPublication is a publication of message to destination with routing.
func NewPublication(destination string, routing Routing, message OutcomeMessage) *Publication {
	return &Publication{Destination: destination, Routing: routing, Message: message}
}

// validate rejects a missing publication or one without a known Routing.
func (publication *Publication) validate() error {
	if publication == nil {
		return fmt.Errorf("%w: publication is required", ErrPublication)
	}
	switch publication.Routing {
	case Mandatory, Discardable:
		return nil
	}
	return fmt.Errorf("%w: routing %d is neither Mandatory nor Discardable", ErrPublication, publication.Routing)
}

func Bind(exchange *Exchange, keys ...string) (bindings []*Binding) {
	for _, key := range keys {
		bindings = append(bindings, &Binding{
			Key:      key,
			Exchange: exchange,
		})
	}
	return
}

func MultiBind(bindings ...[]*Binding) (result []*Binding) {
	for _, binding := range bindings {
		result = append(result, binding...)
	}
	return
}

var (
	// ErrTopology rejects an invalid topology: an unnamed resource, a route to
	// a resource the topology does not declare, or a descriptor declared twice
	// with different properties.
	ErrTopology = errors.New("rmq: invalid topology")
	// ErrTopologyConflict reports a resource that two owners declared with
	// different properties. The error names both owners.
	ErrTopologyConflict = errors.New("rmq: topology conflict")
	// ErrTopologyNotReady reports a publication to a registered exchange while
	// the registry is not applied on the current connection. It is retryable.
	ErrTopologyNotReady = errors.New("rmq: topology is not ready")
	// ErrPolicy rejects an invalid ConsumerPolicy.
	ErrPolicy = errors.New("rmq: invalid consumer policy")
	// ErrEndpoint rejects an invalid endpoint registration or an endpoint that
	// cannot start, such as two consumers of one queue in a source.
	ErrEndpoint = errors.New("rmq: invalid endpoint")
	// ErrPublication rejects a publication without a Routing.
	ErrPublication = errors.New("rmq: invalid publication")
)

const (
	// RetryCountHeader carries the number of retries a message has had. The
	// endpoint increments it on each retry copy, so it survives reconnects.
	RetryCountHeader = "x-react-retry-count"
	// OriginalExchangeHeader and OriginalRoutingKeyHeader carry the exchange
	// and routing key a message was first published with. A retry copy goes
	// through the default exchange, so Message reads them from these headers
	// to show the handler the original route.
	OriginalExchangeHeader   = "x-react-original-exchange"
	OriginalRoutingKeyHeader = "x-react-original-routing-key"
)

// IConsumer is a queue consumer. Values are plain: their constructors inject
// what they need, and the registration reads Topology, Queue and Policy at each
// managed start.
type IConsumer interface {
	Topology() Topology
	// Queue is the subscribed queue; it must be declared in Topology.
	Queue() string
	Policy() ConsumerPolicy
	// Handle processes one message. An error with Accepted is treated as
	// Retrying.
	Handle(ctx context.Context, message Message) (Disposition, error)
}

// IProducer is a producer: the value a producer token resolves.
type IProducer interface {
	Topology() Topology
	Publish(ctx context.Context, publication *Publication) error
}

// IConsumerSource enumerates consumers whose number depends on settings. It is
// a singleton resolved once; Consumers is called at each managed start. The
// values it returns are plain and never registered in GIOC.
type IConsumerSource interface {
	Consumers(ctx context.Context) ([]IConsumer, error)
}

// IProducerSource enumerates producers whose number depends on settings.
type IProducerSource interface {
	Producers(ctx context.Context) ([]IProducer, error)
}

// Disposition is the outcome of handling a message.
type Disposition int

const (
	// Accepted acknowledges the message.
	Accepted Disposition = iota + 1
	// Retrying consumes the retry budget and delivers the message again,
	// after the policy's delay. It is the Retry outcome; the name differs
	// because Retry is the legacy retry-state type of this package.
	Retrying
	// Rejected dead-letters the message without retrying it.
	Rejected
)

// String returns the lower-case name of the disposition.
func (disposition Disposition) String() string {
	switch disposition {
	case Accepted:
		return "accepted"
	case Retrying:
		return "retrying"
	case Rejected:
		return "rejected"
	}
	return "unknown(" + strconv.Itoa(int(disposition)) + ")"
}

// Message is one delivery as a handler sees it. Body and Headers are copies.
// Exchange and RoutingKey are the route the message was first published
// with, also on a retry copy.
type Message struct {
	ID          string
	Type        string
	ContentType string
	Body        []byte
	Headers     Args
	Exchange    string
	RoutingKey  string
	Queue       string
	Redelivered bool
	Timestamp   time.Time
	// RetryCount is the number of retries so far, read from RetryCountHeader.
	RetryCount int
}

func newMessage(delivery *amqp091.Delivery, queue string) Message {
	headers := make(Args, len(delivery.Headers))
	maps.Copy(headers, delivery.Headers)
	exchange, routingKey := originalRoute(delivery)
	return Message{
		ID:          delivery.MessageId,
		Type:        delivery.Type,
		ContentType: delivery.ContentType,
		Body:        slices.Clone(delivery.Body),
		Headers:     headers,
		Exchange:    exchange,
		RoutingKey:  routingKey,
		Queue:       queue,
		Redelivered: delivery.Redelivered,
		Timestamp:   delivery.Timestamp,
		RetryCount:  readPositiveInt(delivery.Headers[RetryCountHeader]),
	}
}

// originalRoute is the exchange and routing key delivery was first published
// with: the retry headers when it is a retry copy, otherwise its own route.
func originalRoute(delivery *amqp091.Delivery) (string, string) {
	exchange, retried := delivery.Headers[OriginalExchangeHeader].(string)
	routingKey, keyed := delivery.Headers[OriginalRoutingKeyHeader].(string)
	if !retried || !keyed {
		return delivery.Exchange, delivery.RoutingKey
	}
	return exchange, routingKey
}
