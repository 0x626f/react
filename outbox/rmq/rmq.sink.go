// Package rmq delivers outbox records to RabbitMQ: each destination routes to
// an exchange and routing key, and a record counts as delivered only once the
// broker confirmed it (publisher confirms, mandatory routing).
//
// Deprecated: its routes are fixed when the module is built and it bypasses
// endpoint topology. Deliver records from a sink that calls a producer
// registered with rmq.Register, which keeps the topology ordering.
package rmq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/outbox"
	reactrmq "github.com/0x626f/react/rmq"
	"github.com/rabbitmq/amqp091-go"
)

var (
	// SinkToken resolves the *Sink; nil without RabbitMQ.
	SinkToken = "OutboxRmqSink"
	// ConfigToken resolves the sink's *Config.
	ConfigToken = "OutboxRmqSinkConfig"
	// ErrConfig rejects an invalid sink configuration.
	ErrConfig = errors.New("outbox rmq: invalid configuration")
)

// Route is where one outbox destination publishes.
type Route struct {
	// Exchange is the target exchange; the default exchange when empty.
	Exchange string `json:"exchange,omitempty" yaml:"exchange,omitempty" toml:"exchange,omitempty"`
	// RoutingKey is the routing key; the record's message type when empty.
	RoutingKey string `json:"routingKey,omitempty" yaml:"routingKey,omitempty" toml:"routingKey,omitempty"`
	// Optional delivers a record nobody consumes as dropped instead of
	// retrying it until a queue is bound.
	Optional bool `json:"optional,omitempty" yaml:"optional,omitempty" toml:"optional,omitempty"`
}

// Config routes destinations to RabbitMQ.
type Config struct {
	Routes map[string]Route `json:"routes" yaml:"routes" toml:"routes"`
}

// Validate checks that at least one destination is routed.
func (config *Config) Validate() error {
	if config == nil || len(config.Routes) == 0 {
		return react.InvalidField(ErrConfig, "routes", "at least one destination is required")
	}
	for destination := range config.Routes {
		if destination == "" {
			return react.InvalidField(ErrConfig, "routes", "a destination name is empty")
		}
	}
	return nil
}

// Sink is an outbox.ISink that publishes records to RabbitMQ.
type Sink struct {
	service *reactrmq.Service
	routes  map[string]Route
}

var _ outbox.ISink = (*Sink)(nil)

// SinkInjections are the dependencies of a Sink: the RabbitMQ service and the
// sink's Config.
var SinkInjections = gioc.Inject(react.RmqServiceToken, ConfigToken)

// Module provides the sink (SinkToken) for config. Register it with an outbox
// service for its destinations: service.Register(sink, outbox.DestinationsConfig{Destinations: sink.Destinations()}).
func Module(config Config) *gioc.Module {
	return gioc.NewModule("OutboxRmqSink").Global().Provide(
		gioc.ValueProvider(ConfigToken, &config, true),
		gioc.FactoryProvider(SinkToken, gioc.NewFactory(SinkInjections, gioc.Singleton, NewSink), true),
	)
}

// NewSink builds the sink; without RabbitMQ it returns a nil sink.
func NewSink(injections gioc.Injections) (*Sink, error) {
	injections.Require(SinkInjections...)
	service, _ := gioc.Resolve[*reactrmq.Service](react.RmqServiceToken, injections)
	if service == nil {
		return nil, nil
	}
	config, _ := gioc.Resolve[*Config](ConfigToken, injections)
	if err := config.Validate(); err != nil {
		return nil, err
	}
	routes := make(map[string]Route, len(config.Routes))
	maps.Copy(routes, config.Routes)
	return &Sink{service: service, routes: routes}, nil
}

// Destinations are the routed destinations, sorted.
func (sink *Sink) Destinations() []string {
	destinations := slices.AppendSeq(make([]string, 0, len(sink.routes)), maps.Keys(sink.routes))
	slices.Sort(destinations)
	return destinations
}

// Deliver publishes record and returns once the broker confirmed it. An
// unrouted destination is a terminal error; an unroutable publication is
// retried unless its route is optional.
func (sink *Sink) Deliver(ctx context.Context, record outbox.Record) error {
	route, ok := sink.routes[record.Destination]
	if !ok {
		return &outbox.TerminalError{Err: fmt.Errorf("outbox rmq: destination %q is not routed", record.Destination)}
	}
	err := reactrmq.PublishConfirmed(ctx, sink.service, route.Exchange, publication(route, record))
	if errors.Is(err, reactrmq.ErrUnroutable) && route.Optional {
		return nil
	}
	return err
}

func publication(route Route, record outbox.Record) *reactrmq.Publication {
	key := route.RoutingKey
	if key == "" {
		key = record.MessageType
	}
	headers := amqp091.Table{}
	for name, value := range record.Headers {
		headers[name] = value
	}
	contentType := record.Headers["content-type"]
	if contentType == "" {
		contentType = "application/json"
	}
	routing := reactrmq.Mandatory
	if route.Optional {
		routing = reactrmq.Discardable
	}
	return reactrmq.NewPublication(key, routing, amqp091.Publishing{
		MessageId: string(record.ID), Type: record.MessageType, ContentType: contentType,
		DeliveryMode: amqp091.Persistent, Headers: headers, Body: slices.Clone(record.Payload),
	})
}
