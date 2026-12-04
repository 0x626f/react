---
name: react-rmq
description: Consume and publish RabbitMQ messages with github.com/0x626f/react/rmq. Use when adding queue consumers or producers, declaring exchanges, queues, routes and dead-letter queues, choosing a consumer policy (concurrency, prefetch, timeouts, retry budget and delay), publishing with confirms, handling broker errors, wiring rmq readiness, or testing endpoints. Triggers: RabbitMQ, AMQP, rmq, reactrmq, queue, exchange, routing key, binding, topology, consumer, producer, publish, PublishConfirmed, confirm, dead letter, DLQ, retry, prefetch, ConsumerPolicy, Disposition, Accepted, Retrying, Rejected, broker, message handler. Read react-usage first. Not for transactional publishing from a database write (react-outbox-inbox, which delivers through an rmq producer).
---

# RabbitMQ with `rmq`

For a project that depends on react. Read [react-usage](../react-usage/SKILL.md)
first. The full reference is `rmq/README.md` in react (config fields,
reconnection, topology registry, retry mechanics, status codes). Import the
package as `reactrmq`.

## 1. The model

- `reactrmq.Register(reactrmq.Options().WithConsumers(…).WithProducers(…))`
  is the **only** entry point and a container holds one. It brings the
  shared `*reactrmq.Service` (two reconnecting connections: consumers and
  publishing) built from `reactrmq.ModuleConfigToken`.
- Endpoints are plain values built by gioc constructors. The registration
  adds `reactrmq.ServiceToken`, the runtime service, the application context
  and lifecycle to their injections, registers them with the runtime and
  starts them. The graph needs `runtime.Register` and a configuration store.
- Without a `ModuleConfig` the service resolves nil and composition of
  endpoints fails; make the broker required where endpoints are registered,
  or leave the registration out.

## 2. A consumer

```go
// orders.consumer.go
type Consumer struct{ orders *Service }

var ConsumerInjections = gioc.Inject(ServiceToken)

func NewConsumer(values gioc.Injections) (reactrmq.IConsumer, error) {
	values.Require(ConsumerInjections...)
	return &Consumer{orders: gioc.MustResolve[*Service](ServiceToken, values)}, nil
}

func (consumer *Consumer) Queue() string { return "orders.payments" }

func (consumer *Consumer) Topology() reactrmq.Topology {
	return reactrmq.Topology{
		Exchanges: reactrmq.Exchanges(reactrmq.NewExchange("payments").SetKind("topic").SetDurable(true)),
		Queues:    reactrmq.Queues(reactrmq.NewQueue("orders.payments").SetDurable(true).WithDeadLetterQueue()),
		Routes:    reactrmq.Routes(&reactrmq.Route{Exchange: "payments", Queue: "orders.payments", RoutingKey: "payment.settled"}),
	}
}

func (consumer *Consumer) Policy() reactrmq.ConsumerPolicy {
	return reactrmq.ConsumerPolicy{
		Concurrency:    4,
		HandlerTimeout: time.Minute, // below the broker's consumer_timeout
		DrainTimeout:   10 * time.Second,
		Retry:          reactrmq.RetryPolicy{Budget: 5, Delay: time.Second, MaxDelay: time.Minute},
	}
}

func (consumer *Consumer) Handle(ctx context.Context, message reactrmq.Message) (reactrmq.Disposition, error) {
	var event PaymentSettled
	if err := json.Unmarshal(message.Body, &event); err != nil {
		return reactrmq.Rejected, err // never succeeds: dead-letter it
	}
	if err := consumer.orders.MarkPaid(ctx, message.ID, event); err != nil {
		return reactrmq.Retrying, err
	}
	return reactrmq.Accepted, nil
}
```

- `Accepted` acknowledges; `Retrying` spends the retry budget and redelivers
  (a confirmed copy to the queue or to `<queue>.retry`); `Rejected` sends to
  the dead-letter route. An error with `Accepted`, a panic or an unknown
  outcome count as `Retrying`.
- **Delivery is at least once**: make handlers idempotent by `Message.ID`
  (or accept through the inbox, react-outbox-inbox).
- Every policy needs: a `Retry` with a budget, a delay or both (a zero
  `Retry` is invalid); a dead-letter route on the queue
  (`WithDeadLetterQueue()` adds `<queue>.dlq`) or `DiscardRejected: true`;
  and `DrainTimeout` or `HandlerTimeout` so a stuck handler cannot hold
  shutdown.
- Order holds only with `Concurrency: 1` and no retries.
- The handler's `ctx` is detached from intake so accepted work drains on
  stop; honor it.

## 3. A producer

```go
// orders.producer.go
type Producer struct{ broker *reactrmq.Service }

func NewProducer(values gioc.Injections) (reactrmq.IProducer, error) {
	return &Producer{broker: reactrmq.ResolveService(values)}, nil
}

func (producer *Producer) Topology() reactrmq.Topology {
	return reactrmq.Topology{Exchanges: reactrmq.Exchanges(reactrmq.NewExchange("orders").SetKind("topic").SetDurable(true))}
}

func (producer *Producer) Publish(ctx context.Context, publication *reactrmq.Publication) error {
	return reactrmq.PublishConfirmed(ctx, producer.broker, "orders", publication)
}
```

- Build publications with `reactrmq.NewPublication(routingKey, routing,
  message)`. `routing` has no default: `reactrmq.Mandatory` fails an
  unroutable message with `ErrUnroutable`; `reactrmq.Discardable` lets the
  broker drop it.
- `PublishConfirmed` returns once the broker confirmed. Handle with
  `errors.Is`: `ErrUnroutable`, `ErrNacked` (refused), `ErrBlocked` (a
  resource alarm; nothing sent, retry later), `ErrTopologyNotReady`
  (recovering; retryable). A timeout or a lost connection after the send is
  uncertain: retry, and keep consumers idempotent.
- When the message must follow a database commit, don't publish from the
  transaction: append to the outbox and publish from its sink.

## 4. Register

```go
broker := reactrmq.Register(reactrmq.Options().
	WithConsumers(reactrmq.Consumer(orders.ConsumerToken, orders.ConsumerInjections, orders.NewConsumer)).
	WithProducers(reactrmq.Producer(orders.ProducerToken, nil, orders.NewProducer))).
	Import(ordersModule) // the modules the constructors resolve from
```

- **Order is a construction edge**: an endpoint starts after the tokens it
  injects. A producer starts before every service that injects it; a
  consumer after the collaborators its handler uses.
- Consumer tokens are private to the module; producer tokens are exported to
  the modules that import the result.
- `ConsumerSource` and `ProducerSource` register endpoints whose number
  depends on settings; members are registered as `<token>[<member>]`, so a
  token never contains `[` or `]`.
- Start failures fail composition: a broker rejection, an invalid policy, a
  queue missing from the topology, a queue without a dead-letter route.
- Configuration: project `reactrmq.ModuleConfigToken` from the process
  config (`RMQ_URL`, or `host`, `port`, `user`, `password`, `virtualHost`,
  `tls`) or use `reactrmq.ProvideModuleConfig`.

## 5. Topology rules

- Declare topology in each endpoint's `Topology()`: it is reapplied after
  every reconnect. `Service.CreateQueues` and friends are not.
- A topology is self-contained: a `Route` references only exchanges and
  queues declared in the same value. Leave `Queue.Bindings` empty.
- Equivalent declarations across endpoints merge; different properties for
  one resource fail with `ErrTopologyConflict`. Nothing is ever deleted from
  the broker.

## 6. Shutdown, readiness, status

- At shutdown endpoints stop in a pre-shutdown hook (intake ends, handlers
  drain up to `DrainTimeout`), then the connection closes. Add no hook.
- Wire `Service.Readiness().Consumers` into readiness: a consumer whose
  queue is gone keeps the connection healthy. `Service.Probe` checks the
  connection; `Service.Endpoints()` lists per-endpoint counts and a safe
  `LastError` code.

## 7. Tests

- Unit-test `Handle`, `Policy` and `Topology` directly with a
  `reactrmq.Message` value.
- Integration tests run against a real broker, gated by an environment
  variable, and skip naming it when it is absent.

## 8. Checklist

- [ ] One `reactrmq.Register` per container, with `runtime.Register` and a
      configuration store in the graph.
- [ ] Each consumer: a self-contained topology, a dead-letter route (or
      `DiscardRejected`), a retry budget or delay, a drain or handler timeout,
      an idempotent handler, and malformed input `Rejected`.
- [ ] Producers publish with `PublishConfirmed` and a chosen routing, and
      callers handle its errors with `errors.Is`.
- [ ] Endpoint constructors inject what they use, so start order follows.
- [ ] `Readiness().Consumers` is part of the readiness check.
