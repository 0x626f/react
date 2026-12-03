# RabbitMQ

Package `github.com/0x626f/react/rmq` connects an application to RabbitMQ.
`Module` provides one shared connection (`*rmq.Service`) that reconnects on its
own and keeps a registry of the topology every endpoint declared. `Register`
adds typed consumers and producers on that connection. Without a
`ModuleConfig`, the service resolves nil and the application runs without
RabbitMQ.

| Name | Role |
| --- | --- |
| `rmq.Register(rmq.Options()...)` | The only entry point: the non-global module `RmqModule` (`rmq.ModuleToken`) of consumers and producers, which brings the shared connection (`*rmq.Service`). One per container. |
| `rmq.Consumer`, `rmq.ConsumerSource` | Register one consumer, or a source of consumers. |
| `rmq.Producer`, `rmq.ProducerSource` | Register one producer, or a source of producers. |
| `rmq.IConsumer`, `rmq.IProducer` | Endpoint contracts. `rmq.IProducer` is what a producer token resolves. |
| `rmq.Topology` | Exchanges, queues and routes one endpoint needs. |
| `rmq.ConsumerPolicy` | Concurrency, prefetch, timeouts and retry of one consumer. |
| `Service.Declare`, `Service.Consume` | The topology registry and the reconnecting subscription under the endpoints. |
| `rmq.PublishConfirmed` | Publishes on a pooled confirm-mode channel and waits for the broker. |
| `Service.Readiness`, `Service.Endpoints` | Connection, topology and consumer readiness; per-endpoint status and counts. |

## Add the module

Provide the configuration, then import the result of `rmq.Register` and the
runtime. Every registration of a container imports one global connection module,
so they share a single connection and `rmq.ServiceToken` resolves everywhere.
Endpoints register with `runtime.ConfigurationService`, so the graph needs
`runtime.Register` and a configuration store (see the
[runtime guide](../application/runtime/README.md)).

```go
rmq.ProvideModuleConfig(&rmq.ModuleConfig{Host: "broker", Port: 5672, User: "app", Password: secret})
```

`ModuleConfig` takes either `url` (`amqp://` or `amqps://`) or the server fields
(`host`, `port`, `user`, `password`, `virtualHost`, `tls`), plus `dialTimeout`,
`retryCount`, `retryDelay` and `idleConfirmChannels`. It decodes from env, JSON, YAML or TOML, and
`Validate()` reports a `*react.FieldError`. `retryDelay` also paces the
resubscription of a subscription whose channel was lost, and the requeue of a
message whose retry copy failed; when it is zero, `rmq.DefaultResubscribeDelay`
(one second) applies.

## Register endpoints

An endpoint is a plain value built by a GIOC constructor. The registration
appends `rmq.ServiceToken`, `runtime.ConfigurationServiceToken`,
`react.ApplicationContextToken` and `react.ApplicationLifecycleToken` to the
injection list, calls the constructor once, then registers the endpoint with the
runtime service and starts it. It also adds a pre-shutdown hook that stops the
endpoint through the runtime service, so at shutdown consumers end intake and
drain before the connection closes (an ordinary shutdown hook). The
`*rmq.Service` outlives the application context, which a signal ends before
any hook runs, so draining handlers still publish and settle; its own shutdown
hook ends it. The runtime's stop duration (`WithServiceStopDuration`) and
`DrainTimeout` bound the drain; without either it waits for the handlers. A
consumer source drains up to the longest `DrainTimeout` of its members, and
until the handlers settle when any member's is zero. When shutdown hooks are
disabled (`WithShutdownHooks(false)`), the service ends with the application
context instead.

```go
package documents

import (
	"context"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/rmq"
)

const (
	ConsumerToken gioc.Token = "DocumentsConsumer"
	ProducerToken gioc.Token = "ReportsProducer"
)

type consumer struct{ reports rmq.IProducer }

func newConsumer(values gioc.Injections) (rmq.IConsumer, error) {
	values.Require(ProducerToken)
	return &consumer{reports: gioc.MustResolve[rmq.IProducer](ProducerToken, values)}, nil
}

func (consumer *consumer) Queue() string { return "documents.index" }
func (consumer *consumer) Policy() rmq.ConsumerPolicy {
	return rmq.ConsumerPolicy{Concurrency: 4, Retry: rmq.RetryPolicy{Budget: 5, Delay: time.Second, MaxDelay: time.Minute}}
}
func (consumer *consumer) Topology() rmq.Topology {
	return rmq.Topology{
		Exchanges: rmq.Exchanges(rmq.NewExchange("documents").SetKind("topic").SetDurable(true)),
		Queues:    rmq.Queues(rmq.NewQueue("documents.index").SetDurable(true).WithDeadLetterQueue()),
		Routes:    rmq.Routes(&rmq.Route{Exchange: "documents", Queue: "documents.index", RoutingKey: "document.created"}),
	}
}

func (consumer *consumer) Handle(ctx context.Context, message rmq.Message) (rmq.Disposition, error) {
	report := rmq.NewPublication("report.requested", rmq.Mandatory, rmq.OutcomeMessage{Body: message.Body})
	if err := consumer.reports.Publish(ctx, report); err != nil {
		return rmq.Retrying, err
	}
	return rmq.Accepted, nil
}

type producer struct{ broker *rmq.Service }

func newProducer(values gioc.Injections) (rmq.IProducer, error) {
	return &producer{broker: gioc.MustResolve[*rmq.Service](rmq.ServiceToken, values)}, nil
}

func (producer *producer) Topology() rmq.Topology {
	return rmq.Topology{
		Exchanges: rmq.Exchanges(rmq.NewExchange("reports").SetKind("topic").SetDurable(true)),
		Queues:    rmq.Queues(rmq.NewQueue("reports.process").SetDurable(true)),
		Routes:    rmq.Routes(&rmq.Route{Exchange: "reports", Queue: "reports.process", RoutingKey: "report.requested"}),
	}
}

func (producer *producer) Publish(ctx context.Context, publication *rmq.Publication) error {
	return rmq.PublishConfirmed(ctx, producer.broker, "reports", publication)
}

func Module() *gioc.Module {
	broker := rmq.Register(rmq.Options().
		WithConsumers(rmq.Consumer(ConsumerToken, gioc.Inject(ProducerToken), newConsumer)).
		WithProducers(rmq.Producer(ProducerToken, nil, newProducer)))
	return gioc.NewModule("Documents").Import(broker)
}
```

- **Order is a construction edge.** A producer starts before every service that
  injects it, and a consumer after the collaborators its handler uses. The
  endpoint depends on the tokens of its injection list; nothing else orders it.
- **Visibility.** Consumer tokens are private to the module. Producer tokens are
  exported, so a module that imports the result can inject them. Share a
  dependency between endpoints and other modules by calling `Import` on the
  module `Register` returns.
- **Start failures fail composition**: a broker rejection, an invalid policy, a
  queue missing from the topology, a queue without a dead-letter route (unless
  the policy sets `DiscardRejected`), or two consumers of one queue in a source.
- **Composition also fails** for an empty or duplicate token, a token with `[`
  or `]` (source members are registered as `<token>[<member>]`), a nil
  constructor, a nil result, a second registration in the container (the
  module is always `rmq.ModuleToken`, `RmqModule`), or when `rmq.ServiceToken`
  resolves nil. A source that returns a nil member, typed or not, fails its
  start with `ErrEndpoint`.
- **Sources** (`ConsumerSource`, `ProducerSource`) enumerate endpoints whose
  number depends on settings. The source is a singleton; its method runs at each
  managed start. The values it returns are plain and never registered in GIOC.
- Each managed start reads `Topology`, `Queue` and `Policy` again, so settings
  that changed between activations take effect. To change them without
  rebuilding the graph, keep the settings in a managed service registered with
  the `ConfigurationService`, inject its token into the endpoint, and update
  that service: the runtime stops the endpoint, applies the update and starts
  the endpoint again. A source member is registered
  as `<token>[<queue>]` (consumers) or `<token>[<position>]` (producers);
  members the source no longer returns leave the registry at the next start,
  so they stop being reapplied and stop conflicting. The broker keeps their
  resources.

## Topology

`Topology` is self-contained: a `Route` references only an exchange and a queue
declared in the same value, because another endpoint may not have started yet.
Leave `Queue.Bindings` empty (routes replace them); a queue's dead-letter queues
(`WithDeadLetterQueue`) are declared before it.

`Service.Declare(ctx, owner, topology)` merges a topology into the registry and
declares it:

- equivalent repeats across owners merge; a resource declared with different
  properties fails with `ErrTopologyConflict` naming both owners;
- an owner's new declaration replaces its previous one; a broker rejection keeps
  the previous one;
- `Declare` waits for the connection within its context; a connection lost
  during the declaration makes it wait for the reconnect and declare again,
  while a broker rejection, connection-level ones included, fails it;
- the registry is reapplied after every reconnect, before the service is ready
  again, owner by owner, each in order: dead-letter queues, exchanges, queues,
  routes. An owner the broker rejects (a queue recreated with other arguments,
  an exclusive queue still locked) does not block the others: it is reported
  with the code `topology_failed`, publishing to its resources fails with
  `ErrTopologyNotReady`, and it is reapplied, backing off from the resubscribe
  delay up to 32 times it, until the broker accepts it. Each rejection is
  reported once per reason, not on every attempt. A connection-level rejection
  (an unknown exchange type, a missing plugin) closes the connection: a
  reconnect skips that owner, so it cannot take each new connection down, and
  only the repair loop tries it again, at its longest backoff, or it declares
  again. A lost connection during the reapplication reconnects;
- an owner must not contain `[` or `]`: source members are registered as
  `<token>[<member>]`, and `Declare` fails with `ErrTopology` for such an owner;
- nothing is ever deleted: a resource that disappears from a topology stays on
  the broker.

Publishing with `PublishConfirmed` to a registered exchange (or to a registered queue
through the default exchange) while the connection recovers, or while its
owner is rejected, fails with the retryable `ErrTopologyNotReady`.

## Consume

A consumer runs `Policy().Concurrency` handlers on one stream with
`Prefetch` (default `Concurrency`). Messages are in queue order only when
`Concurrency` is 1 and no message is retried: a retry copy joins the back of
the queue, or of the retry queue.

| Field | Zero value |
| --- | --- |
| `Concurrency` | invalid: at least 1 |
| `Prefetch` | `Concurrency` |
| `SubscribeTimeout` | no deadline of its own: opening the subscription waits for the connection until the owner's context ends |
| `HandlerTimeout` | no deadline |
| `DrainTimeout` | wait until active handlers settle |
| `Retry.Budget` | no budget: never give up; needs a positive `Retry.Delay` |
| `Retry.Delay` | the retry copy goes to the back of the queue; needs a positive `Retry.Budget` |
| `Retry.MaxDelay` | the delay stays constant; otherwise it doubles up to the cap |
| `Retry.PublishTimeout` | no deadline for publishing a retry copy |
| `DiscardRejected` | the queue must declare a dead-letter route |

A zero `Retry` is invalid: an unbounded retry without a delay would cycle a
message that always fails at full speed and, with `Concurrency` 1, block the
queue. Choose a budget, a delay, or both.

The queue's topology must declare a dead-letter route (`x-dead-letter-exchange`,
for example with `WithDeadLetterQueue`), because `Rejected` and a spent budget
reject the message to it; without one the broker would discard it. Set
`DiscardRejected` when discarding is intended, or when a broker policy, not the
topology, routes dead letters.

Delivery is at least once. A handler can see one message twice: when the ACK
after a confirmed retry copy fails, or when a stop gives up on a handler and
its message is redelivered while it still runs. Make handlers idempotent, keyed
on `Message.ID`.

A handler returns a `rmq.Disposition`:

| Outcome | Effect |
| --- | --- |
| `Accepted` | ACK. |
| `Retrying` | Consumes the retry budget and delivers the message again. |
| `Rejected` | Rejects to the queue's dead-letter route, without retrying. |

An error with `Accepted`, a panic and an unknown outcome all count as
`Retrying`. A failing message never restarts the connection or stalls siblings.
`rmq.Retry` is the legacy retry-state type of this package, which is why the
outcome is `Retrying`.

Retry details:

- A confirmed copy with `x-react-retry-count` incremented is published to the
  queue (zero delay) or to `<queue>.retry` (positive delay) before the original
  is ACKed. The copy carries the first route in `x-react-original-exchange` and
  `x-react-original-routing-key`, so `Message.Exchange` and
  `Message.RoutingKey` show the route the message was first published with,
  also on a retry. The retry queue is added to the topology and dead-letters
  back through the default exchange. The count and `MessageId` survive
  reconnects. `Retry.PublishTimeout` bounds publishing the copy.
- If the copy cannot be confirmed (a recovering connection, or a retry queue
  deleted on the broker), the handler waits for the retry delay, at least the
  resubscribe delay, then requeues the original. That attempt does not spend
  the budget, since the count travels in the copy; the wait keeps the message
  from cycling at full speed. The wait ends early when the consumer stops or
  the service ends.
- RabbitMQ expires only the message at the head of a queue, so a copy behind a
  longer delay waits for it: the delay is a minimum.
- When the budget is spent, the message is rejected to the dead-letter route.
- `Delivery.Retry` with an invalid policy fails with `ErrPolicy` and requeues
  the original after the resubscribe delay.

The handler context is detached from intake, so accepted work finishes on stop,
and `HandlerTimeout` bounds each call. On stop, both a managed one and the one
at application shutdown, intake ends first; the channel stays open while
handlers drain up to `DrainTimeout`; then the handler contexts are cancelled
and subscriptions close. Every start
waits for the handlers of the previous activation, including one that failed
or whose drain timed out or was cut short by the stop context, so generations
never overlap. Prefetched deliveries
nobody took return to the queue.

`Service.Consume(ctx, queue, policy)` is the subscription under a consumer. The
first subscription is made before it returns, so a missing queue fails there.
Afterwards the `Deliveries()` stream restores itself after a lost channel or
connection until `ctx` ends, the service ends, or `Close(ctx)` is called.
`Close` waits within its context for the broker to cancel the consumer; when
the context ends first it returns, and the channel closes once the
cancellation finishes. Restoring
backs off from the resubscribe delay up to 32 times it, and logs the loss, each
new failure reason and the restoration once. `Subscription.Consuming()` is
false while it restores.

### Production settings

With a zero `DrainTimeout`, a zero `HandlerTimeout` and no runtime stop
duration, one stuck handler holds shutdown forever. Set at least one of them;
handlers that honour their context stop when the drain gives up.

The service outlives the application context so that consumers drain, settle
and publish during shutdown. While the broker is down, a wait for the
connection (`PublishConfirmed`, a retry copy) fails once
the application context has ended instead of holding shutdown; a connection
that is ready is still used.

## Readiness and status

`Service.Readiness()` reports `Connection` (a connection is open and not
recovering), `Topology` (every owner of the registry is applied on that
connection) and `Consumers` (every running consumer is subscribed) separately.
`Service.Probe` checks only the connection: a consumer whose queue was deleted
keeps the connection healthy but receives nothing, so wire `Consumers` into the
application's readiness check.

`Service.Endpoints()` lists every registered endpoint, sorted by token, as an
`rmq.EndpointStatus`: its kind, whether it runs, whether a consumer is
`Subscribed` (false while it restores a lost subscription), the counts of `Accepted`,
`Retried` and `Rejected` settlements (a spent budget counts as rejected),
`SettleFailures`, and `LastError`, a safe code that carries no message content
or credentials:

| Code | Meaning |
| --- | --- |
| `start_failed` | The endpoint could not declare or subscribe. |
| `handler_error` | A handler returned an error. |
| `handler_panic` | A handler panicked; the message was retried. |
| `settle_failed` | An ACK, reject or retry copy failed; the broker redelivers. |
| `topology_failed` | The broker rejected the endpoint's topology when the registry was reapplied. |

Counts are cumulative for the process; a source's members count under the
source's token.

The same events go through the service's observability service as structured
records with the fields `component` (`rmq`), `endpoint` (the token) and, for
failures, `code`: endpoint starts and stops, start, handler and settlement
failures, rejected topology and its repair. Without an observability service
they go to the logger.

## Publish

`rmq.PublishConfirmed(ctx, service, exchange, publication)` publishes on a
confirm-mode channel and returns once the broker confirms it. The service keeps
up to `idleConfirmChannels` idle confirm channels (`rmq.DefaultIdleConfirmChannels`,
16, when zero) and reuses them; each carries one publication at
a time, so concurrent calls never wait for each other and a returned message is
never attributed to another publication. A channel whose confirmation timed out
is closed, not reused. It never opens a connection per message.

Build a publication with `rmq.NewPublication(destination, routing, message)`.
`routing` has no default, so every publisher decides what happens to a message
no queue takes:

| Routing | No queue bound for the destination |
|---|---|
| `rmq.Mandatory` | the broker returns it: `PublishConfirmed` fails with `ErrUnroutable` |
| `rmq.Discardable` | the broker drops it: `PublishConfirmed` succeeds once confirmed |

- A publication without a routing (a bare `&rmq.Publication{}`) fails with
  `ErrPublication` in `PublishConfirmed`.
- `ErrNacked` means the broker refused the publication.
- A timeout or a lost connection after the send leaves acceptance uncertain:
  treat the error as retryable, and make consumers idempotent.
- **Breaking:** publications are built with `NewPublication` and state their
  `Routing`. The `Mandatary`, `Mandatory` and `Immediate` fields and the
  `SetDestination`, `SetMandatary`, `SetMandatory`, `SetImmediate` and
  `SetMessage` setters are removed. `Immediate` is gone because RabbitMQ does
  not implement it: an immediate publication closes the connection.
  `PublishConfirmed` no longer forces mandatory routing; pass `rmq.Mandatory`
  to keep `ErrUnroutable`.
- **Breaking:** `rmq.Module()` is removed. `rmq.Register` is the only entry
  point and brings the shared connection; it takes no `Options.Name` and always
  builds `RmqModule` (`rmq.ModuleToken`), so a container holds one registration. `ConsumerService`, `ProducerService`
  (`Produce`, `ProduceConfirmed`), `ConsumerConfig`, `IncomeMessage`, `Retry`,
  `MessageHandler`, `ChannelProvider`, `Queue.DeriveDLQ` and the service tokens
  are removed: use consumer and producer endpoints, `PublishConfirmed` and
  `WithDeadLetterQueue`. `IChannel` gained `Qos` and lost `PublishWithContext`.

## Rules

- Declare topology in the endpoint's `Topology`, not with `CreateQueues`, so it
  is reapplied after a reconnect.
- Keep endpoint constructors free of work that belongs to a start; the runtime
  starts the endpoint right after construction.
- An endpoint's `Start` uses the application context for its subscriptions, never
  the context passed to `Start`, which bounds that call only.
- Deliver outbox records from a sink that calls one of your producers and returns
  `nil` only after the broker confirms. `outbox/rmq` is removed.
- Test errors with `errors.Is`: `ErrTopology`, `ErrTopologyConflict`,
  `ErrTopologyNotReady`, `ErrPolicy`, `ErrEndpoint`, `ErrUnroutable`, `ErrNacked`.
- Integration tests are gated by `RMQ_TEST_URL`; without it they skip.
