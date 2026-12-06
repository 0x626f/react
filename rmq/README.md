# RabbitMQ

Package `github.com/0x626f/react/rmq` connects an application to RabbitMQ.
`Register` adds typed consumers and producers and brings the one shared
service (`*rmq.Service`) they run on. The service opens two connections, one
for the topology and consumers and one for publishing. It reconnects on its
own and keeps a registry of the topology every endpoint declared. Without a
`ModuleConfig`, the service resolves nil and the application runs without
RabbitMQ.

| Name | Role |
| --- | --- |
| `rmq.Register(rmq.Options()...)` | The only entry point: the non-global module `RmqModule` of consumers and producers, which brings the shared connection (`*rmq.Service`). One per container. |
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
so they share one service, and its pair of connections, and `rmq.ServiceToken` resolves everywhere.
Endpoints register with `runtime.ConfigurationService`, so the graph needs
`runtime.Register` and a configuration store (see the
[runtime guide](../application/runtime/README.md)).

```go
rmq.ProvideModuleConfig(&rmq.ModuleConfig{Host: "broker", Port: 5672, User: "app", Password: secret})
```

`ModuleConfig` takes either `url` (`amqp://` or `amqps://`) or the server fields
(`host`, `port`, `user`, `password`, `virtualHost`, `tls`). It decodes from env,
JSON, YAML or TOML, and `Validate()` reports a `*react.FieldError`. Every other
field is optional:

| Field (env) | Zero value | Meaning |
| --- | --- | --- |
| `caFile` (`RMQ_TLS_CA_FILE`) | system roots | PEM authorities that verify the broker. |
| `certFile`, `keyFile` (`RMQ_TLS_CERT_FILE`, `RMQ_TLS_KEY_FILE`) | no client certificate | Mutual TLS; they go together. |
| `externalAuth` (`RMQ_EXTERNAL_AUTH`) | user and password | Authenticate with the client certificate (SASL `EXTERNAL`, the broker's `rabbitmq_auth_mechanism_ssl` plugin); needs `certFile`. |
| `connectionName` (`RMQ_CONNECTION_NAME`) | the application name | Names the connections in the management UI, suffixed `/consumer` and `/publisher`. |
| `dialTimeout` | `DefaultDialTimeout`, 10s | Bounds one connection attempt. |
| `retryDelay` | `DefaultResubscribeDelay`, 1s | First wait of the connection backoff; also paces resubscriptions and requeues. |
| `maxRetryDelay` | `DefaultMaxRetryDelay`, 30s | Caps the connection backoff; not less than `retryDelay`. |
| `startupTimeout` | `DefaultStartupTimeout`, 30s | Bounds the first connection, retries included. |
| `topologyTimeout` | `DefaultTopologyTimeout`, 30s | Bounds declaring one owner's topology. |
| `idleConfirmChannels` | `DefaultIdleConfirmChannels`, 16 | Idle confirm channels kept for reuse. |
| `maxConfirmChannels` | `DefaultMaxConfirmChannels`, 64 | Open confirm channels, idle or busy; not less than the idle cap. |
| `slowHandlerThreshold` | `DefaultSlowHandlerThreshold`, 15m | A handler running longer is reported once as a warning. |

The certificate fields need `tls` or an `amqps://` URL; TLS 1.2 is the floor,
a deliberate security minimum. A certificate file that cannot be loaded fails
the start with `ErrConfig`.

**Connection backoff.** Reconnection has no retry limit: it goes on until the
connection returns or the service ends. A lost connection is retried at once, then after
`retryDelay` doubled at each failure up to `maxRetryDelay`, each wait shortened
by a random jitter of up to half, so the shortest wait is half of `retryDelay`
(500ms by default) and clients do not reconnect in step. A connection lost
again within `maxRetryDelay` of its restoration continues the backoff instead
of starting over. The first failure is logged as a warning, then every tenth;
the restoration once. At startup the same backoff retries an unreachable
broker for up to `startupTimeout`; an invalid configuration, rejected
credentials or an unknown virtual host fail at once.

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
hook ends it. The runtime's stop duration (`runtime.Configuration.StopDuration`) and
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
	return &producer{broker: rmq.ResolveService(values)}, nil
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
	return gioc.NewModule("DocumentsModule").Import(broker)
}
```

- **Order is a construction edge.** A producer starts before every service that
  injects it, and a consumer after the collaborators its handler uses. The
  endpoint depends on the tokens of its injection list; nothing else orders it.
- **Visibility.** Consumer tokens are private to the module. Producer tokens are
  exported, so a module that imports the result can inject them. Share a
  dependency between endpoints and other modules by calling `Import` on the
  module `Register` returns.
- **Deferred start.** `Options().WithDeferredStart()` registers the endpoints and
  their dependency edges, and the pre-shutdown stop hook, but does not start
  them: starting an endpoint starts the runtime keys it depends on, so an
  application that orders those keys itself (preflight, leases, a management
  layer) starts the endpoints with them through the runtime service.
- **Start failures fail composition**: a broker rejection, an invalid policy, a
  queue missing from the topology, a queue without a dead-letter route (unless
  the policy sets `DiscardRejected`), or two consumers of one queue in a source.
- **Composition also fails** for an empty or duplicate token, a token with `[`
  or `]` (source members are registered as `<token>[<member>]`), a nil
  constructor, a nil result, a second registration in the container (the
  module is always `RmqModule`), or when `rmq.ServiceToken`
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
  members missing from the source's result leave the registry at the next start,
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
- each owner's declaration is bounded by `topologyTimeout`: the broker calls
  take no context, so when it passes the connection is closed, the declaration
  waits for the reconnect and declares again, and a reapplication reconnects;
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
| `HandlerTimeout` | no deadline; keep it below the broker's `consumer_timeout` (see below) |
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

Retry details:

- A confirmed copy with `x-react-retry-count` incremented is published to the
  queue (zero delay) or to `<queue>.retry` (positive delay) before the original
  is ACKed. The copy carries the first route in `x-react-original-exchange` and
  `x-react-original-routing-key`, so `Message.Exchange` and
  `Message.RoutingKey` show the route the message was first published with,
  also on a retry. The retry queue is added to the topology and dead-letters
  back through the default exchange. The count and `MessageId` survive
  reconnects. `Retry.PublishTimeout` bounds publishing the copy.
- If the copy cannot be confirmed (a recovering connection, a resource alarm,
  or a retry queue deleted on the broker), the handler waits for the
  resubscribe delay only, never the retry delay, then requeues the original,
  so a long `MaxDelay` does not hold the handler. That attempt does not spend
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

`HandlerTimeout` has no default deadline, but the broker does: a delivery not
acknowledged within its `consumer_timeout` (30 minutes by default) makes it
close the channel, and every unacknowledged message of that channel is
redelivered, so other handlers' work runs twice. Set `HandlerTimeout` below
it. A handler still running after `slowHandlerThreshold` (15 minutes by
default) is reported once as a warning with the endpoint's token.

A resource alarm (memory or disk) makes the broker block connections that
publish. Consumers have a connection of their own, so they keep acknowledging
during an alarm; `PublishConfirmed` fails at once with `ErrBlocked`, carrying
the broker's reason, and the block and unblock are logged. Both connections
recover together: losing one reconnects both, and the consumers resubscribe.

The service outlives the application context so that consumers drain, settle
and publish during shutdown. While the broker is down, a wait for the
connection (`PublishConfirmed`, a retry copy) fails once
the application context has ended instead of holding shutdown; a connection
that is ready is still used.

## Readiness and status

`Service.Readiness()` reports `Connection` (a connection is open and not
recovering), `Topology` (every owner of the registry is applied on that
connection) and `Consumers` (every running consumer is subscribed) separately.
`Service.Probe` checks only the consumer connection: a consumer whose queue was deleted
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
confirm-mode channel of the publisher connection and returns once the broker
confirms it. The service keeps up to `idleConfirmChannels` idle confirm
channels (`rmq.DefaultIdleConfirmChannels`, 16, when zero) and reuses them; each
carries one publication at a time, so a returned message is never attributed
to another publication. Concurrent calls use separate channels up to
`maxConfirmChannels` (`rmq.DefaultMaxConfirmChannels`, 64, when zero), far
below the broker's `channel_max`; a call beyond it waits within its context
for a channel to come free. A channel whose confirmation timed out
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
- `ErrBlocked` means a resource alarm blocks publishing; nothing was sent.
  Retry later.
- A timeout or a lost connection after the send leaves acceptance uncertain:
  treat the error as retryable, and make consumers idempotent.
- There is no immediate flag: RabbitMQ does not implement it, and an
  immediate publication closes the connection.

## Lower-level calls

Each call takes the caller's context and waits within it for the connection:

- `Service.WaitReady(ctx)` waits for a usable connection.
- `Service.Channel(ctx)` opens a channel on the consumer connection; the
  caller closes it.
- `Service.CreateQueues(ctx, queues...)`, `CreateExchange(ctx, exchange)` and
  `CreateBinding(ctx, queue, binding)` declare resources once. The service
  does not reapply them after a reconnect, so prefer an endpoint's `Topology`.

`IConnection` and `IChannel` are the connection and channel contracts.
`*amqp091.Connection` implements `IConnection`, `NotifyBlocked` included.

## Rules

- Declare topology in the endpoint's `Topology`, not with `CreateQueues(ctx, …)`,
  so it is reapplied after a reconnect.
- Keep endpoint constructors free of work that belongs to a start; the runtime
  starts the endpoint right after construction.
- An endpoint's `Start` uses the application context for its subscriptions, never
  the context passed to `Start`, which bounds that call only.
- Deliver outbox records from a sink that calls one of your producers and returns
  `nil` only after the broker confirms.
- Test errors with `errors.Is`: `ErrTopology`, `ErrTopologyConflict`,
  `ErrTopologyNotReady`, `ErrPolicy`, `ErrEndpoint`, `ErrUnroutable`, `ErrNacked`,
  `ErrBlocked`, `ErrConfig`.
- Integration tests are gated by `RMQ_TEST_URL`; without it they skip.
