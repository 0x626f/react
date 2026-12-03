<div align="center">
    <pre style="background: none;">
 ███████████   ██████████   █████████     █████████  ███████████
░░███░░░░░███ ░░███░░░░░█  ███░░░░░███   ███░░░░░███░█░░░███░░░█
 ░███    ░███  ░███  █ ░  ░███    ░███  ███     ░░░ ░   ░███  ░ 
 ░██████████   ░██████    ░███████████ ░███             ░███    
 ░███░░░░░███  ░███░░█    ░███░░░░░███ ░███             ░███    
 ░███    ░███  ░███ ░   █ ░███    ░███ ░░███     ███    ░███    
 █████   █████ ██████████ █████   █████ ░░█████████     █████   
░░░░░   ░░░░░ ░░░░░░░░░░ ░░░░░   ░░░░░   ░░░░░░░░░     ░░░░░    
    </pre>
</div>

<div align="center">
    <h3>React</h3>
    <h6>Composable Go application modules built on github.com/0x626f/gioc</h6>
</div>

## Overview

`react` provides small application building blocks for Go services that use `gioc` dependency injection. It includes:

- application lifecycle and cancellation context management (`application`)
- shared tokens (`react.artifacts.go`) and types (`react.types.go`) every package uses
- logging and identity-tagged records (`observability`) using `github.com/0x626f/author`
- environment-backed config registration and derived config providers
- reusable base services (`application.BaseService`) for context, lifecycle, logger, observability and config injection
- optional Redis, PostgreSQL, and RabbitMQ modules
- a generic transactional outbox with PostgreSQL and Redis storage
- an application shell (`application`) with a dependency-aware service runtime
  that updates service configuration dynamically, and resource leases
- a configurable AES-256-GCM cipher service (`cipher`)

## Installation

```bash
go get github.com/0x626f/react
```

Optional subpackages are imported only when needed:

```go
import (
    "github.com/0x626f/react"
    "github.com/0x626f/react/application"
    reactredis "github.com/0x626f/react/redis"
    reactrmq "github.com/0x626f/react/rmq"
    reactpostgres "github.com/0x626f/react/postgres"
)
```

## Quick Example

```go
package main

import (
    "context"
    "os"
    "syscall"

    "github.com/0x626f/author"
    "github.com/0x626f/gioc"
    "github.com/0x626f/react"
    "github.com/0x626f/react/application"
    "github.com/0x626f/react/observability"
)

func main() {
    container := gioc.NewContainer()

    configModule := gioc.NewModule("Config").Global().Provide(
        gioc.ValueProvider(
            react.LoggerConfigToken,
            &observability.LoggerConfig{Level: author.INFO},
            true,
        ),
    )

    appModule := application.Register(application.NewOptions().
        WithName("example").
        WithContext(context.Background()).
        WithInterruptionSignals(os.Interrupt, syscall.SIGTERM))

    if err := container.AddModules(configModule, appModule, observability.LoggerModule()); err != nil {
        panic(err)
    }
    if err := container.Run(); err != nil {
        panic(err)
    }

    lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
    if err != nil {
        panic(err)
    }
    lifecycle.Await()
}
```

## Config Module

`config.Register(config.NewOptions[T]().WithSources(…))` loads and validates a typed
process config (`T` implements `config.IConfig`). `WithProviders` projects
values for the GIOC graph. The
[configuration guide](application/config/README.md) covers source precedence,
provider registration, application validation, and upgrading call sites.

## Redis Example

```go
package main

import (
    "time"

    "github.com/0x626f/gioc"
    "github.com/0x626f/react"
    "github.com/0x626f/react/application"
    reactredis "github.com/0x626f/react/redis"
)

func resolveRedis(container *gioc.Container) (*reactredis.Service, error) {
    return gioc.Get[*reactredis.Service](container, reactredis.ServiceToken)
}

func cacheValue(service *reactredis.Service) error {
    if err := service.Set("example:key", "value", time.Minute); err != nil {
        return err
    }

    value, ok, err := service.Get("example:key")
    if err != nil || !ok {
        return err
    }

    _ = value
    return nil
}

func modules() []*gioc.Module {
    return []*gioc.Module{
        application.Register(application.NewOptions().WithName("cache")),
        observability.LoggerModule(),
        reactredis.Module(), // or reactredis.ForFeature(reactredis.Streams, reactredis.Leases)
    }
}
```

`reactredis.ConfigToken` takes a `*redis.Config`: either `url` (`redis://` or
`rediss://`) or the server fields (`host`, `port`, `user`, `password`,
`database`, `tls`), plus explicit pool and timeout settings (`poolSize`,
`minIdleConnections`, `maxRetries`, `dialTimeout`, `readTimeout`,
`writeTimeout`, `connectTimeout`). It decodes from env, JSON, YAML or TOML and
`Validate()` reports a `*react.FieldError`. The service pings within
`connectTimeout`, logs failures through `react.ILogger`, closes the client on
shutdown and is a `react.IHealthChecker` (`Probe`). A nil config resolves the
service, its streams and its lease store to nil: the application runs without
Redis.

### Redis Streams Feature

Redis Streams is opt-in. Provide both configurations and select the feature;
`StreamsServiceToken` is not registered by the base `redis.Module()`.

```go
streamsConfig := reactredis.DefaultStreamsConfig()
streamsConfig.WorkerCount = 8
streamsConfig.ChannelSize = 128

configModule := gioc.NewModule("RedisConfig").Global().Provide(
    reactredis.ProvideConfig(&reactredis.Config{URL: "redis://localhost:6379/0"}),
    reactredis.ProvideStreamsConfig(&streamsConfig),
)

redisModule := reactredis.ForFeature(reactredis.Streams)
```

Publish JSON values and consume them through a bounded manual-acknowledgement
channel:

```go
type OrderCreated struct {
    OrderID string `json:"order_id"`
}

func runOrderConsumer(ctx context.Context, container *gioc.Container) error {
    streams, err := gioc.Get[*reactredis.StreamsService](
        container,
        reactredis.StreamsServiceToken,
    )
    if err != nil {
        return err
    }

    messages, err := streams.Consume(
        ctx,
        "billing",
        "orders",
        reactredis.StreamsConsumerConfig{ConsumerCount: 2, BatchSize: 32},
    )
    if err != nil {
        return err
    }

    for message := range messages {
        var event OrderCreated
        if err = message.Decode(&event); err != nil {
            continue // no Ack: the pending message is retried
        }
        if err = chargeOrder(ctx, event); err != nil {
            continue // no Ack: the pending message is retried
        }
        if err = streams.Ack(ctx, message); err != nil {
            return err
        }
    }
    return ctx.Err()
}

func publishOrder(ctx context.Context, streams *reactredis.StreamsService) error {
    return streams.Publish(ctx, "orders", "order-42", OrderCreated{OrderID: "order-42"})
}
```

The service starts exactly `WorkerCount` pool workers. A `Consume` subscription
reserves `ConsumerCount` of them until its context is cancelled; requesting
more than the remaining capacity returns `ErrStreamsWorkerCapacity`.
Every returned channel has `ChannelSize` capacity. Unacknowledged entries are
reclaimed after `ReclaimAfter`; after `MaximumDeliveries`, they are atomically
acknowledged and copied to `<stream><DeadLetterSuffix>` (default `:dead`).
`Publish` confirms `XADD`; persistence and replication are Redis server policy.

## RabbitMQ Example

```go
package main

import (
    "context"

    "github.com/0x626f/gioc"
    "github.com/0x626f/react/rmq"
    "github.com/rabbitmq/amqp091-go"
)

var rabbitMQConfig = &rmq.ModuleConfig{
    Host:        "localhost",
    Port:        5672,
    User:        "guest",
    Password:    "guest",
    VirtualHost: "operator",
}

const EventsToken = gioc.Token("EventsProducer")

type events struct{ broker *rmq.Service }

func newEvents(values gioc.Injections) (rmq.IProducer, error) {
    return &events{broker: gioc.MustResolve[*rmq.Service](rmq.ServiceToken, values)}, nil
}

func (producer *events) Topology() rmq.Topology {
    return rmq.Topology{
        Exchanges: rmq.Exchanges(rmq.NewExchange("events").SetKind("direct").SetDurable(true)),
        Queues:    rmq.Queues(rmq.NewQueue("events.created").SetDurable(true)),
        Routes:    rmq.Routes(&rmq.Route{Exchange: "events", Queue: "events.created", RoutingKey: "created"}),
    }
}

func (producer *events) Publish(ctx context.Context, publication *rmq.Publication) error {
    return rmq.PublishConfirmed(ctx, producer.broker, "events", publication)
}

// Module is the only RabbitMQ entry point: Register brings the connection.
func Module() *gioc.Module {
    return rmq.Register(rmq.Options().
        WithProducers(rmq.Producer(EventsToken, nil, newEvents)))
}

func created(ctx context.Context, producer rmq.IProducer) error {
    return producer.Publish(ctx, rmq.NewPublication("created", rmq.Mandatory, amqp091.Publishing{
        ContentType: "application/json",
        Body:        []byte(`{"id":"example"}`),
    }))
}
```

Provide `rmq.ModuleConfigToken` with `ProvideModuleConfig` or a config derivation, and import the result of `rmq.Register` (and `runtime.Register`).
`ModuleConfig` takes either `url` (`amqp://` or `amqps://`) or the server fields
(`host`, `port`, `user`, `password`, `virtualHost`, `tls`), plus `dialTimeout`,
`retryCount`, `retryDelay` and `idleConfirmChannels`; it decodes from env, JSON, YAML or TOML and
`Validate()` reports a `*react.FieldError`. Leave `virtualHost` empty to use
RabbitMQ's default `/` virtual host. A nil config resolves the service to nil:
the application runs without RabbitMQ, and an endpoint cannot be composed.

- `rmq.Dial(ctx, config)` opens a connection whose TCP, TLS and AMQP handshakes
  are bounded by `ctx` and `dialTimeout`; `rmq.Probe(ctx, config)` dials and
  closes. `*rmq.Service` is a `react.IHealthChecker` too. `config.URI()`
  carries credentials and is never logged; failures go to `react.ILogger`.
- `rmq.PublishConfirmed(ctx, service, exchange, publication)` publishes on a
  pooled confirm-mode channel, one publication per channel at a
  time, and waits for the broker. A `rmq.Mandatory` publication nobody routes
  fails with `rmq.ErrUnroutable`; a `rmq.Discardable` one to an exchange without
  a bound queue succeeds once confirmed. `rmq.ErrNacked` means the broker
  refused it. A timeout or lost connection after the send leaves acceptance
  uncertain: retry.
- `queue.WithDeadLetterQueue()` dead-letters rejected and expired messages into
  `<queue>.dlq` through the default exchange; the topology declares both.

### Typed RabbitMQ endpoints

See the [RabbitMQ guide](rmq/README.md) for the full reference.

`rmq.Register(rmq.Options()...)` builds `RmqModule` (`rmq.ModuleToken`), a
non-global module of consumers and producers and the package's only entry
point; a container holds one, and it brings the shared connection. Import `runtime.Register` too: each endpoint registers with the `runtime.ConfigurationService` when GIOC
constructs it, depends on the tokens of its injection list and starts at once,
so a producer starts before the services that inject it and a consumer after the
collaborators its handler uses. A start failure fails composition.

```go
broker := rmq.Register(rmq.Options().
    WithConsumers(rmq.Consumer(DocumentConsumerToken, DocumentConsumerInjections, NewDocumentConsumer)).
    WithProducers(rmq.Producer(ReportProducerToken, ReportProducerInjections, NewReportProducer))).
    Import(DocumentsConfigModule())
```

- `rmq.IConsumer` has `Topology()`, `Queue()`, `Policy()` and
  `Handle(ctx, rmq.Message) (rmq.Disposition, error)`; `rmq.IProducer` has
  `Topology()` and `Publish`. `rmq.ConsumerSource` and `rmq.ProducerSource`
  enumerate endpoints that depend on settings, at each start.
- `Topology` is self-contained (`Exchanges`, `Queues`, `Routes`; leave
  `Queue.Bindings` empty). `*rmq.Service.Declare(ctx, owner, topology)` merges it
  into a connection registry that is reapplied after every reconnect, before
  publishing is ready again. Equivalent repeats merge; a conflict fails with
  `rmq.ErrTopologyConflict` naming both owners. Nothing is ever deleted.
  Publishing to a registered exchange while the registry is not applied fails
  with the retryable `rmq.ErrTopologyNotReady`.
- `rmq.ConsumerPolicy`: `Concurrency` handlers read one stream with `Prefetch`
  (default `Concurrency`); `HandlerTimeout` and `DrainTimeout` of zero mean no
  deadline (set one of them, or the runtime stop duration, so a stuck handler
  cannot hold shutdown; handlers see their context cancelled when the drain
  gives up); `Retry{Budget, Delay, MaxDelay}` needs a budget or a delay. The
  queue must declare a dead-letter route unless the policy sets
  `DiscardRejected`. Delivery is at least once: handlers are idempotent. `Disposition` is `Accepted`,
  `Retrying` (the Retry outcome; `rmq.Retry` is the legacy type) or `Rejected`.
  Endpoints stop through a pre-shutdown hook, so consumers drain before the
  connection closes; `*rmq.Service` outlives the application context, so they
  still publish while draining. `Service.Readiness()` (connection, topology,
  and `Consumers`: every running consumer subscribed) and `Service.Endpoints()`
  report readiness and per-endpoint state and counts, and the observability service gets
  structured records with stable `code` values.
  An error with `Accepted`, a panic or an unknown outcome retries. A failing
  message never restarts the connection. Zero budget never gives up; zero delay
  publishes a confirmed copy to the back of the queue; a positive delay to
  `<queue>.retry`, which dead-letters back (RabbitMQ expires only the head of a
  queue, so the delay is a minimum). The count travels in the
  `x-react-retry-count` header, and the first route in
  `x-react-original-exchange` and `x-react-original-routing-key`, which
  `Message` reads back. An exhausted budget or `Rejected` dead-letters through
  the queue's dead-letter route.
- `Service.Consume(ctx, queue, policy)` is the subscription underneath: a stream
  that survives reconnects; on stop, intake ends before the channel closes.
- **Breaking:** `rmq.Module()` is removed: `rmq.Register` is the only entry point and
  brings the shared connection; `Options.Name` and `Options.Imports` are gone (call `Import` on the result),
  options are built with `rmq.Options()` and `With…` methods, and the module is
  always `RmqModule`, one per container. The legacy `ConsumerService`, `ProducerService`,
  `ConsumerConfig`, `IncomeMessage` and their tokens are removed; use endpoints.
  `rmq.IProducer` is the producer contract (proposed as `rmq.IProvider`).
  Publications are built with `rmq.NewPublication(destination, routing, message)`
  and state their `rmq.Routing` (`rmq.Mandatory` or `rmq.Discardable`); one
  without it fails with `rmq.ErrPublication`. The `Mandatary`, `Mandatory` and
  `Immediate` fields and the `Publication` setters are removed, and
  `PublishConfirmed` no longer forces mandatory routing.
  `Subscription.Close` takes a context. Endpoint tokens must not contain `[`
  or `]`.
  `outbox/rmq` is deprecated: deliver outbox records from an `IOutboxSink` that
  calls one of your producers.

## PostgreSQL Example

```go
package main

import (
    "github.com/0x626f/gioc"
    "github.com/0x626f/pgxext"
    reactpostgres "github.com/0x626f/react/postgres"
)

const UsersRepositoryToken = gioc.Token("UsersRepository")

type UsersRepository struct {
    ds *pgxext.DataSource
}

func NewUsersRepository(ds *pgxext.DataSource) *UsersRepository {
    return &UsersRepository{ds: ds}
}

var PostgresModule = reactpostgres.ForRepositories(
    reactpostgres.Repository(UsersRepositoryToken, NewUsersRepository),
    // or with any injections:
    // reactpostgres.WithRepository(token, NewOrders, reactpostgres.DataSourceToken, react.LoggerToken),
)
```

Provide `reactpostgres.ConfigToken` with a `*postgres.Config` (and `react.LoggerToken`)
before adding the module. The config takes either `url` or the server fields
(`host`, `port`, `database`, `user`, `password`, `sslMode`) plus explicit pool
settings (`maxConnections`, `minConnections`, `maxConnectionLifetime`,
`maxConnectionIdleTime`, `healthCheckPeriod`, `connectTimeout`); it decodes
from env, JSON, YAML or TOML and `Validate()` reports a `*react.FieldError`.

The module opens the pool, pings it within `connectTimeout`, logs a failure
through `react.ILogger` and closes the pool on shutdown. It provides the
`*pgxext.DataSource` (`react.PostgresDataSourceToken`, also a
`react.IHealthChecker` through `Probe`) and its `*pgxpool.Pool`
(`react.PostgresPoolToken`). A nil config resolves both, and the
repositories, to nil: the application runs without PostgreSQL.

## Base Services

`application.BaseService` (and `BaseConfigurableService[T]` with its config)
is embedded by services built from injection. `Bootstrap` resolves the
application's `react.ILifecycle` and `react.ILogger`, derives the service's
`Ctx` from the application's context, and gives the service its own
`Observability` service, whose logger it sets once to the service's logger
(nil, with a warning, when that logger is not an `*author.Logger`). Its
injections are `application.BaseServiceInjections`
(`application.InjectFromBase(...)` appends them to a service's own).

```go
type Quotes struct{ application.BaseConfigurableService[*QuotesConfig] }

func NewQuotes(injections gioc.Injections) (*Quotes, error) {
    service := &Quotes{}
    service.Bootstrap(QuotesToken, QuotesConfigToken, injections)
    _ = service.Observability.Info(service.Ctx, "quotes started")
    return service, nil
}
```

## Shared Tokens and Types

`react.artifacts.go` names every token that crosses package boundaries:
application identity and lifetime (`ApplicationNameToken`, `ApplicationIdToken`,
`ApplicationTagToken`, `ApplicationContextToken`, `ApplicationLifecycleToken`),
logging (`LoggerToken`, `LoggerConfigToken`, `ObservabilityServiceToken`) and
the runtime tokens live in `application/runtime` (`runtime.ConfigurationServiceToken`, `runtime.ConfigurationStoreToken`). `react.types.go` holds the shared
contracts: `react.ILogger` (an alias of `author.ILogger`) and
`react.ILifecycle`.

## Observability

`observability.LoggerModule()` provides the application logger
(`react.LoggerToken`) from the `*observability.LoggerConfig` under
`react.LoggerConfigToken`. `observability.Module()` imports it and
`observability.ServiceModule()`, which gives every consumer a new
`*observability.Service` (`react.ObservabilityServiceToken`) without a logger.
The service resolves the application's name (`react.ApplicationNameToken`)
and instance ID (`react.ApplicationIdToken`), which the application shell
provides, and starts every record with them, when set, as the object
`"service": {"name": …, "instance": {"id": …}}` (the OpenTelemetry resource
attributes `service.name` and `service.instance.id`).

A service's logger is an `*author.Logger` set once with `SetLogger` (a second
call is `ErrLoggerSet`, another `react.ILogger` is `ErrUnsupportedLogger`);
there is no default logger, so every call before it is `ErrNoLogger`. `Log`, `Trace`, `Debug`, `Info`, `Warning`, `Error`, `Fatal` and
`Panic` mirror `react.ILogger` with a leading context and return an error.
Each writes one JSON record: the message and every telemetry value of the
context, named as in OpenTelemetry (`traceId`, `spanId`, `parentSpanId`,
`traceFlags`, `traceState`) plus `correlationId` and `requestId`, with the
logger's level and timestamp. `Record(ctx)` returns that record as an
`observability.JsonLogRecord` (`= *author.JsonLogRecord`) to add fields before
writing it at a level.

```go
ctx = observability.WithTraceId(ctx, traceID)
ctx = observability.WithSpanId(ctx, spanID)
ctx = observability.WithCorrelationId(ctx, orderID)
ctx = observability.WithAttribute(ctx, "pair", pair)

service := observability.ResolveService(values)
_ = service.SetLogger(logger)
_ = service.Info(ctx, "quote %s computed in %sms", pair, observability.Millis(elapsed))
if record, err := service.Record(ctx); err == nil {
    record.String("pair", pair).Debug("quote step")
}
// {"service":{"name":"pricing","instance":{"id":"…"}},"traceId":"…","spanId":"…","correlationId":"…","attributes":{"pair":"BTC"},"level":"INFO","message":"quote BTC computed in 1.500ms"}
```

`observability.WithAttribute(ctx, key, value)` adds a named value to the
context's attributes (`AttributesCtxKey`): it copies the existing ones and
appends, so a parent context keeps its own. Records write them, keys sorted,
as the `"attributes"` object; strings, numbers, booleans, string slices,
errors, `fmt.Stringer` values and nested `observability.Attributes` keep
their type.

`observability.Value(ctx, key)`, `observability.Fields(ctx)` and
`observability.ContextAttributes(ctx)` read the values back;
`observability.ContextKeys` lists the telemetry keys.

## Application Shell

`application.Register`, `Setup`, and `Run` compose and run one GIOC graph.
The [application guide](application/README.md) shows process startup and
shutdown. Its [runtime guide](application/runtime/README.md) covers services
with dependencies and dynamic configuration updates. The [lease guide](application/lease/README.md)
shows how to register a store and coordinate ownership of resources.

## Cipher

`cipher.Module()` provides a new `*cipher.CipherService` for every resolution,
so each consumer configures its own algorithm and key.

```go
service := cipher.ResolveService(values) // a new, unconfigured cipher per consumer
_ = service.SetAlgorithm(ctx, cipher.AES256GCM)
_ = service.SetKey(ctx, key) // 32 bytes
sealed, err := service.Encrypt(ctx, plaintext, []byte(walletID)) // associated data
opened, err := service.Decrypt(ctx, sealed, []byte(walletID))
```

## Testing

```bash
go test ./...
just test-integration
REACT_RACE=1 just test-integration
```

`just test-integration` follows the `pgxext` integration flow: it creates
isolated PostgreSQL, Redis, and RabbitMQ containers, requires every package's
integration environment, writes coverage profiles under `.coverage`, and
always removes the containers. Its 12-row Cartesian matrix exercises
PostgreSQL 16/17/18, Redis 7.2/8.10, and RabbitMQ 4.2.9/4.3.5.

## Transactional Outbox

The storage-independent outbox, adapters, worker pool, operational APIs, and
production guidance are documented in [outbox/README.md](outbox/README.md).

`outbox/rmq` (deprecated: see [Typed RabbitMQ endpoints](#typed-rabbitmq-endpoints))
delivers records to RabbitMQ: `outboxrmq.Module(config)` routes
each destination to an exchange and routing key (the message type by default)
and provides a `*outboxrmq.Sink` that counts a record as delivered only once
the broker confirmed it. An unrouted destination is terminal; an unroutable
publication is retried unless its route is `optional`.

```go
sink := gioc.MustResolve[*outboxrmq.Sink](outboxrmq.SinkToken, values) // nil without RabbitMQ
if sink != nil {
    err = outboxService.Register(sink, outbox.DestinationsConfig{Destinations: sink.Destinations()})
}
```

Direct integration-test runs skip when their service URL is absent. For example:

```bash
RMQ_TEST_URL=amqp://guest:guest@localhost:5672 go test ./rmq -run Integration
REDIS_TEST_URL=redis://localhost:6379/0 go test ./redis -run Integration
POSTGRES_TEST_URL='postgres://postgres:postgres@localhost/react?sslmode=disable' go test ./postgres -run Integration
```

## Package Layout

```text
github.com/0x626f/react
├── application/
│   ├── config/
│   │   ├── config.decode.go  # decoding policy for JSON, YAML and TOML
│   │   ├── config.loader.go  # Load, Into, DecodeFile
│   │   ├── config.module.go  # Register
│   │   ├── config.options.go  # Options, NewOptions and its With methods
│   │   └── config.types.go  # IConfig, Projection, Provider, Resource, Source, ErrProvider, ErrDuplicate, ErrType, ErrFormat, ErrDecode
│   ├── lease/
│   │   ├── lease.module.go  # Register
│   │   ├── lease.options.go  # Options, NewOptions and its With methods
│   │   ├── lease.registry.go  # Registry, RegistryInjections, NewRegistry
│   │   └── lease.types.go  # defaults, ErrOptions, ErrUnavailable, Holder, ILeaseStore, ConflictError
│   ├── runtime/
│   │   ├── runtime.module.go  # Register
│   │   ├── runtime.options.go  # Options
│   │   ├── runtime.service.go  # ConfigurationService
│   │   ├── runtime.tokens.go  # ConfigurationServiceToken, ConfigurationStoreToken, ProvideConfigurationStore
│   │   └── runtime.types.go  # IDynamicService, IConfigurationStore, DynamicServiceStatus, errors
│   ├── application.base.service.go  # BaseServiceInjections, BaseService, BaseConfigurableService, InjectFromBase
│   ├── application.lifecycle.go  # Lifecycle
│   ├── application.module.go  # Register
│   ├── application.options.go  # Options, NewOptions and its With methods
│   ├── application.setup.go  # Setup, Process.Run
│   ├── application.types.go  # ErrBootstrap, ErrRan, ShutDownHook, Process
│   └── application.validation.go  # Satisfy
├── internal/
│   └── nilvalue/
│       └── nilvalue.check.go  # Is
├── cipher/
│   ├── cipher.module.go  # CipherServiceToken, ServiceToken, Module, ResolveCipherService, …
│   ├── cipher.service.go  # CipherService, ServiceInjections, NewCipherService
│   └── cipher.types.go  # Algorithm, ErrNilService, ErrAlgorithmRequired
├── observability/
│   ├── observability.context.go  # ContextKey, ContextKeys, WithValue, Value, …
│   ├── observability.logger.module.go  # LoggerConfig, Logger, LoggerModule
│   ├── observability.module.go  # Module, ServiceModule, ResolveService
│   ├── observability.objects.go  # Attributes JSON rendering
│   └── observability.service.go  # ErrNoLogger, ErrLoggerSet, ErrUnsupportedLogger, JsonLogRecord, …
├── outbox/
│   ├── rmq/
│   │   └── rmq.sink.go  # SinkToken, ConfigToken, ErrConfig, Route, …
│   ├── outbox.capability.provider.go  # ServiceCapabilityProviders
│   ├── outbox.config.go  # Config, DestinationsConfig, DefaultConfig
│   ├── outbox.delivery.policy.go  # SinkFunc, DeliveryOutcome, ErrorClassifierFunc, TerminalError, …
│   ├── outbox.delivery.types.go  # State, DuplicateMode, ClaimRequest, LeaseRef, …
│   ├── outbox.errors.go  # ErrNotFound, ErrConflict, ErrDuplicateID, FieldError, …
│   ├── outbox.health.go  # Backlog, Health
│   ├── outbox.interfaces.go  # IAppender, AppendRequest, IBatchAppender, IDeliveryStore, …
│   ├── outbox.module.go  # StoreProviderFactory, StoreFeature, DefineStoreFeature, ForFeature
│   ├── outbox.postgres.config.go  # PostgresConfig, DefaultPostgresConfig
│   ├── outbox.postgres.interfaces.go  # IPostgresDB, IPostgresRowScanner
│   ├── outbox.postgres.migration.go  # PostgresMigration
│   ├── outbox.postgres.store.appender.go  # PostgresTxAppender
│   ├── outbox.postgres.store.delivery.go  # PostgreSQL store claim, ack and retry methods
│   ├── outbox.postgres.store.go  # PostgresStore, NewPostgresStore
│   ├── outbox.postgres.store.provider.go  # NewPostgresStoreFromDataSource, PostgresStoreProvider
│   ├── outbox.postgres.store.query.go  # PostgreSQL store query methods
│   ├── outbox.postgres.store.service.go  # PostgresStoreServiceInjections, PostgresStoreService, NewPostgresStoreService, PostgresStoreServiceProvider, …
│   ├── outbox.query.types.go  # SortField, SortDirection, TimeRange, Query, …
│   ├── outbox.redis.config.go  # RedisConfig, DefaultRedisConfig
│   ├── outbox.redis.store.appender.go  # Redis store append methods
│   ├── outbox.redis.store.composition.go  # RedisCompositionRequest
│   ├── outbox.redis.store.delivery.go  # Redis store claim, ack and retry methods
│   ├── outbox.redis.store.durability.go  # RedisDurabilityMode, ErrRedisUnsafeDurability, RedisDurabilityReport
│   ├── outbox.redis.store.go  # RedisStore, NewRedisStore
│   ├── outbox.redis.store.keys.go  # RedisKeys, NewRedisKeys, RedisClusterSlot
│   ├── outbox.redis.store.provider.go  # NewRedisStoreFromService, RedisStoreProvider
│   ├── outbox.redis.store.query.go  # Redis store query methods
│   ├── outbox.redis.store.scripts.go  # Redis Lua scripts
│   ├── outbox.redis.store.service.go  # RedisStoreServiceInjections, RedisStoreService, NewRedisStoreService, RedisStoreServiceProvider, …
│   ├── outbox.retry.go  # ExponentialBackoffConfig, ExponentialBackoff, NewExponentialBackoff, DefaultRetryPolicy
│   ├── outbox.service.go  # Service, NewService
│   ├── outbox.token.go  # ServiceInjections, Tokens, NewTokens, ModuleTokens
│   └── outbox.types.go  # ID, NewRecord, Record, CanonicalTime, …
├── postgres/
│   ├── postgres.config.go  # ErrConfig, ConfigToken, ProvideConfig, Config
│   └── postgres.module.go  # DataSourceToken, PoolToken, DataSourceInjections, NewDataSource, …
├── redis/
│   ├── redis.config.go  # ErrConfig, ConfigToken, ProvideConfig, Config
│   ├── redis.lease.store.go  # LeaseStore, LeaseStoreInjections, Leases, NewLeaseStore
│   ├── redis.module.go  # ServiceToken, Feature, ForFeature, Module
│   ├── redis.service.go  # ServiceInjections, Service, NewService
│   ├── redis.streams.config.go  # StreamsConfigToken, StreamsConfig, DefaultStreamsConfig, ProvideStreamsConfig
│   ├── redis.streams.errors.go  # ErrStreamsClosed, ErrStreamsWorkerCapacity, ErrStreamsDeliveryLost
│   ├── redis.streams.interfaces.go  # IStreamsService
│   ├── redis.streams.module.go  # StreamsServiceToken, StreamsServiceInjections, Streams
│   ├── redis.streams.service.go  # StreamsService, NewStreamsService
│   └── redis.streams.types.go  # StreamsStart, StreamsConsumerConfig, StreamsMessage
├── rmq/
│   ├── README.md  # RabbitMQ guide
│   ├── rmq.config.go  # ErrConfig, ProvideModuleConfig, ModuleConfig, Dial, …
│   ├── rmq.consumer.endpoint.go  # consumerEndpoint: start, drain, settle
│   ├── rmq.delivery.go  # Delivery: Ack, Reject, Retry
│   ├── rmq.interfaces.go  # IConnection, IChannel
│   ├── rmq.register.go # Register and the global connection module it imports
│   ├── rmq.policy.go  # ConsumerPolicy, RetryPolicy
│   ├── rmq.producer.confirm.go  # ErrUnroutable, ErrNacked, ErrConfirmUnsupported, PublishConfirmed, confirm channel pool
│   ├── rmq.producer.endpoint.go  # producerEndpoint: declare at start
│   ├── rmq.register.go  # Options, Register, Consumer, Producer, ConsumerSource, ProducerSource
│   ├── rmq.registry.go  # Service.Declare, Readiness, topology reapplication and repair
│   ├── rmq.service.go  # ServiceInjections, Service, NewRmqService
│   ├── rmq.status.go  # EndpointStatus, EndpointKind, Service.Endpoints, error codes, structured reports
│   ├── rmq.subscription.go  # Service.Consume, Subscription
│   ├── rmq.topology.go  # Topology, Route, Exchanges, Queues, Routes
│   └── rmq.types.go  # Args, Publication, IConsumer, IProducer, sources, Message, Disposition, errors, …
├── react.artifacts.go  # shared cross-package tokens
├── react.errors.go  # FieldError, InvalidField
└── react.types.go  # ILogger, ILifecycle, IHealthChecker, Duration
```

Tests mirror their production filenames (`<file>_test.go`). Shared fakes live in
`*.fixtures_test.go`; suites that need live infrastructure use `*.integration_test.go`
and skip without their environment variables. Agents follow [AGENTS.md](AGENTS.md).

## License

MIT. See [LICENSE](LICENSE).
