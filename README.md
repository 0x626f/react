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
- an application shell (`application`) with managed settings, an ordered
  services lifecycle and resource leases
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

    appModule := application.ContextModule(application.ContextConfig{
        Parent:              context.Background(),
        Interruptions:       []os.Signal{os.Interrupt, syscall.SIGTERM},
        EnableShutDownHooks: true,
    })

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

`application.Register[T](options)` provides a typed configuration as the global
module `Config[<T>]`. It loads `.env`, `.json`, `.yaml`/`.yml` and `.toml`
entries (package `application/config`): the `.env` files are loaded into the
process environment and decoded first, then the JSON, YAML and TOML files are
decoded over it in order, so files override the environment. A missing `.env`
is skipped; a missing config file fails the container. A `Relative` entry is
resolved against the directory of the file that calls `Register`. A `*T` with
`Validate() error` is validated. Providers derive module configs from it.

```go
package main

import (
    "github.com/0x626f/react/application"
    "github.com/0x626f/react/application/config"
    reactredis "github.com/0x626f/react/redis"
)

type AppConfig struct {
    Redis *reactredis.Config `yaml:"redis"`
}

var ConfigModule = application.Register(application.ConfigOptions[AppConfig]{
    // Token defaults to react.ApplicationConfigToken.
    Entries: []config.ConfigEntry{
        {FilePath: ".env", Relative: true},
        {FilePath: "config.yaml", Relative: true},
    },
    Providers: []application.ConfigProvider[AppConfig]{
        {
            Token: reactredis.ConfigToken,
            Provider: func(config *AppConfig) (any, error) {
                return config.Redis, nil
            },
        },
    },
})
```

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
        application.ContextModule(application.ContextConfig{EnableShutDownHooks: true}),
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
    "time"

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

func publish(container *gioc.Container) error {
    producer, err := gioc.Get[*rmq.ProducerService](container, rmq.ProducerServiceToken)
    if err != nil {
        return err
    }

    exchange := rmq.NewExchange("events").SetKind("direct").SetDurable(true)
    queue := rmq.NewQueue("events.created").SetDurable(true).SetBindings(
        rmq.Bind(exchange, "created")...,
    )

    service, err := gioc.Get[*rmq.Service](container, rmq.ServiceToken)
    if err != nil {
        return err
    }
    if _, err = service.CreateQueues(queue); err != nil {
        return err
    }

    producer.Bind(exchange)
    producer.WithTimeout(5 * time.Second)

    return producer.Produce(&rmq.Publication{
        Destination: "created",
        Message: amqp091.Publishing{
            ContentType: "application/json",
            Body:        []byte(`{"id":"example"}`),
        },
    })
}
```

Provide `rmq.ModuleConfigToken` with `ProvideModuleConfig` or a config derivation before adding `rmq.Module()`.
`ModuleConfig` takes either `url` (`amqp://` or `amqps://`) or the server fields
(`host`, `port`, `user`, `password`, `virtualHost`, `tls`), plus `dialTimeout`,
`retryCount` and `retryDelay`; it decodes from env, JSON, YAML or TOML and
`Validate()` reports a `*react.FieldError`. Leave `virtualHost` empty to use
RabbitMQ's default `/` virtual host. A nil config resolves the service, the
consumer service and producers to nil: the application runs without RabbitMQ.

- `rmq.Dial(ctx, config)` opens a connection whose TCP, TLS and AMQP handshakes
  are bounded by `ctx` and `dialTimeout`; `rmq.Probe(ctx, config)` dials and
  closes. `*rmq.Service` is a `react.IHealthChecker` too. `config.URI()`
  carries credentials and is never logged; failures go to `react.ILogger`.
- `producer.ProduceConfirmed(ctx, publication)` publishes as mandatory on its
  own channel and waits for the broker: `rmq.ErrUnroutable` when no queue took
  it, `rmq.ErrNacked` when the broker refused it.
- `queue.WithDeadLetterQueue()` dead-letters rejected and expired messages into
  `<queue>.dlq` through the default exchange; `CreateQueues` declares both.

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
the runtime (`RuntimeServiceToken`, `RuntimeSettingsToken`,
`ConfigurationToken`, `ManagedSettingsToken`). `react.types.go` holds the shared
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

`application.ContextModule` provides the application's lifetime context
(`react.ApplicationContextToken`) and its `*application.Lifecycle`
(`react.ApplicationLifecycleToken`, a `react.ILifecycle`), which owns the shutdown hooks
(`AddPreShutdownHook` before `AddHook`) and derives service contexts.

`application` also composes a whole process from one gioc graph, built once.
The shell (`application.Module`) imports `ContextModule` and provides the
runtime's two parts:

- `*runtime.Settings` (`react.RuntimeSettingsToken`) owns the managed
  configuration. It restores the domain's typed `runtime.Configuration` once
  (seed under `react.ConfigurationToken`, saved document in the `runtime.Store`,
  overrides from the application file) and manages every change: a merge patch
  (`Update`) is bound, validated and preflighted, the affected dynamic services
  stop, the document is saved and the services start again. `Current` /
  `CurrentOf` return the configuration in effect; `Manage`, `Register` and
  `UpdateDocument` handle further documents and services that follow a part
  of one.
- `*runtime.Service` (`react.RuntimeServiceToken`) owns the lifecycle. Process
  services register with `RegisterProcess` and `Run` starts them; the domain's
  components (`runtime.Add`, `Go`, `Every`, `OnStart`, `Hook`) start in
  registration order, stop in reverse and restart when the settings they
  follow change. `Status` reports their state.

The domain module (Global) provides the configuration seed, and its
components register with the Service while they are constructed.

```go
var DomainModule = gioc.NewModule("Domain").Global().Provide(
    gioc.ValueProvider[runtime.Configuration](react.ConfigurationToken, &Settings{}, true),
    // components: runtime.Add(service, component) in their constructors
)

process, err := application.Create(application.Module(application.Options{
    Name:       "pricing",
    ID:         instanceID, // react.ApplicationIdToken
    StoreToken: SettingsStoreToken, // any runtime.Store; memory without it
    Imports:    []*gioc.Module{config, observability.Module(observability.Config{}), infrastructure},
}), DomainModule)
if err != nil {
    log.Fatal(err)
}
err = process.Run() // runs process services until the context ends
```

Infrastructure is behind interfaces:

- `runtime.Store` persists the managed settings document
  (`react.RuntimeStoreToken`, through `Options.StoreToken`).
- `lease.Registry[S]` guards resources of any comparable type against
  duplicate deployments over the `lease.Store` under `react.LeaseStoreToken`:
  `lease.MemoryStore` for one instance, `redis.ForFeature(redis.Leases)` for
  instances sharing Redis. The holder is the application instance (name, ID,
  tag); without an instance ID the registry is nil and guards nothing.

```go
modules := []*gioc.Module{
    reactredis.ForFeature(reactredis.Leases), // react.LeaseStoreToken
    lease.Module(lease.Config[Platform]{
        Key: func(p Platform) (string, error) { return "app:lease:pricing:" + p.Name, nil },
    }), // react.LeaseRegistryToken
}

leases := gioc.MustResolve[*lease.Registry[Platform]](react.LeaseRegistryToken, values)
held, err := leases.Hold(ctx, platform) // held ends when the lease is lost
go leases.Run(ctx, onLost)
```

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

`outbox/rmq` delivers records to RabbitMQ: `outboxrmq.Module(config)` routes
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
│   │   └── config.loader.go  # ErrFormat, ConfigEntry, Load, Into, …
│   ├── lease/
│   │   ├── lease.memory.go  # MemoryStore
│   │   └── lease.registry.go  # ErrUnavailable, Holder, Store, ConflictError, …
│   ├── runtime/
│   │   ├── runtime.document.go  # Merge, Same, Specified, MemoryStore
│   │   ├── runtime.service.go  # Config, ServiceInjections, Component, Observer, …
│   │   ├── runtime.settings.go  # Settings, SettingsInjections, NewSettings, CurrentOf
│   │   ├── runtime.types.go  # ErrConfiguration, ErrState, ErrUnknown, State, …
│   │   └── runtime.updates.go  # managed settings updates and key locks
│   ├── application.application.go  # Application, Create
│   ├── application.base.service.go  # BaseServiceInjections, BaseService, BaseConfigurableService, InjectFromBase
│   ├── application.config.go  # ConfigOptions, ConfigProvider, Register, DeriveConfig
│   ├── application.lifecycle.go  # ShutDownHook, ContextConfig, ContextModule, ContextProvider, …
│   └── application.module.go  # ErrBootstrap, Options, Module, Satisfy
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
│   ├── rmq.config.go  # ErrConfig, ProvideModuleConfig, ModuleConfig, Dial, …
│   ├── rmq.consumer.service.go  # ConsumerServiceInjections, ConsumerService, NewConsumerService
│   ├── rmq.interfaces.go  # IConnection, IChannel
│   ├── rmq.module.go  # Module
│   ├── rmq.producer.confirm.go  # ErrUnroutable, ErrNacked, ErrConfirmUnsupported, PublishConfirmed
│   ├── rmq.producer.service.go  # ProducerServiceInjections, ProducerService, NewProducerService
│   ├── rmq.service.go  # ServiceInjections, Service, NewRmqService
│   └── rmq.types.go  # Args, Error, ChannelProvider, OutcomeMessage, …
├── react.artifacts.go  # shared cross-package tokens
├── react.errors.go  # FieldError, InvalidField
└── react.types.go  # ILogger, ILifecycle, IHealthChecker, Duration
```

Tests mirror their production filenames (`<file>_test.go`). Shared fakes live in
`*.fixtures_test.go`; suites that need live infrastructure use `*.integration_test.go`
and skip without their environment variables. Agents follow [AGENTS.md](AGENTS.md).

## License

MIT. See [LICENSE](LICENSE).
