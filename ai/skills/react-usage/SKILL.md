---
name: react-usage
description: Use github.com/0x626f/react as a dependency in another Go service. Use when adding react to a project, composing a process from its gioc modules (application shell, config, observability, PostgreSQL, Redis, RabbitMQ, REST, outbox, cipher, leases), writing services or repositories that are injected by its tokens, or debugging a react-based container that fails to build. It covers installation, module composition, configuration, base services, the runtime, optional infrastructure, and what to verify. It does not cover changing react itself; for that, follow the repository's AGENTS.md.
---

# Using react in another project

`github.com/0x626f/react` is a set of composable application modules built on
the `github.com/0x626f/gioc` dependency-injection container. A consumer
service is one gioc graph: react's modules provide infrastructure under shared
tokens, and the service's own modules resolve those tokens.

React's `AGENTS.md` points here, so an agent that scans the dependency (in
the module cache, `$(go env GOMODCACHE)/github.com/0x626f/react@<version>/`)
finds this file. Read the copy that matches the version the consumer pins.

## 1. Ground truth before writing code

- The source of truth is the version pinned in the consumer's `go.mod`, not
  memory and not this file. Before using any symbol, check it:

  ```sh
  go doc -short github.com/0x626f/react/<package>
  go doc github.com/0x626f/react/<package> <Symbol>
  ```

  Some README examples in react lag the code (for example `observability.Module`
  takes no arguments). When the README and `go doc` disagree, `go doc` wins.
- Read the package docs for the parts you use. `outbox` and `inbox` have their
  own `README.md` with delivery and atomicity rules; read them in full before
  using either.
- Match the consumer's `go` directive to react's (`go 1.26` or later). Don't
  pin a different `gioc` version from the one react requires; let `go mod tidy`
  choose it.

## 2. Installation

```sh
go get github.com/0x626f/react@<version>   # a tag, for example v0.3.0
go mod tidy
```

Import only the subpackages you use. Infrastructure packages collide with
driver names, so alias them:

```go
import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/runtime"
	"github.com/0x626f/react/observability"
	reactpostgres "github.com/0x626f/react/postgres"
	reactredis "github.com/0x626f/react/redis"
	reactrmq "github.com/0x626f/react/rmq"
)
```

## 3. The composition model

Everything crosses boundaries through **tokens** (`gioc.Token`, a string).

- Shared tokens live in package `react` (`react.artifacts.go`):
  `ApplicationNameToken`, `ApplicationIdToken`, `ApplicationTagToken`,
  `ApplicationContextToken`, `ApplicationLifecycleToken`,
  `ApplicationConfigToken`, `LoggerToken`, `LoggerConfigToken`,
  `ObservabilityServiceToken`, `LeaseStoreToken`,
  `LeaseRegistryToken`, `PostgresDataSourceToken`, `PostgresPoolToken`,
  `RedisServiceToken`, `RmqServiceToken`.
- Package tokens live in their package (`reactpostgres.ConfigToken`,
  `reactredis.ConfigToken`, `reactredis.StreamsServiceToken`,
  `reactrmq.ModuleConfigToken`, `reactrmq.ServiceToken`, …).
- Each react constructor exports its injection list
  (`reactredis.ServiceInjections`, `lease.RegistryInjections`, …). Read it to
  know which tokens a module needs before you add it.
- A module that other modules resolve by token must be `Global()` or be
  imported by the module that needs it, and the provider must be **exported**
  (the last argument of `gioc.ValueProvider`/`gioc.FactoryProvider` is
  `true`). Since gioc v0.4.0 a global module hides its non-exported providers
  from other modules and doesn't pass on its imports. For the full gioc rules,
  read `ai/skills/gioc-usage/SKILL.md` in the gioc module.
- Resolve a react value inside a factory with the package's typed helper,
  which wraps `gioc.MustResolve` and panics when the token is not provided.
  Prefer it to `gioc.MustResolve[T](Token, values)`:
  - `application`: `ResolveName`, `ResolveId`, `ResolveTag`,
    `ResolveContext`, `ResolveLifecycle`;
  - `application/config`: `ResolveConfig[T]` (default token only; a
    `WithToken` or projection token resolves with `gioc.MustResolve`);
  - `application/lease`: `ResolveRegistry[S]`, `ResolveStore`;
  - `application/runtime`: `ResolveConfigurationService`;
  - `observability`: `ResolveService`, `ResolveLogger`, `ResolveLoggerConfig`;
  - `cipher`: `ResolveService`;
  - `postgres`: `ResolveDataSource`, `ResolvePool` (nil without a Config);
  - `redis` (`reactredis`): `ResolveService`, `ResolveStreamsService`;
  - `rmq` (`reactrmq`): `ResolveService`;
  - `outbox`, `inbox`: `ResolveService[Tx]`.

  Resolve other values with
  `gioc.MustResolve[T](token, values)` (or
  `gioc.Resolve` when a missing value is acceptable). Resolve from outside the
  graph with `gioc.Get[T](container, token)`.
- Name the consumer's own tokens as `gioc.Token` constants
  (`const OrdersToken gioc.Token = "Orders"`) and keep them in the consumer's
  `<module>.types.go`.

### Registration and options

Every module that takes configuration has **one** entry point,
`<package>.Register(options)`, and builds its options with `<package>.Options()`
plus `With…` methods. The options type is `RegisterOptions` (generic ones carry
the type parameter: `config.Options[T]()`, `lease.Options[S]()`).

```go
module := application.Register(application.Options().WithName("orders").WithTag("prod"))
```

- Options have private fields; never write a struct literal or a functional
  option. `With…` returns the same pointer for chaining. A scalar builder
  replaces (`WithName`, `WithToken`); a list builder appends in call order
  (`WithSources`, `WithProviders`, `WithConsumers`, `WithRepositories`). A boolean
  takes its value: `WithShutdownHooks(false)`.
- `Register(nil)` is `Register(Options())`: the documented defaults. A
  registration reads the options when called, so changing them afterwards has
  no effect.
- Options never validate and never carry modules. A bad value (a missing name,
  a negative duration, an empty or duplicate token, a nil constructor) fails
  **composition** with the package's sentinel (`application.ErrBootstrap`,
  `runtime.ErrInvalid`, `lease.ErrOptions`, `rmq.ErrEndpoint`, `postgres.ErrInvalid`,
  …); nothing panics. Check composition errors with `errors.Is`.
- Dependencies from other modules arrive through `Import` on the result:
  `reactrmq.Register(opts).Import(settingsModule)`.
- Registrations of one kind use typed helpers that return opaque values
  (`reactrmq.Consumer`, `reactrmq.Producer`, `reactpostgres.Repository`,
  `config.Source`, `config.Provider`); pass them to the matching `With…`.
- Modules without options (`outbox.Register[Tx]()`, `inbox.Register[Tx]()`,
  `cipher.Register()`, `observability.Module()`) take no arguments.

### Optional infrastructure resolves to nil

PostgreSQL, Redis and RabbitMQ are optional: when their config value is nil,
the service, data source, pool, repositories, streams, lease store, producers
and consumers resolve to **nil** and the application runs without them. Code
that resolves them must handle nil explicitly (skip the feature, or fail the
constructor with a clear error when the feature is required). Never call a
method on a resolved infrastructure value before checking it.

## 4. Two ways to start a process

### a. Full application shell (preferred for services)

`application.Setup(root)` builds one root module once; `Run` blocks until the
context ends (`os.Interrupt` and `SIGTERM` by default), then runs the shutdown
hooks. It starts nothing: services start themselves from their constructors
(section 6). The root module imports `application.Register` and the domain:

```go
var Root = gioc.NewModule("OrdersModule").Global().Import(
	application.Register(application.Options().
		WithName("orders").
		WithId(instanceID). // react.ApplicationIdToken; generated as application-id-<uuid> when unset
		WithTag("prod")),   // react.ApplicationTagToken; generated as application-tag-<uuid> when unset
	ConfigModule,           // config.Register, section 5
	observability.Module(), // logger + per-consumer observability services
	reactpostgres.Register(reactpostgres.Options(). // section 7
		WithRepositories(reactpostgres.Repository(OrdersRepositoryToken, NewOrdersRepository))),
	DomainModule,
)

process, err := application.Setup(Root)
if err != nil {
	log.Fatal(err)
}
if err = process.Run(); err != nil {
	log.Fatal(err)
}
```

An unset ID or tag is generated (`application-id-<uuid>`,
`application-tag-<uuid>`, once per `Register` module). Because `Register` always
provides both tokens, a configuration projection must not provide them too.

The domain module is `Global()`, imports `runtime.Register` and registers its
services from their constructors (section 6):

```go
var DomainModule = gioc.NewModule("OrdersModule").Global().
	Import(runtime.Register(nil)).
	Provide(
		runtime.ProvideConfigurationStore(OrdersSettingsStore), // required by runtime.Register
		gioc.FactoryProvider(OrdersWorkerToken, gioc.NewFactory(
			gioc.Inject(runtime.ConfigurationServiceToken, react.ApplicationContextToken),
			gioc.Singleton,
			func(values gioc.Injections) (*OrdersWorker, error) {
				services := runtime.ResolveConfigurationService(values)
				ctx := gioc.MustResolve[context.Context](react.ApplicationContextToken, values)
				worker := &OrdersWorker{settings: &Settings{BatchSize: 100}}
				if err := services.Register(OrdersWorkerToken, worker, worker.settings); err != nil {
					return nil, err
				}
				return worker, services.Start(OrdersWorkerToken, ctx)
			},
		), true),
	)
```

- `Setup` fails with `application.ErrBootstrap` when the root is missing or
  does not import `Register`. A failed construction still runs the shutdown
  hooks.
- `Run` may be called once.

### b. Bare container (tools, tests, small workers)

Add `application.Register` and the modules you need, then wait on the
lifecycle:

```go
container := gioc.NewContainer()
err := container.AddModules(
	gioc.NewModule("ConfigModule").Global().Provide(
		gioc.ValueProvider(react.LoggerConfigToken, &observability.LoggerConfig{Level: author.INFO}, true),
	),
	application.Register(application.Options().
		WithName("worker").
		WithInterruptionSignals(os.Interrupt, syscall.SIGTERM)),
	observability.LoggerModule(),
)
if err == nil {
	err = container.Run()
}
if err != nil {
	log.Fatal(err)
}
lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
if err != nil {
	log.Fatal(err)
}
lifecycle.Await()
_ = lifecycle.Shutdown()
```

The caller owns shutdown in a bare container: without `lifecycle.Shutdown()`,
the hooks never run and infrastructure is not closed.

## 5. Configuration

`config.Register(config.Options[T]()…)` from
`github.com/0x626f/react/application/config` returns a global `Config[<T>]`
module. `T` implements `config.IConfig` (`Validate() error`) and is a struct or
a pointer to one; use `Register[*AppConfig]` when `Validate` has a pointer
receiver. The module provides a single `T` under `react.ApplicationConfigToken`
(or `WithToken`). It validates the merged value once, before any token is
published, and then runs the projections added with `WithProviders`. An empty,
duplicate or root-colliding projection token fails composition.

```go
type AppConfig struct {
	Log      *observability.LoggerConfig `json:"log" yaml:"log" toml:"log"`
	Postgres *reactpostgres.Config       `json:"postgres" yaml:"postgres" toml:"postgres"`
	Redis    *reactredis.Config          `json:"redis" yaml:"redis" toml:"redis"`
}

func (config *AppConfig) Validate() error { … } // config.IConfig; called once

var ConfigModule = config.Register(config.Options[*AppConfig]().
	WithSources(
		config.Source(".env", true),
		config.Source("config.yaml", true),
	).
	WithProviders(
		config.Provider(react.LoggerConfigToken, func(config *AppConfig) (any, error) { return config.Log, nil }),
		config.Provider(reactpostgres.ConfigToken, func(config *AppConfig) (any, error) { return config.Postgres, nil }),
		config.Provider(reactredis.ConfigToken, func(config *AppConfig) (any, error) { return config.Redis, nil }),
	))
```

- Precedence, lowest to highest: `env` default tags, then JSON, YAML and TOML
  files in source order, then listed dotenv files, then the process
  environment, which wins, even when a variable is set to an empty value. An
  empty variable of a field with a `default` tag takes the default, which a
  structured file still replaces.
  Dotenv values are decoded into fields tagged `env` and never enter the
  process environment. Each structured file is decoded by its gota codec: keys match
  the `json`, `yaml` or `toml` tag of the file's format, so tag file fields
  with all three, and keys that match no field are ignored. Missing dotenv
  files are skipped. `WithFileOnly(true)` uses just the structured files.
- `config.Source(path, true)` resolves a relative path against the directory of
  the running executable (not the Go file, and not `go run`'s temporary
  directory). Unmarked relative paths use the working directory and absolute
  paths are used as given. `Load` and `Into` take no base directory.
- Infrastructure configs carry `env` tags (`POSTGRES_URL`, `REDIS_URL`,
  `RMQ_URL` and others), lower-camel file keys and durations as strings
  (`react.Duration`; JSON and TOML also take integer nanoseconds). They take a URL or server fields. Their validators return
  a `*react.FieldError` that matches the package sentinel through `errors.Is`.
- Gota allocates nested struct pointers during environment decoding. For an
  optional connection, check the connection settings in its provider and
  return a typed nil when it is disabled. For fixed values, use
  `reactpostgres.ProvideConfig`, `reactredis.ProvideConfig` or
  `reactrmq.ProvideModuleConfig`.
- Keep configuration values out of logs. URLs and passwords may carry
  credentials.

## 6. Dynamic services and configuration (`application/runtime`)

`runtime.Register(runtime.Options()...)` provides one
`*runtime.ConfigurationService` (`runtime.ConfigurationServiceToken`; the runtime
tokens live in `application/runtime`, not in `react`). A service
that follows editable configuration implements `runtime.IDynamicService` and
its configuration implements `config.IConfig`:

```go
type Settings struct {
	BatchSize int `json:"batchSize"`
}

func (settings *Settings) Validate() error {
	if settings.BatchSize <= 0 {
		return errors.New("orders settings: batchSize must be positive")
	}
	return nil
}

func (worker *OrdersWorker) Start(ctx context.Context) error { return nil }
func (worker *OrdersWorker) Stop(ctx context.Context) error  { return nil }

// Update runs while the worker is stopped: true and nil when the new
// configuration is in effect, otherwise false and the reason.
func (worker *OrdersWorker) Update(ctx context.Context, value config.IConfig) (bool, error) {
	settings, ok := value.(*Settings)
	if !ok {
		return false, errors.New("orders: unexpected configuration type")
	}
	worker.settings = settings
	return true, nil
}
```

In its constructor the service resolves its injections, registers itself with
its initial configuration and the tokens of the services it depends on, and
starts:

- `services.Register(key, service, initial, dependencies...)`: `key` and the
  dependencies are `gioc.Token`s. A dependency cycle fails with
  `runtime.ErrCycle`. When the store holds a configuration for `key`, it is
  applied through `Update` and replaces `initial`.
- `services.Start(key, ctx)`: starts the dependencies that are not running,
  dependencies first, then the service. `services.Stop(key, ctx)` stops the
  running dependents first. Neither is automatic: `Process.Run` starts nothing.
- `services.Update(key, value)`: validates `value`, stops the running
  dependents (reverse dependency order) and the service, calls its `Update`,
  saves with the store and starts them again. It returns `true, nil` when the
  service was updated and saved, `true, err` when it was updated but the save
  or a restart failed, and `false, err` otherwise (the services it stopped
  start again). Updates, starts and stops run one at a time.
- `services.Status(key)`: `runtime.Running`, `Stopped`, `Updating` or `Failed`,
  for health endpoints. It never waits.
- Configurations live in a `runtime.IConfigurationStore` (`Load(ctx, key)`,
  `Save(ctx, key, value)`) that the parent module provides with
  `runtime.ProvideConfigurationStore(store)`. There is no built-in store: composition fails
  without one. `Load` returns `nil, nil` when nothing is stored.
- `WithServiceStartDuration`, `WithServiceStopDuration` and
  `WithServiceUpdateDuration` bound each call; zero leaves the parent context's
  deadline. The runtime maps no errors to codes.
- A service's `Start`, `Stop` and `Update` must not call the
  `ConfigurationService`: the calls are serialized and would wait for themselves.

## 7. Services and repositories

### Base services

Embed `application.BaseService`, or `application.BaseConfigurableService[T]`
for a service with its own config, and build it by injection:

```go
var QuotesInjections = application.InjectFromBase(QuotesConfigToken)

type Quotes struct {
	application.BaseConfigurableService[*QuotesConfig]
}

func NewQuotes(injections gioc.Injections) (*Quotes, error) {
	service := &Quotes{}
	service.Bootstrap(QuotesToken, QuotesConfigToken, injections)
	return service, nil
}
```

`Bootstrap` gives the service `Ctx` (ends with the application), `Stop`,
`Lifecycle`, `Logger` and its own `Observability` service. `Observability` is
nil, with a warning, when the logger isn't an `*author.Logger`; check it
before use. The injection list must include `application.BaseServiceInjections`;
`InjectFromBase` appends them.

### PostgreSQL

```go
var PostgresModule = reactpostgres.Register(reactpostgres.Options().WithRepositories(
	reactpostgres.Repository(OrdersRepositoryToken, NewOrdersRepository), // func(*pgxext.DataSource) *OrdersRepository
	reactpostgres.WithRepository(AuditRepositoryToken, NewAuditRepository,
		reactpostgres.DataSourceToken, react.LoggerToken), // func(gioc.Injections) (T, error)
))
```

- Needs `reactpostgres.ConfigToken`, `react.LoggerToken`, the application
  context and lifecycle. It opens and pings the pool within `connectTimeout`
  and closes it on shutdown.
- The config takes `url` or the server fields; a `user` or `password` next to
  `url` is a validation error. Set `statementTimeout` and
  `idleInTransactionTimeout` so the server cancels a runaway statement and
  ends a session left idle in a transaction. Zero keeps the server's setting;
  when set, each is at least 1ms.
- Repositories take `*pgxext.DataSource` (a `react.IHealthChecker`); the raw
  `*pgxpool.Pool` is under `react.PostgresPoolToken`. Use `pgxext` for queries
  and transactions; check its `go doc` for the pinned version.
- Without a config, repositories are nil (section 3).

### Redis

- `reactredis.Register(nil)` provides `*reactredis.Service` (`ServiceToken`) from
  `reactredis.ConfigToken`. The config names one deployment: `url`, `host`
  and `port`, `addresses` with `cluster`, or `addresses` with `masterName`
  (Sentinel, with `sentinelUser` and `sentinelPassword`). With `url`, setting
  `tls`, `user`, `password`, `database`, `cluster`, `masterName` or the
  Sentinel credentials is a validation error naming the field; use
  `rediss://` for TLS. `Config.NewClient()` builds a client you own and close.
- Every helper (`Set`, `Get`, `Scan`, `Add`, `Delete`, …) takes `ctx` first.
  `Scan(ctx, pattern, count)` returns a lazy `iter.Seq2[string, error]`; in
  cluster mode it scans every primary.
- `reactredis.Register(reactredis.Options().WithStreams(true))` adds the streams
  service. It also needs `reactredis.ProvideStreamsConfig(&config)` (start from
  `reactredis.DefaultStreamsConfig()`).
- Streams consumers acknowledge each message with `streams.Ack` after the work
  succeeds; skip `Ack` to retry. Requesting more consumers than the remaining
  `WorkerCount` returns `ErrStreamsWorkerCapacity`. Cancel the `Consume`
  context to release its workers.
- `Consume` channels are unbuffered: each reader holds at most `BatchSize`
  fetched entries and keeps them fresh every `RefreshInterval` (zero means a
  third of `ReclaimAfter`, and it must be below it) until the receiver takes
  them. Set `TrimInterval` to delete entries every group acknowledged (zero
  trims nothing). `MaximumStreamLength` is a capacity cap that may drop
  unacknowledged entries, not retention.
- In cluster mode a stream name needs a hash tag (`{orders}`), or `Consume`
  fails with `ErrStreamsHashTag`. A reader that stops leaves the group only
  when it owns no pending entry.
- The streams service closes in the close tier (`AddHook`), after the
  pre-shutdown hooks stopped the services that consume its channels.

### RabbitMQ

- `reactrmq.Register(...)` is the only entry point: it brings the shared
  `*reactrmq.Service` (built from `reactrmq.ModuleConfigToken`) and the
  endpoints. A container holds one registration.
- Declare topology with `reactrmq.NewExchange`, `NewQueue` and `Bind` in the
  endpoint's `Topology()` (or `service.Declare(ctx, …)`); `CreateQueues(ctx, …)`
  is not reapplied on reconnect. `queue.WithDeadLetterQueue()` adds `<queue>.dlq`.
- Use `reactrmq.PublishConfirmed(ctx, service, exchange, publication)` when a
  publication must not be lost; handle `reactrmq.ErrUnroutable`, `reactrmq.ErrNacked` and
  `reactrmq.ErrBlocked` (a resource alarm blocks publishing) with
  `errors.Is`. Build publications with `reactrmq.NewPublication(destination,
  routing, message)`: `reactrmq.Mandatory` fails an unroutable publication with
  `ErrUnroutable`, `reactrmq.Discardable` lets the broker drop it.
- Prefer typed endpoints: `reactrmq.Register(reactrmq.Options().WithConsumers(…).WithProducers(…))`
  (call `Import` on the result for shared modules) with the helpers `Consumer`, `Producer`, `ConsumerSource` and
  `ProducerSource`. They need `runtime.Register` in the graph, register with the
  runtime service by their injection tokens and start in construction order.
  Consumers return `Accepted`, `Retrying` or `Rejected` and run under a
  `ConsumerPolicy` (`Concurrency`, `Prefetch`, timeouts, `Retry{Budget, Delay,
  MaxDelay}`); topology is `Topology{Exchanges, Queues, Routes}` with no
  `Queue.Bindings`. A producer is an `IProducer`.
- In every `ConsumerPolicy`, give `Retry` a budget or a delay (a zero `Retry`
  is invalid), declare a dead-letter route on the queue (`WithDeadLetterQueue`)
  or set `DiscardRejected`, and set `DrainTimeout` or `HandlerTimeout` so a
  stuck handler cannot hold shutdown. Delivery is at least once: make handlers
  idempotent by `Message.ID`. Wire `Service.Readiness().Consumers` into the
  readiness check, because a consumer whose queue is gone keeps the connection
  healthy.

### REST

- `rest.Register(rest.Options()…)` is the only entry point and a container
  holds one: give every controller to one `WithControllers` (feature packages
  export their `rest.Controller(token, injections, constructor)` providers) and
  `Import` the modules their constructors resolve from. A global module
  provides `rest.ProvideConfig(&rest.Config{…})`; the server also needs the
  application module and `react.LoggerToken`.
- Request IDs and the access log are opt-in handlers:
  `WithHandlers(rest.AccessLog(nil), rest.RequestId(nil), …)`. `RequestId`
  keeps a valid inbound `X-Request-Id` (`WithHeader` changes it) or generates
  one, echoes it, and puts it in the request's `ctx` under
  `observability.RequestIdCtxKey` (`WithContextKey` changes it): log with that
  `ctx`, not `context.Background()`. `AccessLog` logs method, route pattern,
  status, duration and request ID at `WithLevel` (default `author.INFO`).
- `WithHandlers` takes `*rest.Handler`: mount CORS and security headers with
  `WithHandlers(rest.Helmet(nil), rest.CORS(rest.NewCORSConfig().WithAllowOrigins(…)))`
  and other fiber middleware with `rest.NewHandler(handler)`. An invalid
  config fails composition with `rest.ErrRegistration`, not a panic.
- A controller implements only `Resources() []*rest.Resource`. Each resource
  is a path with endpoints, one per method, each a handler function (a method
  value of the controller) of the signature `func(ctx, request)
  (rest.IResponse, error)`:
  `rest.NewResource("/users/{id:int}").WithEndpoint(rest.Get(controller.find)).WithEndpoint(rest.Delete(controller.remove))`.
  `rest.Endpoint(rest.MethodPut, handler)` serves any method; there is no
  routing inside a handler. Paths use `{id}`, `{id:int}`, `{year?}` and a last
  `{*path}`, never fiber's `:id` or `*`. Route metadata (roles, cache hints)
  goes in `Resource.WithValue`, read by guards and interceptors through
  `request.Resource().Value(key)`. There are no decorators and no reflection.
- A resource lists what applies to all of its endpoints, and an endpoint what
  applies to its method alone (`rest.Delete(h).WithGuards(admin)`):
  `WithMiddlewares`, `WithGuards`, `WithInterceptors`, `WithFilters` on both.
  Resource's stages wrap the endpoint's; the endpoint's filters answer first.
  Inject enhancers that need services into the controller's constructor.
  Options carry global middlewares, guards and interceptors (`rest.Middleware`,
  `rest.Guard`, `rest.Interceptor`); global guards run before the resource's
  and endpoint's, and read `request.Operation().Value(k)` or
  `request.Resource().Value(k)` for public marks. There are no global filters.
- Return `*rest.Exception` (`rest.NotFound(msg)`, `rest.NewException(status,
  msg)`) for client errors; any other error is a logged 500. Map domain errors
  to responses with an `IExceptionFilter` (`Resource.WithFilters`, one shared
  filter value) rather than in every handler.
- Decode input with `rest.Body[T]`, `rest.Query[T]` and `rest.Params[T]`,
  `T` a struct or a pointer to one; give `T` a `Validate() error` method and pass `rest.IPipe[T]` values to
  normalize it. Their errors are already the right answer: return them as is.
  A pipe rejects input with `rest.BadRequest(…)`; any other pipe error is a
  logged 500, so pipes may do I/O without leaking its errors.
- When paths overlap, the most specific wins (`/users/me` over
  `/users/{id:int}` over `/users/{id}`); paths equal but for names,
  constraints, `?` or letter case (fiber matches case-insensitively) conflict
  with `rest.ErrRoute`. Constraint arguments are checked at composition
  (`{id:min(1)}`, not `{id:min}`; a `regex` must compile), and so are nil
  enhancers on a resource.
- Response headers replace a handler's under the same name and repeat as
  separate lines (`WithHeader("Set-Cookie", …)` twice); `Vary` adds to the
  handlers' (CORS's `Origin`). A panic answers 500 keeping only the headers
  the handlers set before the pipeline.
- Controllers and enhancers are singletons serving concurrent requests. The
  server binds during construction (a taken port fails composition with
  `rest.ErrServer`). The module drains it from a pre-shutdown hook
  (`Server.Drain`, bounded by `Config.ShutdownTimeout`): it refuses new
  requests, cancels the rest and waits `Config.AbortTimeout`, streamed bodies
  included; `rest.ErrAbandoned` reports handlers that ignored their context.
  It closes undrained only with the application context when shutdown hooks
  are disabled. `readTimeout` defaults to 30s (negative disables it) and
  `idleTimeout` to 120s. `writeTimeout` defaults to none (zero or negative):
  set it only when no endpoint streams. Set `Config.RequestTimeout` to bound
  handlers (503 on expiry) and honor `ctx` in them; a `SendStream` body keeps
  its `ctx` until that deadline, so set it above the longest stream. `rest.ServerToken` resolves the `*rest.Server`
  (`Address`, `Routes`, `Probe`); tests use `Config{Host: "127.0.0.1"}` (port 0)
  and call `server.Address()`.

### Transactional outbox and inbox

React ships contracts and services; it ships no store, no sink, no table and no
conformance suite. Implement `outbox.IStore[Tx]`, `outbox.ISink`
and `inbox.IStore[Tx]` over your own tables, where `Tx` is your
unit-of-work type, and test them against the "Store requirements" sections of
`outbox/README.md` and `inbox/README.md`.

- Import `outbox.Register[Tx]()` and `inbox.Register[Tx]()` once each, with
  `runtime.Register` in the application. Neither takes options.
- Provide each port under its token from a **global** module
  (`outbox.StoreToken`, `outbox.SinkToken`,
  `inbox.StoreToken`, or the `Provide*` helpers), exactly once. Project
  the configs with `config.Provider(outbox.ConfigToken, …)` and
  `config.Provider(inbox.ConfigToken, …)`.
- Inject `outbox.ServiceToken` and `inbox.ServiceToken` where you
  need `Append`, `Replay` or `Accept`. A dynamic service that calls them
  declares those tokens as dependency keys.
- Compose a `MessageId` once from what makes the fact unique
  (`outbox.JoinMessageId`, `outbox.DeriveMessageId`); never a random value per
  attempt. The same id travels to the receiver's inbox.
- The sink's `Dependencies()` lists the runtime keys of the services it
  delivers through, and the sink must inject those services so that they are
  registered before the outbox.
- The runtime starts both services and stops them at shutdown, before the
  infrastructure closes: add no hook for them.
- `outbox.Config.Retry.Budget` 0 means `DefaultRetryBudget` (10 attempts); a
  negative budget retries without limit. `Retention` 0 means
  `DefaultRetention` (7 days); a negative one keeps records forever.
- `inbox.Config.Window` 0 means `DefaultWindow` (14 days); a negative one
  keeps receipts forever. `Accept` requires `ProducedAt` unless the window is
  negative.
- Delivery is at least once and unordered, neither per destination nor per
  key: a receiver that needs order restores it. `inbox.ErrExpired` means
  "possibly applied": dead-letter the message, never drop it. Read
  `outbox/README.md` and `inbox/README.md` before using either.

### Leases, cipher, observability

- `lease.Register(lease.Options[S]().WithKey(…))` gives a
  `*lease.Registry[S]` (`react.LeaseRegistryToken`) over `react.LeaseStoreToken`
  (there is no built-in store: provide your own `lease.IStore`).
  Its holder identity is the application's ID and tag; a missing store or empty instance ID fails composition with
  `lease.ErrOptions`. The registry refreshes on the application lifecycle and
  releases at shutdown (`WithLifecycle(false)` opts out); a lease's context
  ends at its expiry (`lease.ErrExpired`). Send `lease.FenceOf(ctx)` with
  downstream writes so they can reject a stale holder. `Release`,
  `Retain` and `Close` return store failures.
- `cipher.Register()` provides the stateless `*cipher.Service`
  (`cipher.ServiceToken`); `Import` the module where it is injected. The
  service holds no key or algorithm and its accessors return stateless
  algorithms, so concurrent requests may use different algorithms and keys with
  no locking. The key is an argument of every call:
  - encryption: `AES256GCM()`, `AES128GCM()`, `ChaCha20Poly1305()`,
    `XChaCha20Poly1305()` give `Encrypt(ctx, key, plaintext, associatedData...)`
    and `Decrypt(ctx, key, ciphertext, associatedData...)` (32-byte keys; 16 for
    AES-128). `Decrypt` only opens its own algorithm's ciphertexts; for key
    rotation, `algorithm.Keyring(cipher.KeyringOptions{Keys, Primary, Unkeyed})`
    gives `Encrypt`/`Decrypt` carrying an authenticated key ID, plus
    `NeedsRotation` (`ErrUnknownKey`);
  - hashing: `SHA256()`, `SHA384()`, `SHA512()`, `SHA512_256()`, `SHA3_256()`,
    `SHA3_512()`, `BLAKE2b_256()`, `BLAKE2b_512()` give `Digest`,
    `DigestReader`, `New`, `Size` and the keyed `HMAC`, `VerifyHMAC`, `NewHMAC`;
  - signatures: `Ed25519()`, `ECDSAP256SHA256()`, `ECDSAP384SHA384()`,
    `RSAPSSSHA256()`, `RSAPKCS1v15SHA256()` give `Sign(crypto.Signer, message)`
    (pass a KMS or HSM backed signer to keep the key out of the process),
    `Verify(publicKey, message, signature)`, `ParsePrivateKey` and
    `ParsePublicKey`.

  Keys come from a secret source, never from config files, fixtures or logs.
  Test failures with `errors.Is` against `ErrInvalidTag`, `ErrInvalidSignature`,
  `ErrInvalidKey`, `ErrDecryption`. MD5, SHA-1 and secp256k1 are not provided.
- `service.PasswordHasher(cipher.PasswordOptions{})` validates the argon2id
  cost settings once (zero fields take the RFC 9106 defaults) and returns an
  immutable `*cipher.PasswordHasher` to share: `Hash`, `Verify`, `NeedsRehash`
  (argon2id, with bcrypt accepted on verify; `ErrPasswordMismatch`). Hash and
  Verify wait for one of `MaxConcurrent` slots (default GOMAXPROCS); when ctx
  ends first they return `ErrPasswordHasherBusy`.
- `observability.Module()` provides the logger (from `react.LoggerConfigToken`)
  and a new `*observability.Service` per consumer. A service without a logger
  returns `observability.ErrNoLogger`; set it once with `SetLogger`. Enrich
  records through the context (`WithTraceId`, `WithCorrelationId`,
  `WithAttribute`), not by formatting identifiers into the message.

## 8. Shutdown and health

- Register resource close work with `lifecycle.AddHook`; work that must finish
  before resources close (draining workers) with `AddPreShutdownHook`. Each
  group runs in reverse registration order, so register a resource after the
  resources it depends on. All hooks together are bounded by
  `application.Options().WithShutdownTimeout` (default 25s). `WithCloseTimeout`
  keeps part of it for the close hooks (zero means a fifth, 5s by default);
  the pre-shutdown hooks get the rest. If they overrun it, the close hooks
  start anyway and get what is left, at least the close timeout. A negative
  close timeout, or one not below the shutdown timeout, fails composition
  with `ErrBootstrap`. `lifecycle.Shutdown()` returns an error
  (`ErrShutdownTimeout`, hook panics).
  The rest server, runtime services and lease registry stop themselves.
- React's infrastructure modules close their own clients and pools: don't close
  a resolved pool, client or connection yourself.
- Infrastructure services implement `react.IHealthChecker` (`Probe(ctx)`).
  Health endpoints probe each non-nil dependency with a bounded context and
  combine failures with `errors.Join`.

## 9. Testing in the consumer

- Unit tests build a small graph with `gioc.ValueProvider` fakes under react's
  tokens, or construct components directly. Leave infrastructure configs nil
  so nothing dials a network.
- Provide small map-backed fakes: a `lease.IStore` under
  `react.LeaseStoreToken` and a `runtime.IConfigurationStore` through
  `runtime.ProvideConfigurationStore`.
- Integration tests against real PostgreSQL, Redis or RabbitMQ are gated by an
  environment variable (for example `<PROJECT>_POSTGRES_TEST_URL`) and skip,
  naming it, when it is absent.

## 10. Checklist

- [ ] Every symbol used exists in the pinned react version (`go doc`).
- [ ] Every module's required tokens are provided (check its `…Injections`).
- [ ] Modules resolved by token are `Global()` or imported where needed, and
      their providers are exported.
- [ ] Nil infrastructure is handled wherever it is resolved.
- [ ] Config file paths resolve as intended (`Source(path, true)` is executable-relative).
- [ ] No credentials, keys or full config values in logs, errors or fixtures.
- [ ] Shutdown hooks are enabled; resources aren't closed twice.
- [ ] `go build ./...`, `go vet ./...` and `go test ./...` pass.
