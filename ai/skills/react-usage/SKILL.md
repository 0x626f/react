---
name: react-usage
description: Use github.com/0x626f/react as a dependency in another Go service. Use when adding react to a project, composing a process from its gioc modules (application shell, config, observability, PostgreSQL, Redis, RabbitMQ, outbox, cipher, leases), writing services or repositories that are injected by its tokens, or debugging a react-based container that fails to build. It covers installation, module composition, configuration, base services, the runtime, optional infrastructure, and what to verify. It does not cover changing react itself; for that, follow the repository's AGENTS.md.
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
- Read the package docs for the parts you use. `outbox` has its own
  `outbox/README.md` with delivery and atomicity rules; read it in full before
  using the outbox.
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
  `ObservabilityServiceToken`, `RuntimeServiceToken`, `RuntimeSettingsToken`,
  `ConfigurationToken`, `RuntimeStoreToken`, `LeaseStoreToken`,
  `LeaseRegistryToken`, `PostgresDataSourceToken`, `PostgresPoolToken`,
  `RedisServiceToken`, `RmqServiceToken`.
- Package tokens live in their package (`reactpostgres.ConfigToken`,
  `reactredis.ConfigToken`, `reactredis.StreamsServiceToken`,
  `reactrmq.ModuleConfigToken`, `reactrmq.ProducerServiceToken`, …).
- Each react constructor exports its injection list
  (`reactredis.ServiceInjections`, `runtime.SettingsInjections`, …). Read it to
  know which tokens a module needs before you add it.
- A module that other modules resolve by token must be `Global()` or be
  imported by the module that needs it, and the provider must be **exported**
  (the last argument of `gioc.ValueProvider`/`gioc.FactoryProvider` is
  `true`). Since gioc v0.4.0 a global module hides its non-exported providers
  from other modules and doesn't pass on its imports. For the full gioc rules,
  read `ai/skills/gioc-usage/SKILL.md` in the gioc module.
- Resolve inside a factory with `gioc.MustResolve[T](token, values)` (or
  `gioc.Resolve` when a missing value is acceptable). Resolve from outside the
  graph with `gioc.Get[T](container, token)`.
- Name the consumer's own tokens as `gioc.Token` constants
  (`const OrdersToken gioc.Token = "Orders"`) and keep them in the consumer's
  `<module>.types.go`.

### Optional infrastructure resolves to nil

PostgreSQL, Redis and RabbitMQ are optional: when their config value is nil,
the service, data source, pool, repositories, streams, lease store, producers
and consumers resolve to **nil** and the application runs without them. Code
that resolves them must handle nil explicitly (skip the feature, or fail the
constructor with a clear error when the feature is required). Never call a
method on a resolved infrastructure value before checking it.

## 4. Two ways to start a process

### a. Full application shell (preferred for services)

`application.Create(application.Module(options), domainModules...)` builds the
shell and the domain once; `Run` starts the registered process services and
blocks until the context ends (`os.Interrupt` and `SIGTERM` by default).

```go
process, err := application.Create(
	application.Module(application.Options{
		Name:       "orders",
		ID:         instanceID,         // react.ApplicationIdToken; enables leases
		StoreToken: SettingsStoreToken, // any runtime.Store; memory without it
		Imports: []*gioc.Module{
			ConfigModule,                 // application.Register, section 5
			observability.Module(),       // logger + per-consumer observability services
			reactpostgres.ForRepositories( // section 7
				reactpostgres.Repository(OrdersRepositoryToken, NewOrdersRepository),
			),
		},
	}),
	DomainModule,
)
if err != nil {
	log.Fatal(err)
}
if err = process.Run(); err != nil {
	log.Fatal(err)
}
```

The domain module is `Global()`, provides `react.ConfigurationToken` (a
`runtime.Configuration`, section 6) and registers its components and process
services from their constructors:

```go
var DomainModule = gioc.NewModule("Orders").Global().Provide(
	gioc.ValueProvider[runtime.Configuration](react.ConfigurationToken, &Settings{}, true),
	gioc.FactoryProvider(OrdersServerToken, gioc.NewFactory(
		gioc.Inject(react.RuntimeServiceToken),
		gioc.Singleton,
		func(values gioc.Injections) (*OrdersServer, error) {
			server := &OrdersServer{}
			services := gioc.MustResolve[*runtime.Service](react.RuntimeServiceToken, values)
			return server, services.RegisterProcess(server) // server.Run(ctx) serves
		},
	), true),
)
```

- `Create` fails when the shell or the domain is missing. A failed
  construction still runs the shutdown hooks.
- `RegisterProcess` must run during construction: after `Run` it is
  `runtime.ErrStarted`.
- `Run` may be called once.

### b. Bare container (tools, tests, small workers)

Add `application.ContextModule` and the modules you need, then wait on the
lifecycle:

```go
container := gioc.NewContainer()
err := container.AddModules(
	gioc.NewModule("Config").Global().Provide(
		gioc.ValueProvider(react.LoggerConfigToken, &observability.LoggerConfig{Level: author.INFO}, true),
	),
	application.ContextModule(application.ContextConfig{
		Interruptions:       []os.Signal{os.Interrupt, syscall.SIGTERM},
		EnableShutDownHooks: true,
	}),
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
```

Without `EnableShutDownHooks`, infrastructure is not closed on shutdown.

## 5. Configuration

`application.Register[T](application.ConfigOptions[T]{…})` returns a global
`Config[<T>]` module that loads `.env`, `.json`, `.yaml`/`.yml` and `.toml`
files in order and provides `*T` under `react.ApplicationConfigToken` (or
`Token`). `Providers` derive each module's own config from it:

```go
type AppConfig struct {
	Log      *observability.LoggerConfig `yaml:"log"`
	Postgres *reactpostgres.Config       `yaml:"postgres"`
	Redis    *reactredis.Config          `yaml:"redis"`
}

func (config *AppConfig) Validate() error { … } // called automatically

var ConfigModule = application.Register(application.ConfigOptions[AppConfig]{
	Entries: []config.ConfigEntry{
		{FilePath: ".env", Relative: true},
		{FilePath: "config.yaml", Relative: true},
	},
	Providers: []application.ConfigProvider[AppConfig]{
		{Token: react.LoggerConfigToken, Provider: func(config *AppConfig) (any, error) { return config.Log, nil }},
		{Token: reactpostgres.ConfigToken, Provider: func(config *AppConfig) (any, error) { return config.Postgres, nil }},
		{Token: reactredis.ConfigToken, Provider: func(config *AppConfig) (any, error) { return config.Redis, nil }},
	},
})
```

- `.env` files load into the process environment first; JSON/YAML/TOML files
  then decode over it, so **files override the environment**. A missing `.env`
  is skipped; a missing config file fails the container.
- `Relative: true` resolves against the directory of the **source file that
  calls `Register`**, not the working directory. Use it for files shipped
  beside the code; use absolute or working-directory paths for deployment
  files.
- Infrastructure configs carry `env` tags (`POSTGRES_URL`, `POSTGRES_HOST`, …,
  `REDIS_URL`, …, `RMQ_URL`, …; see `go doc` of each `Config`), lower-camel
  JSON/YAML/TOML keys, and durations as text (`react.Duration`: `"30s"`).
  Each takes either a `url` or the server fields, and its `Validate()` returns
  a `*react.FieldError` that matches the package sentinel (`errors.Is(err,
  reactpostgres.ErrConfig)`).
- For a fixed value, provide the config directly instead:
  `reactpostgres.ProvideConfig(&reactpostgres.Config{…})`,
  `reactredis.ProvideConfig(…)`, `reactrmq.ProvideModuleConfig(…)`.
- **Loading never leaves a nested config pointer nil**: environment decoding
  allocates every pointer field, so `config.Postgres` is non-nil even when
  nothing configures it, and the module then fails validation. To make
  infrastructure optional, return a typed nil (`(*reactpostgres.Config)(nil)`)
  from the provider when it isn't configured:

  ```go
  {Token: reactpostgres.ConfigToken, Provider: func(config *AppConfig) (any, error) {
  	if config.Postgres.URL == "" && config.Postgres.Host == "" {
  		return (*reactpostgres.Config)(nil), nil // PostgreSQL disabled (section 3)
  	}
  	return config.Postgres, nil
  }},
  ```
- Never log a config value: `URL` and password fields carry credentials, and
  `rmq.ModuleConfig.URI()` includes them.

## 6. Domain settings and components (`application/runtime`)

Managed settings are the editable, persisted part of the domain's
configuration. The type provided under `react.ConfigurationToken` implements
`runtime.Configuration`:

```go
type Settings struct {
	BatchSize int `json:"batchSize"`
}

func (settings *Settings) ServiceConfiguration() any { return settings }
func (settings *Settings) ApplyServiceConfiguration(raw json.RawMessage) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields() // the contract rejects unknown fields
	return decoder.Decode(settings)
}
func (settings *Settings) ValidateUpdate() error {
	if settings.BatchSize <= 0 {
		return fmt.Errorf("orders settings: batchSize must be positive: %w", runtime.ErrConfiguration)
	}
	return nil
}
func (settings *Settings) With(raw json.RawMessage) (runtime.Configuration, error) {
	candidate := *settings // keep dependencies, never mutate the receiver
	return &candidate, candidate.ApplyServiceConfiguration(raw)
}
```

- Read the settings with `runtime.CurrentOf[*Settings](settings)` when a
  component starts, never cache them across restarts.
- Change them with `settings.Update(ctx, mergePatch)`: the patch is validated,
  affected services stop, the document is saved and services start again. A
  rejected change is never saved.
- Persist them with any `runtime.Store` provided under `Options.StoreToken`
  (for example a PostgreSQL repository). Implement `runtime.Initializer` when
  the store may be empty before its first save. Without a store they live in
  memory and reset on restart.
- Optional interfaces add behavior: `ConfigurationPreflight`, `FileSettings`,
  `SettingsSelector`, `ConfigurationBinder`, `ConfigurationRestorer`. Check
  `go doc` before implementing one.

`*runtime.Service` (`react.RuntimeServiceToken`) runs the domain's work. Register
during construction; components start in registration order and stop in
reverse, so register a component after the components it depends on:

- `runtime.Add(services, component)`: a `runtime.Component[C]` (`Start`, `Stop`,
  `Update(*C)`).
- `services.Go(run)`: work from Start until Stop; an error fails the services.
- `services.Every(interval, run)`: periodic work; its failures are its own.
- `services.OnStart(start)`, `services.Hook(start, stop)`: preparation and
  start/stop pairs.
- `services.RegisterProcess(process)`: a `runtime.ProcessService` (`Run(ctx)`)
  started by `Application.Run`, for example an HTTP server.
- `services.Status()` reports `Stopped`/`Running`/`Failed` for health
  endpoints; map errors to public codes with `Options.ErrorCodes`.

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
var PostgresModule = reactpostgres.ForRepositories(
	reactpostgres.Repository(OrdersRepositoryToken, NewOrdersRepository), // func(*pgxext.DataSource) *OrdersRepository
	reactpostgres.WithRepository(AuditRepositoryToken, NewAuditRepository,
		reactpostgres.DataSourceToken, react.LoggerToken), // func(gioc.Injections) (T, error)
)
```

- Needs `reactpostgres.ConfigToken`, `react.LoggerToken`, the application
  context and lifecycle. It opens and pings the pool within `connectTimeout`
  and closes it on shutdown.
- Repositories take `*pgxext.DataSource` (a `react.IHealthChecker`); the raw
  `*pgxpool.Pool` is under `react.PostgresPoolToken`. Use `pgxext` for queries
  and transactions; check its `go doc` for the pinned version.
- Without a config, repositories are nil (section 3).

### Redis

- `reactredis.Module()` provides `*reactredis.Service` (`ServiceToken`) from
  `reactredis.ConfigToken`.
- `reactredis.ForFeature(reactredis.Streams, reactredis.Leases)` adds features.
  Streams also needs `reactredis.ProvideStreamsConfig(&config)` (start from
  `reactredis.DefaultStreamsConfig()`).
- Streams consumers acknowledge each message with `streams.Ack` after the work
  succeeds; skip `Ack` to retry. Requesting more consumers than the remaining
  `WorkerCount` returns `ErrStreamsWorkerCapacity`. Cancel the `Consume`
  context to release its workers.

### RabbitMQ

- `reactrmq.Module()` provides `*reactrmq.Service`, the consumer service and
  producers from `reactrmq.ModuleConfigToken`.
- Declare topology with `reactrmq.NewExchange`, `NewQueue`, `Bind` and
  `service.CreateQueues`. `queue.WithDeadLetterQueue()` adds `<queue>.dlq`.
- Use `producer.ProduceConfirmed(ctx, publication)` when a publication must
  not be lost; handle `reactrmq.ErrUnroutable` and `reactrmq.ErrNacked` with
  `errors.Is`.

### Transactional outbox

Select one adapter: `outbox.ForFeature(outbox.Postgres, outbox.DefaultConfig())`
with `outbox.ProvidePostgresConfig` and React's PostgreSQL module, or
`outbox.Redis` with `outbox.ProvideRedisConfig` and React's Redis module.
Resolve `*outbox.Service`, then `Register` each sink and its destinations.
`outbox/rmq` provides a RabbitMQ sink. Delivery is at least once: consumers
must deduplicate by record ID. For PostgreSQL, append in the domain's
transaction with `postgresStore.Bind(tx)`, and run the store's migrations at
deployment before processing starts. Read `outbox/README.md` before using it.

### Leases, cipher, observability

- `lease.Module(lease.Config[S]{Key: …})` gives a `*lease.Registry[S]`
  (`react.LeaseRegistryToken`) over `react.LeaseStoreToken`
  (`reactredis.ForFeature(reactredis.Leases)` across instances,
  `lease.MemoryStore` for one). Without `Options.ID` the registry is nil and
  guards nothing.
- `cipher.Module()` resolves a new, unconfigured `*cipher.CipherService` per
  consumer: call `SetAlgorithm(ctx, cipher.AES256GCM)` and `SetKey(ctx, key)`
  (32 bytes) before `Encrypt`/`Decrypt`. Keys come from a secret source, never
  from config files, fixtures or logs.
- `observability.Module()` provides the logger (from `react.LoggerConfigToken`)
  and a new `*observability.Service` per consumer. A service without a logger
  returns `observability.ErrNoLogger`; set it once with `SetLogger`. Enrich
  records through the context (`WithTraceId`, `WithCorrelationId`,
  `WithAttribute`), not by formatting identifiers into the message.

## 8. Shutdown and health

- Register resource close work with `lifecycle.AddHook`; work that must finish
  before resources close (draining workers) with `AddPreShutdownHook`.
- React's infrastructure modules close their own clients and pools: don't close
  a resolved pool, client or connection yourself.
- Infrastructure services implement `react.IHealthChecker` (`Probe(ctx)`).
  Health endpoints probe each non-nil dependency with a bounded context and
  combine failures with `errors.Join`.

## 9. Testing in the consumer

- Unit tests build a small graph with `gioc.ValueProvider` fakes under react's
  tokens, or construct components directly. Leave infrastructure configs nil
  so nothing dials a network.
- `runtime.MemoryStore` and `lease.MemoryStore` replace persistent stores.
- Integration tests against real PostgreSQL, Redis or RabbitMQ are gated by an
  environment variable (for example `<PROJECT>_POSTGRES_TEST_URL`) and skip,
  naming it, when it is absent.

## 10. Checklist

- [ ] Every symbol used exists in the pinned react version (`go doc`).
- [ ] Every module's required tokens are provided (check its `…Injections`).
- [ ] Modules resolved by token are `Global()` or imported where needed, and
      their providers are exported.
- [ ] Nil infrastructure is handled wherever it is resolved.
- [ ] Config file paths resolve as intended (`Relative` is source-relative).
- [ ] No credentials, keys or full config values in logs, errors or fixtures.
- [ ] Shutdown hooks are enabled; resources aren't closed twice.
- [ ] `go build ./...`, `go vet ./...` and `go test ./...` pass.
