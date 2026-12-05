---
name: react-usage
description: The guideline for consuming github.com/0x626f/react from another Go project, the entry point to its feature skills, and the design rules for any package's Register function and RegisterOptions. Use when a project imports or will import react, when choosing which react package solves a need, when composing gioc modules from react's Register functions, Options() builders and typed provider helpers, when writing or reviewing a Register, RegisterOptions, Options() or With methods, or a package Configuration and Config() (in react or in a consumer's feature package), when deciding whether a value is an option or configuration, when naming the project's own tokens, modules, constructors and files, or when a react-based container fails to build. Triggers: react, 0x626f/react, gioc module, token, Register, RegisterOptions, Options(), With builder, Configuration, Config(), ConfigToken, ProvideConfig, deployment values, timeout, instance ID, functional options, module name, typed provider helper, Import, Resolve helper, composition error, which react package, consumer conventions. Other changes to react itself follow AGENTS.md and go-style; the feature skills (react-bootstrap, react-services, react-rest, react-outbox-inbox, react-rmq, react-postgres, react-redis, react-cipher) cover each area in depth.
---

# Using react in another project

`github.com/0x626f/react` is a set of composable application modules built on
the `github.com/0x626f/gioc` dependency-injection container. A consumer
service is **one gioc graph**: react's modules provide infrastructure under
shared tokens, and the service's own feature modules resolve those tokens.

This skill is the guideline every consumer change follows: how to read react,
which package to use when, how to call its registrations, and how to name and
lay out the project's own code. The feature skills build on it; read this one
in full first. Section 6, how to write a `Register` and its options, also
binds changes to react itself.

## 1. Navigate react from the dependency

React's `AGENTS.md` sends agents here. In a consumer project, react lives in
the module cache:

```sh
REACT=$(go list -m -f '{{.Dir}}' github.com/0x626f/react)   # the pinned version
ls "$REACT"/ai/skills                                        # this skill and the feature skills
go doc -short github.com/0x626f/react/<package>              # the exported surface
go doc github.com/0x626f/react/<package> <Symbol>            # one symbol, with its contract
```

Read in this order, and stop when the task is covered:

1. this skill;
2. the feature skill whose keywords match the task
   ([catalog](../README.md));
3. the package's `README.md` (`$REACT/<package>/README.md`) for the full
   reference: every field, default and error;
4. `go doc` for each symbol you use. **The code of the pinned version wins**
   over every document, including this one.

`outbox/README.md` and `inbox/README.md` carry delivery and atomicity rules
that are part of the contract: read them in full before using either package.
For gioc itself (providers, scopes, visibility, its errors) read
`ai/skills/gioc-usage/SKILL.md` in the gioc module
(`go list -m -f '{{.Dir}}' github.com/0x626f/gioc`).

The consumer's own code follows the [go-style](../go-style/SKILL.md) skill
too: it is the style react's examples are written in, and section 7 below
applies it to a consumer project.

## 2. Installation

```sh
go get github.com/0x626f/react@<version>   # a tag
go mod tidy
```

- Match the consumer's `go` directive to react's (`go 1.26` or later).
- Don't pin a `gioc` version different from the one react requires; let
  `go mod tidy` choose it.
- Import only the packages you use. Alias the infrastructure packages, whose
  names collide with their drivers, and keep the alias the same everywhere:

```go
import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/application/runtime"
	"github.com/0x626f/react/observability"
	reactpostgres "github.com/0x626f/react/postgres"
	reactredis "github.com/0x626f/react/redis"
	reactrmq "github.com/0x626f/react/rmq"
	"github.com/0x626f/react/rest"
)
```

## 3. Which package, when

| Need | Package | Entry point | Skill |
| --- | --- | --- | --- |
| A process: name, instance ID, signals, lifetime context, shutdown hooks | `application` | `application.Register(application.Options()…)`, `application.Setup(root)` | react-bootstrap |
| Typed configuration from env, dotenv, JSON, YAML, TOML | `application/config` | `config.Register(config.Options[T]()…)` | react-bootstrap |
| The logger and per-service structured logging | `observability` | `observability.Register()` + `observability.ProvideConfig` | react-bootstrap |
| A service with the app's context, logger and its own config | `application` | embed `application.BaseService` / `BaseConfigurableService[T]` | react-services |
| Services started in dependency order, with configuration editable at run time | `application/runtime` | `runtime.Register(nil)` + `runtime.ProvideConfigurationStore(store)` | react-services |
| One instance at a time owns a resource (partition, job, leader) | `application/lease` | `lease.Register(lease.Options[S]()…)` + your `lease.IStore` | react-services |
| An HTTP API | `rest` | `rest.Register(rest.Options()…)`, one per container | react-rest |
| Publish an event in the same transaction as a business write | `outbox` | `outbox.Register[Tx]()` + your `IStore[Tx]` and `ISink` | react-outbox-inbox |
| Apply a received message at most once | `inbox` | `inbox.Register[Tx]()` + your `IStore[Tx]` | react-outbox-inbox |
| RabbitMQ consumers and producers | `rmq` | `reactrmq.Register(reactrmq.Options()…)`, one per container | react-rmq |
| PostgreSQL pool, data source and repositories | `postgres` | `reactpostgres.Register(reactpostgres.Options()…)` | react-postgres |
| Redis key-value helpers, Redis Streams | `redis` | `reactredis.Register(nil)` or `Options().WithStreams(true)` | react-redis |
| Encryption, hashing, HMAC, signatures, password hashing | `cipher` | `cipher.Register()` | react-cipher |

Use a react package instead of a hand-rolled equivalent whenever the table has
one: its shutdown ordering, nil-infrastructure behavior and composition
checks are what the other packages rely on. Don't add a second HTTP server,
broker connection, pool or signal handler beside react's.

## 4. The composition model

Everything crosses module boundaries through **tokens** (`gioc.Token`, a
string).

- **Shared tokens** live in package `react` (`react.artifacts.go`):
  `ApplicationNameToken`, `ApplicationIdToken`, `ApplicationTagToken`,
  `ApplicationContextToken`, `ApplicationLifecycleToken`,
  `ApplicationConfigToken`, `LoggerToken`,
  `ObservabilityServiceToken`, `LeaseStoreToken`, `LeaseOptionsToken`,
  `LeaseRegistryToken`, `PostgresDataSourceToken`, `PostgresPoolToken`,
  `RedisServiceToken`, `RmqServiceToken`.
- **Package tokens** live in their package: `application.ConfigToken`,
  `runtime.ConfigToken`, `lease.ConfigToken`, `observability.ConfigToken`,
  `reactpostgres.ConfigToken`,
  `reactredis.ConfigToken`, `reactredis.StreamsServiceToken`,
  `reactrmq.ModuleConfigToken`, `reactrmq.ServiceToken`,
  `runtime.ConfigurationServiceToken`, `rest.ConfigToken`, `rest.ServerToken`,
  `outbox.StoreToken`, `outbox.SinkToken`, `outbox.ConfigToken`,
  `outbox.ServiceToken`, `inbox.StoreToken`, `inbox.ConfigToken`,
  `inbox.ServiceToken`, `cipher.ServiceToken`.
- **Injection lists**: each react constructor exports the tokens it needs
  (`reactredis.ServiceInjections`, `lease.RegistryInjections`,
  `outbox.ServiceInjections`, `rest.ServerInjections`, …). Read the list of a
  module before adding it, and provide every token on it.
- **Visibility**: a module that other modules resolve by token is `Global()`
  or imported by the module that needs it, and its provider is **exported**
  (the last argument of `gioc.ValueProvider`/`gioc.FactoryProvider` is
  `true`). Since gioc v0.4.0 a global module hides its non-exported providers
  and does not pass on its imports, and imports are not transitive.
- **Build each module once.** Two calls of one `Register` make two modules of
  the same name and fail composition with `gioc.ErrDuplicateModule`; keep the
  `*gioc.Module` in a variable and import that value wherever it is needed.
- **Resolving inside a constructor**: prefer the package's typed helper, which
  wraps `gioc.MustResolve` and panics when the token is not provided:
  - `application`: `ResolveName`, `ResolveId`, `ResolveTag`,
    `ResolveContext`, `ResolveLifecycle`;
  - `application/config`: `ResolveConfig[T]` (default token only; a
    `WithToken` or projection token resolves with `gioc.MustResolve`);
  - `application/runtime`: `ResolveConfigurationService`;
  - `application/lease`: `ResolveRegistry[S]`, `ResolveStore`;
  - `observability`: `ResolveService`, `ResolveLogger`;
  - `postgres`: `ResolveDataSource`, `ResolvePool`;
  - `redis`: `ResolveService`, `ResolveStreamsService`;
  - `rmq`: `ResolveService`;
  - `rest`: `ResolveServer`;
  - `outbox`, `inbox`: `ResolveService[Tx]`;
  - `cipher`: `ResolveService`.

  Resolve anything else with `gioc.MustResolve[T](token, values)` (or
  `gioc.Resolve` when a missing value is acceptable), and from outside the
  graph with `gioc.Get[T](container, token)`.

## 5. Registrations, options and builders

Every react package that takes configuration has **one** entry point,
`<package>.Register(options)`, and builds its options with
`<package>.Options()` and `With…` methods. Generic packages carry the type
parameter on both (`config.Options[T]()`, `lease.Options[S]()`).

```go
module := application.Register(application.Options().WithContext(ctx).WithShutdownHooks(true))
```

- **Options are wiring; deployment values are configuration.** A
  `Register` option is what shapes the graph: a name, a token, a
  constructor, a registration, a switch that changes which providers exist.
  Strings, numbers and durations a deployment tunes (application name,
  instance ID, tag, timeouts, intervals, sizes) are the package's
  `Configuration`, which the module resolves from the package's fixed
  `ConfigToken` when the container builds it, after `config.Register` has
  loaded the files and the environment, so YAML and env values take effect.
  Give it as a section of your configuration type and project it with
  `config.Provider` under that token:

  ```go
  type AppConfig struct {
      Application application.Configuration `yaml:"application"`
      Runtime     runtime.Configuration     `yaml:"runtime"`
      Lease       lease.Configuration       `yaml:"lease"`
  }
  config.Provider(application.ConfigToken, func(loaded *AppConfig) (any, error) { return &loaded.Application, nil })
  ```

  The token is required: a module whose `ConfigToken` nothing provides fails
  composition with `gioc.ErrMissingDependency`, and a nil configuration fails
  it with the package sentinel. In code (tests, a command) start from the
  defaults of `<package>.Config()`, override them with the `With` methods and
  provide the result with `<package>.ProvideConfig` from a global module:
  `application.ProvideConfig(application.Config().WithName("orders").WithTag("document"))`,
  `runtime.ProvideConfig(runtime.Config().WithStopDuration(10 * time.Second))`,
  `lease.ProvideConfig(lease.Config().WithTTL(5 * time.Minute))`.
  `application`, `runtime`, `lease` and `observability` follow this rule; the
  infrastructure packages (`postgres`, `redis`, `rmq`, `rest`, `outbox`,
  `inbox`) already read their values from a config token, through their own
  `Config` types.
- **Builders, never literals.** Options have private fields: never write a
  struct literal or a functional option. Each `With…` returns the same
  pointer for chaining.
- **Scalar builders replace** (`WithContext`, `WithToken`, `WithPrefix`);
  **list builders append** in call order (`WithSources`, `WithProviders`,
  `WithConsumers`, `WithProducers`, `WithRepositories`, `WithControllers`,
  `WithHandlers`); **a boolean takes its value** (`WithShutdownHooks(false)`,
  `WithStreams(true)`).
- **Nil is the default.** `Register(nil)` is `Register(Options())`.
  `Register` reads the options when called; changing them afterwards has no
  effect, so build them in one chain.
- **No options, no argument.** `outbox.Register[Tx]()`, `inbox.Register[Tx]()`,
  `cipher.Register()` and `observability.Register()` take none.
- **Dependencies arrive through `Import` on the result**, never through
  options: `reactrmq.Register(opts).Import(settingsModule)`,
  `rest.Register(opts).Import(ordersModule)`.
- **Registrations of one kind use typed helpers** that return opaque values;
  pass them to the matching `With…`:

  | Helper | Builder |
  | --- | --- |
  | `config.Source(path, relative)`, `config.Provider(token, project)` | `WithSources`, `WithProviders` |
  | `reactpostgres.Repository(token, constructor)`, `reactpostgres.WithRepository(token, factory, injections...)` | `WithRepositories` |
  | `reactrmq.Consumer`, `reactrmq.ConsumerSource` | `WithConsumers` |
  | `reactrmq.Producer`, `reactrmq.ProducerSource` | `WithProducers` |
  | `rest.Controller`, `rest.Middleware`, `rest.Guard`, `rest.Interceptor` | `WithControllers`, `WithMiddlewares`, `WithGuards`, `WithInterceptors` |
  | `rest.AccessLog`, `rest.RequestId`, `rest.CORS`, `rest.Helmet`, `rest.NewHandler` | `WithHandlers` |

  Each takes `(token, injections, constructor)` where it builds a value; the
  constructor is a `gioc.Constructor[T]`, `func(gioc.Injections) (T, error)`.
- **Ports are provided with `Provide*` helpers** from a global module:
  `application.ProvideConfig`, `runtime.ProvideConfig`, `lease.ProvideConfig`,
  `observability.ProvideConfig`,
  `runtime.ProvideConfigurationStore`, `outbox.ProvideStore[Tx]`,
  `outbox.ProvideSink`, `outbox.ProvideConfig`, `inbox.ProvideStore[Tx]`,
  `inbox.ProvideConfig`, `reactpostgres.ProvideConfig`,
  `reactredis.ProvideConfig`, `reactredis.ProvideStreamsConfig`,
  `reactrmq.ProvideModuleConfig`, `rest.ProvideConfig`. Values loaded from
  configuration are projected with `config.Provider(<token>, …)` instead.
- **Invalid input fails composition, never panics.** A missing name, a
  negative duration, an empty or duplicate token or a nil constructor makes
  `application.Setup` (or `container.Run`) return an error wrapping the
  package sentinel. Check it with `errors.Is`:

  | Package | Composition sentinels |
  | --- | --- |
  | `application` | `ErrBootstrap` |
  | `application/config` | `ErrProvider`, `ErrDuplicate`, `ErrType`, `ErrFormat`, `ErrDecode` |
  | `application/runtime` | `ErrInvalid`, `ErrCycle` |
  | `application/lease` | `ErrInvalid` |
  | `postgres` | `ErrConfig`, `ErrInvalid` |
  | `redis` | `ErrConfig` |
  | `rmq` | `ErrConfig`, `ErrEndpoint` |
  | `rest` | `ErrRegistration`, `ErrRoute`, `ErrConfig`, `ErrServer` |
  | `outbox`, `inbox` | `ErrInvalid` |

  A second registration of a one-per-container module (`rest`, `rmq`,
  `outbox`, `inbox`) fails as a duplicate module (`gioc.ErrDuplicateModule`).

## 6. Writing a `Register`

Section 5 is the caller's side of the contract; this is the author's. React
holds every package that builds a gioc module to it, and a consumer's feature
package that takes options follows it too. The reference implementations are
react's `application`, `application/runtime` and `application/config`
(`application/application.options.go`, `application.module.go`).

### The entry point

```go
// Register builds <what the module provides>. Nil options are the defaults of
// Options().
func Register(options *RegisterOptions) *gioc.Module
```

- **Exactly one function returns the package's module.** No `Module()` beside
  `Register`, no second constructor that builds the same providers.
- **Nothing to configure, no options:** `Register()` takes no arguments
  (`outbox.Register[Tx]()`, `cipher.Register()`). Don't add an empty
  `RegisterOptions` as a placeholder; add the type, `Options()` and the `With`
  methods together with the first real option.
- `options` is a pointer, and nil means `Options()`: start with
  `if options == nil { options = Options() }`.
- The builder is named exactly `Options`, so the type is `RegisterOptions`
  (Go forbids a function and a type with one name). A package with other
  option types names them `<Thing>Options`; the builder is still `Options()`.
- `Register` returns `*gioc.Module` only: failures surface at composition,
  never as a second return value or a panic.
- `Register` reads the options when it is called, into locals or providers,
  and keeps no reference to them.
- A generic package carries the type parameter on both: `Register[T](options
  *RegisterOptions[T])`, `Options[T]()`.
- Keep an unexported `register(options, dependencies…)` when tests must
  substitute a collaborator (a fake broker or store); `Register` calls it
  with the real one.

### The options type

```go
// RegisterOptions describe the module Register builds: its wiring. Create
// them with Options and configure them with the With methods; each returns
// the options for chaining.
type RegisterOptions struct {
	token    gioc.Token
	disabled bool
	sources  []Source
}

// Options returns empty RegisterOptions. Defaults: <every default, stated here>.
func Options() *RegisterOptions { return &RegisterOptions{} }

// WithToken names <the provided value>, replacing any set before; default <…>.
func (options *RegisterOptions) WithToken(token gioc.Token) *RegisterOptions {
	options.token = token
	return options
}
```

- **Private fields only**: an exported field cannot be validated, renamed or
  given a default later without a breaking change.
- `Options()` takes no arguments, cannot fail, and **documents every
  default**. A required value is set with a `With` method and checked in
  `Register`.
- **The zero value is the default.** A flag whose default is `true` is stored
  inverted (`noShutdownHooks`, set by `WithShutdownHooks(enabled bool)`), so
  `&RegisterOptions{}` and `Options()` agree.
- Builders are `With<Property>`, with a pointer receiver named `options`;
  they mutate and return the options. A boolean takes its value
  (`WithFileOnly(fileOnly bool)`), never a `WithX()`/`WithoutX()` pair. Each
  doc states the property, its unit and its default.
- **Scalars replace** ("replacing any set before"); **lists append** in call
  order ("appends"). Clone a slice or map the builder keeps
  (`slices.Clone`, `maps.Clone`).
- **Never:** an exported options struct with fields, functional options
  (`func(*RegisterOptions)`), options passed by value, required arguments on
  `Options()`, an `Imports`/`Modules`/`Dependencies` option, or a deployment
  value (an ID, tag, timeout, interval, size or address) as an option: that
  belongs to the `Configuration` below.

### The configuration type

Options are read when `Register` is called, while the module tree is
composed and before any file or variable is loaded. A value a deployment
tunes must reach the module later, when the container builds it, so it lives
in the package's configuration, never in `RegisterOptions`:

```go
// <module>.config.go

// DefaultTimeout bounds <…> when Configuration.Timeout is zero.
const DefaultTimeout = 5 * time.Second

// Configuration is <what it configures>: the values a deployment tunes.
// Provide it under ConfigToken: load it with application/config, as a field
// of the application's configuration projected with config.Provider, or
// build it with Config and the With methods and provide it with
// ProvideConfig. It implements config.IConfig.
type Configuration struct {
	// Timeout bounds <…>; DefaultTimeout when zero.
	Timeout react.Duration `env:"<PACKAGE>_TIMEOUT" json:"timeout,omitempty" yaml:"timeout,omitempty" toml:"timeout,omitempty"`
}

// Config returns the default Configuration: <every default>. Override a
// value with the With methods.
func Config() *Configuration { return &Configuration{Timeout: react.Duration(DefaultTimeout)} }

// WithTimeout sets <property>, replacing any set before.
func (config *Configuration) WithTimeout(timeout time.Duration) *Configuration {
	config.Timeout = react.Duration(timeout)
	return config
}

// <module>.types.go (or <module>.tokens.go)

// ConfigToken resolves the module's *Configuration. The application provides
// it; Register fails composition without it.
const ConfigToken gioc.Token = "<Package>Configuration"

// ProvideConfig provides config under ConfigToken, exported.
func ProvideConfig(config *Configuration) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}
```

- The type is `Configuration` and its constructor `Config()`, as
  `RegisterOptions` and `Options()` (Go forbids a function and a type with
  one name). It lives in `<module>.config.go` with its `Default…`
  constants.
- **Exported, tagged fields**, unlike options: `config.Register` decodes them
  from env, dotenv, JSON, YAML and TOML. Each field has an `env` name
  prefixed with the package (`APPLICATION_ID`, `LEASE_TTL`) and lower-camel
  `json`/`yaml`/`toml` keys; durations are `react.Duration`.
- `Config()` returns a new value filled with the defaults. **A zero field
  means its default too**, so a section left out of a file, `Config()` and
  `&Configuration{}` configure the module alike; a default derived from
  another field (a fraction of a timeout) stays zero in `Config()` and is
  computed by an unexported accessor (`closeTimeout()`).
- `With<Field>` builders on `*Configuration`, receiver `config`, replace and
  return the same pointer, so `application.Config().WithTag("document")`
  chains. They never validate.
- `Validate() error` (`config.IConfig`) reports every invalid field as a
  `*react.FieldError` wrapping the package sentinel, joined in field order,
  and rejects a nil `*Configuration`. A required value (the application
  name) has no default and is checked here.
- **The config token is fixed**: an exported `ConfigToken` constant whose
  string value is `<Package>Configuration`, provided by the application with
  `ProvideConfig` or a `config.Provider` projection. There is no option to
  rename it, and no fallback when it is missing: the module's factories list
  it in their injections (and in an exported injection list such as
  `RegistryInjections`), so a missing token fails composition with
  `gioc.ErrMissingDependency`. The factory resolves the `*Configuration`,
  validates it and applies the defaults **inside the provider**, so a nil or
  invalid value fails composition with the package sentinel.
- Identity tokens a module provides from its configuration (the application
  ID and tag) are always provided, from the configuration or generated.

### Composition

- Dependencies arrive through `Import` on the returned module, never through
  options. Say in the `Register` doc which modules the constructors resolve
  from, so the caller knows where `Import` goes.
- A module others inject from is **global** or exports its providers; a group
  of endpoints is **non-global**. State which in the `Register` doc, with what
  is exported and what stays private.
- Several registrations that share one expensive resource (a connection)
  import one package-level global module (`sync.OnceValue`), instead of an
  options flag.

### Validation and failure

- Options and builders never validate or return errors.
- `Register` (or the providers it builds) validates and **fails
  composition**: it returns a module whose one provider returns an error
  wrapping the package sentinel (`ErrInvalid`, `ErrBootstrap`, declared in
  `<package>.errors.go`), with every problem collected by `errors.Join`.
- Never panic, never log and continue, never fall back silently for a value
  the caller set: a negative duration, an empty or duplicate token or a nil
  constructor is an error naming what is wrong.
- Defaults come only from the documented zero state, applied in `Register`
  (`cmp.Or(options.token, DefaultToken)`), never in the builders.

### Module identity

- The module's name is `<Subject>Module` (`"RedisModule"`,
  `"OrdersModule"`); a name derived from an option keeps the suffix before
  the bracket (`"RuntimeModule[" + token + "]"`). This covers every
  `gioc.NewModule` call, private helpers and example fixtures included.
- The name is the literal in the `gioc.NewModule` call inside `Register`:
  **never a variable, constant or exported token**. When the package allows
  one registration per container, the `Register` doc says a second one fails
  as a duplicate module.
- Tokens of provided values are exported constants in `<package>.types.go`
  (or `<package>.tokens.go`), named `…Token`. Providers other modules inject
  are exported; everything else stays private.

### Typed provider helpers

When options accept registrations, each kind gets a builder function that
returns an opaque value:

```go
type ConsumerProvider struct{ registration } // unexported fields only

func Consumer(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IConsumer]) *ConsumerProvider
```

- The helper captures its own error (an empty token, a nil constructor) in
  the value; `Register` reports it with the others. It never panics and never
  returns an error.
- A nil helper value is one more composition error, not a crash: give the
  type a nil-safe accessor.

### Tests

In `<package>.config_test.go`: `Config()` returns every documented default
and a new value per call; each `With` replaces and returns the same pointer;
`Validate` rejects each invalid field and nil with the sentinel and accepts
`Config()` (with its required values set); the module takes its values from
`ConfigToken`, including ones loaded by `config.Register` from a file or the
environment, and fails composition without the token or with nil.

In `<package>.options_test.go` and the test file of `Register`:

- each `With` returns the same pointer and replaces or appends as documented;
- `Register(nil)` composes like `Register(Options())`;
- changing the options after `Register` leaves the module unchanged;
- a table of invalid inputs, each failing composition with the package
  sentinel and none panicking;
- `Options()` produces every documented default.

Make each test fail without the change before trusting it.

### Checklist for a `Register`

- [ ] One exported `Register(*RegisterOptions)` (or `Register()` with nothing
      to configure) returns the module, named `<Subject>Module` as a literal.
- [ ] `RegisterOptions` has private fields; `Options()` and `With…` return
      `*RegisterOptions`; defaults are the zero value and listed on `Options()`.
- [ ] Nil options work, and `Register` keeps no reference to the options.
- [ ] No modules, imports or exported fields in options; callers use `Import`.
- [ ] No deployment value in options: names, IDs, tags, timeouts, intervals
      and sizes are `Configuration` fields with `Config()` defaults and `With`
      builders, resolved in the provider from the fixed, required
      `ConfigToken`, with a `ProvideConfig` helper.
- [ ] Scalars replace and lists append, and the docs say which.
- [ ] Invalid input fails composition with the package sentinel; nothing panics.
- [ ] Tests cover builders, nil options, aliasing, the failure table and defaults.

## 7. Conventions for the consumer's own code

The consumer mirrors react's style, so react's examples, errors and skills
read the same way as the project's code.

### Feature packages and files

One package per feature (`orders`, `billing`), named by the domain noun.
Files are lowercase, dot-qualified, named by role (go-style section 2):

```text
orders/
├── orders.types.go           tokens, interfaces, constants
├── orders.errors.go          sentinel errors (ErrNotFound …)
├── orders.config.go          the feature's config type and Validate
├── orders.module.go          Register: the feature's gioc module
├── orders.service.go         the domain service
├── orders.repository.go      persistence
├── orders.controller.go      REST controller and its enhancers
├── orders.consumer.go        rmq consumers; orders.producer.go for producers
├── orders.outbox.go          outbox store and sink; orders.inbox.go for the inbox store
└── orders.service_test.go    tests mirror production files
```

The process itself lives in `cmd/<name>/main.go` with the root module in
`app/app.module.go` (or beside `main.go` for a single binary); see
react-bootstrap.

### Names

- **Tokens** are `gioc.Token` constants in `<feature>.types.go`. The Go name
  never repeats the package (`orders.ServiceToken`, not
  `orders.OrdersServiceToken`); the **string value is prefixed**, because the
  container's namespace is global: `ServiceToken gioc.Token = "OrdersService"`.
- **Injection lists** are exported next to their constructor:
  `var ServiceInjections = gioc.Inject(RepositoryToken, react.LoggerToken)`.
- **Constructors** are `New<Type>(values gioc.Injections) (<T>, error)`.
  They start with `values.Require(<Type>Injections...)`, resolve every
  dependency once into private fields, and return a ready value.
- **Interfaces** start with `I` and the role (`IRepository`, `IPublisher`),
  and are declared where a real consumer needs them.
- **Module names** are `<Subject>Module` (`"OrdersModule"`), written as the
  literal in the `gioc.NewModule` call, never kept in a variable or exported.
- **The feature's entry point is `Register`**, as in react: `Register()` when
  it has nothing to configure, `Register(options)` with an `Options()` builder
  (section 6) when it does. Unexported helpers build sub-modules
  (`storageModule()`). Some package READMEs name short example modules
  `Module()`; a project uses `Register`.
- **Sentinel errors** are `ErrName` with a package-prefixed message
  (`errors.New("orders: not found")`) in `<feature>.errors.go`; wrap with
  `%w`; callers use `errors.Is`.
- **Receivers** are descriptive (`service`, `repository`, `controller`),
  never one letter. Context comes first.

### A feature package

```go
// orders.types.go
const (
	ServiceToken    gioc.Token = "OrdersService"
	RepositoryToken gioc.Token = "OrdersRepository"
)

// orders.service.go
type Service struct {
	repository *Repository
	logger     react.ILogger
}

var ServiceInjections = gioc.Inject(RepositoryToken, react.LoggerToken)

func NewService(values gioc.Injections) (*Service, error) {
	values.Require(ServiceInjections...)
	repository := gioc.MustResolve[*Repository](RepositoryToken, values)
	if repository == nil {
		return nil, errors.New("orders: PostgreSQL is required") // optional infrastructure, section 8
	}
	return &Service{repository: repository, logger: observability.ResolveLogger(values)}, nil
}

// orders.module.go

// Register builds the orders module. It exports ServiceToken; the repository
// comes from the application's PostgreSQL registration.
func Register() *gioc.Module {
	return gioc.NewModule("OrdersModule").Provide(
		gioc.FactoryProvider(ServiceToken, gioc.NewFactory(ServiceInjections, gioc.Singleton, NewService), true),
	)
}
```

The application root imports it and gives react's typed registrations the
feature's helpers (`reactpostgres.Repository(orders.RepositoryToken,
orders.NewRepository)`, `rest.Controller(orders.ControllerToken, …)`): the
feature package exports what it registers, the root composes it once.

## 8. Optional infrastructure resolves to nil

PostgreSQL, Redis and RabbitMQ are optional: when their config value is nil,
their service, data source, pool, repositories, streams, producers and
consumers resolve to **nil** and the application runs without them. Code that
resolves them handles nil explicitly: skip the feature, or fail the
constructor with a clear error when the feature is required. Never call a
method on a resolved infrastructure value before checking it
(`react.IsNil(value)` also catches a typed nil inside an interface).

## 9. Shutdown and health

- `application.Setup(root).Run()` waits for a signal, then runs the
  pre-shutdown hooks (drains: the REST server, runtime services, rmq
  endpoints, outbox, inbox) and then the close hooks (pools, clients,
  connections). React's modules register their own hooks: don't close a
  resolved pool, client or connection yourself, and add no hook for the
  outbox, inbox, runtime services or REST server.
- Your own close work goes in `lifecycle.AddHook`; your own drain work in
  `AddPreShutdownHook` (react-services).
- Infrastructure values implement `react.IHealthChecker` (`Probe(ctx)`).
  Probe each non-nil dependency with a bounded context and combine failures
  with `errors.Join`.

## 10. Testing in the consumer

- Unit tests build a small graph with `gioc.ValueProvider` fakes under react's
  tokens, or call constructors directly. Leave infrastructure configs nil so
  nothing dials a network.
- Provide small map-backed fakes for the ports react does not ship: a
  `runtime.IConfigurationStore`, a `lease.IStore`, outbox and inbox stores.
- Integration tests against real PostgreSQL, Redis or RabbitMQ are gated by an
  environment variable (`<PROJECT>_POSTGRES_TEST_URL`) and skip, naming it,
  when it is absent.
- Use the standard `testing` package, `t.Context()` and `errors.Is`
  (go-style section 8).

## 11. Checklist

- [ ] Every react symbol used exists in the pinned version (`go doc`).
- [ ] The matching feature skill and package README were read.
- [ ] Every module's injection list is provided; modules resolved by token
      are `Global()` or imported, and their providers exported.
- [ ] Options are built with `Options()` and `With…`; dependencies come
      through `Import`; nothing writes an options literal.
- [ ] Name, instance ID, tag, timeouts and durations come from configuration
      sections projected under each package's `ConfigToken` (or
      `<package>.ProvideConfig(<package>.Config().With…)` in code), never
      from `Register` options.
- [ ] One `rest`, `rmq`, `outbox` and `inbox` registration per container.
- [ ] Tokens, constructors, injection lists, modules and files follow
      section 7; a feature package with options passes the section 6
      checklist.
- [ ] Nil infrastructure is handled wherever it is resolved.
- [ ] No credentials, keys or full config values in logs, errors or fixtures.
- [ ] Shutdown hooks are enabled; nothing react owns is closed twice.
- [ ] `go build ./...`, `go vet ./...` and `go test ./...` pass.
