---
name: react-bootstrap
description: Bootstrap a new Go service on github.com/0x626f/react, or migrate an existing one onto it. Use when creating a service, writing main.go and the root module, wiring application.Register, application.Setup and Run, loading typed configuration with application/config (env, dotenv, JSON, YAML, TOML, projections), setting up the logger with observability, laying out the project, or replacing a hand-rolled main, signal handling, config loader, logger or connection setup with react modules. Triggers: new service, bootstrap, scaffold, main.go, root module, migrate to react, migration, application shell, application.Setup, Process.Run, config, configuration, env, dotenv, YAML, TOML, config.Register, config.Provider, logger, observability, project layout, instance ID. Read react-usage first. Not for writing domain services (react-services) or a single infrastructure package (its own skill).
---

# Bootstrapping a react service

For a project that depends on react. Read [react-usage](../react-usage/SKILL.md)
first; this skill assumes its composition model (section 4), registrations
(section 5) and naming (section 7). The full references are
`application/README.md` and `application/config/README.md` in react.

## 1. Project layout

```text
<service>/
├── go.mod                       go 1.26+, requires github.com/0x626f/react
├── cmd/<service>/main.go        builds the root module, Setup, Run, exit code
├── app/
│   ├── app.config.go            AppConfig, Validate, the config module
│   └── app.module.go            Register: the root module
├── <feature>/                   one package per feature (react-usage section 7)
├── config.yaml                  non-secret defaults shipped beside the binary
└── .env                         local development only; never committed with secrets
```

`app` is the composition root: the one package that imports every feature
and every react registration. Features never import `app`. A single-binary
service may keep `app.*.go` beside `main.go` in package `main`.

## 2. Configuration (`application/config`)

One process configuration type holds every section the process reads. React's
infrastructure configs are parts of it.

```go
// app.config.go
type AppConfig struct {
	Log      *observability.LoggerConfig `json:"log" yaml:"log" toml:"log"`
	Postgres *reactpostgres.Config       `json:"postgres" yaml:"postgres" toml:"postgres"`
	Redis    *reactredis.Config          `json:"redis" yaml:"redis" toml:"redis"`
	Rmq      *reactrmq.ModuleConfig      `json:"rmq" yaml:"rmq" toml:"rmq"`
	Rest     *rest.Config                `json:"rest" yaml:"rest" toml:"rest"`
	Orders   orders.Config               `json:"orders" yaml:"orders" toml:"orders"`
}

// Validate is config.IConfig; the module calls it once, after every source.
func (config *AppConfig) Validate() error {
	return errors.Join(config.Orders.Validate() /* , checks across sections */)
}

func configModule() *gioc.Module {
	return config.Register(config.Options[*AppConfig]().
		WithSources(
			config.Source("config.yaml", true), // beside the executable
			config.Source(".env", true),
		).
		WithProviders(
			config.Provider(react.LoggerConfigToken, func(config *AppConfig) (any, error) { return config.Log, nil }),
			config.Provider(reactpostgres.ConfigToken, func(config *AppConfig) (any, error) {
				if config.Postgres == nil || config.Postgres.URL == "" && config.Postgres.Host == "" {
					return (*reactpostgres.Config)(nil), nil // disabled: repositories resolve nil
				}
				return config.Postgres, nil
			}),
			config.Provider(rest.ConfigToken, func(config *AppConfig) (any, error) { return config.Rest, nil }),
			config.Provider(orders.ConfigToken, func(config *AppConfig) (any, error) { return &config.Orders, nil }),
		))
}
```

- `T` implements `config.IConfig` (`Validate() error`). Register the pointer
  type (`Options[*AppConfig]()`) when `Validate` has a pointer receiver.
- The validated value is provided under `react.ApplicationConfigToken` (or
  `WithToken`); each `config.Provider(token, project)` publishes one part
  under the token a module reads. A projection runs once, after validation.
  An empty, duplicate or root-colliding projection token fails composition.
- **Precedence**, lowest to highest: `env` `default` tags, JSON/YAML/TOML
  files in source order, dotenv files, then the process environment, which
  wins even when set to an empty value (unless the field has a `default`
  tag). So platform-injected secrets always beat shipped files. Dotenv values
  never enter the process environment. `WithFileOnly(true)` reads only the
  structured files.
- A missing structured file fails the load; a missing dotenv file is skipped.
- `config.Source(path, true)` resolves against the **executable's
  directory**, not the working directory and not `go run`'s temporary
  directory; use absolute paths under `go run`.
- Tag every file field with `json`, `yaml` and `toml` in lower camel case;
  keys that match no field are ignored. Durations are `react.Duration`
  (`"5s"`; JSON and TOML also take integer nanoseconds).
- React's infrastructure configs carry fixed env names (`POSTGRES_URL`,
  `REDIS_URL`, `RMQ_URL`, `REST_PORT`, `LOG_LEVEL`, …). When a migrated
  deployment uses other names, keep them in your own section type and build
  the react config in the projection.
- Gota allocates nested struct pointers during environment decoding, so an
  optional connection's pointer is rarely nil: check its connection fields in
  the projection and return a **typed nil** to disable it, as above.
- Fixed values without a file use the `Provide*` helpers
  (`reactpostgres.ProvideConfig(&cfg)`, `rest.ProvideConfig(&cfg)`).
- Outside a container, `config.Load[T](sources...)` and `config.Into` decode
  the same inputs; they don't call `Validate`.
- Decode errors wrap `config.ErrDecode` and never quote values. Keep
  configuration values out of your own logs and errors as well: URLs and
  passwords carry credentials.

## 3. The root module (`application`)

```go
// app.module.go

// Register builds the process: the application shell, configuration,
// observability, the runtime, infrastructure and every feature.
func Register(instanceID string) *gioc.Module {
	ordersModule := orders.Register() // built once, imported wherever it is needed
	return gioc.NewModule("OrdersAppModule").Global().Import(
		application.Register(application.Options().
			WithName("orders").
			WithId(instanceID). // react.ApplicationIdToken
			WithTag("prod")),   // react.ApplicationTagToken: the deployment
		configModule(),
		observability.Module(),
		runtime.Register(nil),
		reactpostgres.Register(reactpostgres.Options().WithRepositories(
			reactpostgres.Repository(orders.RepositoryToken, orders.NewRepository),
		)),
		rest.Register(rest.Options().
			WithPrefix("/api/v1").
			WithHandlers(rest.AccessLog(nil), rest.RequestId(nil)).
			WithControllers(orders.Controllers()...)).
			Import(ordersModule), // the controllers' constructors resolve from it
		ordersModule,
	).Provide(
		runtime.ProvideConfigurationStore(newSettingsStore()), // required by runtime.Register
	)
}
```

- **Build each module once.** Two calls of one `Register` make two modules
  with the same name, and composition fails with `gioc.ErrDuplicateModule`;
  importing the same `*gioc.Module` value in several places is fine, and it
  is constructed once. Imports are not transitive: a module sees its own
  providers, the exported providers of its direct imports and those of global
  modules.
- `application.Register` is required: `Setup` fails with
  `application.ErrBootstrap` when the root does not import it. `WithName` is
  required; everything else has a documented default.
- `WithId` and `WithTag` identify the instance (leases, logs, rmq connection
  names). Unset, each is generated once (`application-id-<uuid>`,
  `application-tag-<uuid>`), unique only per process start: set `WithId`
  (the pod name, `os.Hostname()`) wherever an instance must be recognised
  across restarts. Never provide those tokens from a projection too.
- Signals: `os.Interrupt` and `SIGTERM` by default
  (`WithInterruptionSignals` replaces them). A second signal ends the process
  even while hooks hang.
- Shutdown budget: `WithShutdownTimeout` (default 25s, under Kubernetes' 30s
  grace) bounds all hooks; `WithCloseTimeout` (default a fifth) is kept for
  the close hooks; pre-shutdown hooks get the rest. Keep
  `runtime.Options().WithShutdownDuration` (default 20s) and the REST
  `shutdownTimeout` below the pre-shutdown share.
- `runtime.Register` is part of every service that uses rmq endpoints, the
  outbox, the inbox or dynamic services; it needs a configuration store
  (react-services section 3).
- `observability.Module()` gives the logger (from `react.LoggerConfigToken`)
  and a new `*observability.Service` per consumer; `observability.LoggerModule()`
  is the logger alone, for tools.

## 4. `main.go`

```go
func main() {
	instanceID, _ := os.Hostname()
	process, err := application.Setup(app.Register(instanceID))
	if err != nil {
		log.Fatal(err) // composition failed: check with errors.Is against the package sentinels
	}
	if err = process.Run(); err != nil {
		log.Fatal(err) // shutdown hooks failed or overran (application.ErrShutdownTimeout)
	}
}
```

- `Setup` builds the graph once: every constructor runs, servers bind,
  services register and start themselves. Nothing waits for `Run` to start.
  A failed construction still runs the hooks registered so far.
- `Run` blocks until a signal (or the parent context) ends the application,
  then runs the pre-shutdown hooks and the close hooks. Call it once.

### Tools, commands and tests: a bare container

```go
container := gioc.NewContainer()
err := container.AddModules(
	application.Register(application.Options().WithName("orders-migrate").WithContext(ctx)),
	configModule(),
	observability.LoggerModule(),
)
if err == nil {
	err = container.Run()
}
if err != nil {
	return err
}
lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
if err != nil {
	return err
}
defer func() { _ = lifecycle.Shutdown() }() // the caller owns shutdown here
```

Without `lifecycle.Shutdown()` no hook runs and nothing is closed.

## 5. Migrating an existing service

Migrate in small steps, each one building and passing its tests:

1. **Shell first.** Add react, wrap the existing `main` in a root module with
   `application.Register` and `configModule()`, and run it with
   `Setup`/`Run`. Resolve the application context and lifecycle where the old
   code built its own.
2. **Infrastructure next**, one package at a time: replace a hand-built pool,
   client or connection with react's registration, keep the old config names
   through projections, and delete the old close code.
3. **Features last.** Move each feature into a package with its tokens,
   constructors and `Register()`; move HTTP handlers to controllers, queue
   loops to rmq endpoints, workers to runtime services.
4. **Delete** what react now owns. Keep no adapter that only re-exports a
   react value under the old name.

| Hand-rolled | React |
| --- | --- |
| `signal.NotifyContext`, `context.Background()` in `main` | `application.Register` + `Process.Run`; `react.ApplicationContextToken` |
| `defer pool.Close()`, ad-hoc shutdown order | the modules' own hooks; yours via `lifecycle.AddHook` / `AddPreShutdownHook` |
| `os.Getenv`, viper, envconfig | `config.Register[*AppConfig]` with `env`/file tags and `config.Provider` |
| global logger, `log.Printf` | `observability.Module()`; `react.LoggerToken`, `BaseService.Logger`, `observability.Service` |
| `pgxpool.New` | `reactpostgres.Register` + `reactpostgres.Config`; repositories via `Repository` |
| `redis.NewClient` | `reactredis.Register` + `reactredis.Config` |
| `amqp091.Dial` + consumer goroutines | `reactrmq.Register` with `Consumer`/`Producer` endpoints (react-rmq) |
| `net/http`, gin, echo, fiber handlers | `rest` controllers, guards, filters (react-rest) |
| goroutine workers with a stop channel | `runtime.IDynamicService` (react-services) |
| "write, then publish" | `outbox.Append` in the write's transaction (react-outbox-inbox) |
| a processed-messages table | `inbox.Accept` (react-outbox-inbox) |
| a distributed lock, leader flag | `lease.Registry` with fencing tokens (react-services) |

Keep public behavior while migrating: HTTP paths and status codes, queue and
exchange names, message bodies, table names and env variable names are
contracts of the existing service, not style.

## 6. Checklist

- [ ] The root module imports `application.Register` with a name, the config
      module, `observability.Module()` and every registration once.
- [ ] `AppConfig.Validate` checks what the process needs; optional
      infrastructure is disabled with a typed nil in its projection.
- [ ] Config files resolve as intended (`Source(path, true)` is
      executable-relative) and secrets come from the environment.
- [ ] `WithId` is set where instances must be told apart across restarts.
- [ ] Shutdown budgets nest: runtime and REST drains below the pre-shutdown
      share of `WithShutdownTimeout`.
- [ ] `main` only calls `Setup` and `Run` and reports their errors.
- [ ] A migration kept every external contract and removed the replaced code.
- [ ] `go build ./...`, `go vet ./...`, `go test ./...` pass, and the process
      starts and stops cleanly on `SIGTERM`.
