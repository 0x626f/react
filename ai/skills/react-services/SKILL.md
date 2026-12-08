---
name: react-services
description: Write the domain services, workers and background jobs of a react-based Go service. Use when building a service by injection with application.BaseService or BaseConfigurableService, making a worker that starts and stops in dependency order or whose configuration is edited at run time (application/runtime IDynamicService, ConfigurationService, IConfigurationStore), adding shutdown or pre-shutdown hooks, writing health checks, logging through observability, or making one instance own a resource with application/lease (leader election, partition ownership, fencing tokens). Triggers: service, worker, background job, consumer loop, BaseService, Bootstrap, dynamic configuration, hot reload, IDynamicService, runtime.Register, ConfigurationService, configuration store, Start, Stop, Update, Status, shutdown hook, AddHook, AddPreShutdownHook, health check, Probe, logging, observability, trace ID, lease, leader, lock, partition, fencing token. Read react-usage first. Not for HTTP handlers (react-rest) or queue endpoints (react-rmq).
---

# Services, workers and leases

For a project that depends on react. Read [react-usage](../react-usage/SKILL.md)
first. Full references: `application/README.md`,
`application/runtime/README.md` and `application/lease/README.md` in react.

## 1. Which kind of service

| The service | Use |
| --- | --- |
| Is stateless or holds clients only (a domain service, a repository facade) | a plain struct with a `New…(values gioc.Injections)` constructor |
| Needs the application's context, logger, lifecycle or a per-service logger | embed `application.BaseService` (`BaseConfigurableService[T]` with its own config) |
| Runs work in the background, must start after its dependencies and stop before them, or takes configuration changes without a restart | implement `runtime.IDynamicService` and register with the `ConfigurationService` |
| Must run on one instance at a time per resource | hold a lease from `lease.Registry[S]` |

They combine: a worker can embed `BaseService`, be a dynamic service and hold
leases.

## 2. Base services

```go
type Quotes struct {
	application.BaseConfigurableService[*QuotesConfig]
}

var QuotesInjections = application.InjectFromBase(QuotesConfigToken)

func NewQuotes(values gioc.Injections) (*Quotes, error) {
	service := &Quotes{}
	service.Bootstrap(QuotesToken, QuotesConfigToken, values)
	return service, nil
}
```

- `Bootstrap` gives the service `Ctx` (derived from the application context;
  `Stop` cancels it), `Lifecycle`, `Logger` and its own `Observability`
  service. `BaseService.Bootstrap(token, values)` is the variant without a
  config.
- The injection list must include `application.BaseServiceInjections`;
  `application.InjectFromBase(own...)` appends them.
- `Observability` is nil, with a warning, when the logger is not an
  `*author.Logger`; check it before use. It needs `observability.Register()`.

## 3. Dynamic services (`application/runtime`)

The runtime starts and stops services in dependency order and applies
configuration updates: dependents stop first, the service is updated and
saved, then everything starts again.

### Compose

```go
runtime.Register(nil)
runtime.ProvideConfig(runtime.Config()) // or a config.Provider projection under runtime.ConfigToken
runtime.ProvideConfigurationStore(store) // in the module that imports runtime.Register
```

- There is **no built-in store**: implement `runtime.IConfigurationStore`
  (`Load(ctx, key)`, `Save(ctx, key, value)`; `Load` returns `nil, nil` when
  nothing is stored), for example over a settings table, or a map for a
  service whose settings never change at run time. Composition fails without
  one.
- The call bounds are a `runtime.Configuration`, required under
  `runtime.ConfigToken` (a section of the loaded configuration, or
  `runtime.ProvideConfig`): `startDuration`,
  `stopDuration`, `updateDuration` bound each call (zero: the parent's
  deadline); `shutdownDuration` (default 20s) bounds the stop of all services
  at shutdown. Keep it under the application's pre-shutdown share. In code:
  `runtime.ProvideConfig(runtime.Config().WithStopDuration(10 * time.Second))`.
- Register it once, under its default token: rmq endpoints, the outbox and
  the inbox register with it too.

### Implement

```go
type Settings struct {
	BatchSize int `json:"batchSize" yaml:"batchSize" toml:"batchSize"`
}

func (settings *Settings) Validate() error {
	if settings.BatchSize <= 0 {
		return errors.New("orders: batchSize must be positive")
	}
	return nil
}

type Worker struct {
	settings *Settings
	cancel   context.CancelFunc
	done     chan struct{}
}

var WorkerInjections = gioc.Inject(runtime.ConfigurationServiceToken, react.ApplicationContextToken, RepositoryToken)

func NewWorker(values gioc.Injections) (*Worker, error) {
	values.Require(WorkerInjections...)
	services := runtime.ResolveConfigurationService(values)
	ctx := application.ResolveContext(values)
	worker := &Worker{settings: &Settings{BatchSize: 100}}
	if err := services.Register(WorkerToken, worker, worker.settings, RepositoryToken); err != nil {
		return nil, err
	}
	return worker, services.Start(WorkerToken, ctx)
}

// Start launches the loop under the worker's own context: ctx bounds this call only.
func (worker *Worker) Start(context.Context) error { … }

// Stop ends the loop and waits for it; it tolerates a worker that never started.
func (worker *Worker) Stop(ctx context.Context) error { … }

// Update runs while the worker is stopped.
func (worker *Worker) Update(_ context.Context, value config.IConfig) (bool, error) {
	settings, ok := value.(*Settings)
	if !ok {
		return false, errors.New("orders: unexpected configuration type")
	}
	worker.settings = settings
	return true, nil
}
```

- **Register in the constructor, then start.** `Process.Run` starts nothing.
  `Register(key, service, initial, dependencies...)` validates `initial`; when
  the store holds a configuration for `key`, it is applied through `Update`
  and replaces it. A cycle fails with `runtime.ErrCycle`.
- **Dependencies are tokens of other registered services** (rmq producers,
  `outbox.ServiceToken`, `inbox.ServiceToken`, your own workers). The service
  must also **inject** them, so they are constructed and registered first.
- `Start(key, ctx)` starts the stopped dependencies first; `Stop(key, ctx)`
  stops the dependents first. The context of `Start` bounds the call only:
  loops run under a context the service owns (derived from the application
  context), cancelled in `Stop`.
- `Update(key, value)` returns `true, nil` (updated and saved), `true, err`
  (updated, but the save or a restart failed) or `false, err` (not updated;
  the old configuration stays). `Status(key)` (`Running`, `Stopped`,
  `Updating`, `Failed`) never waits: use it in health endpoints.
- `Start`, `Stop` and `Update` of a service **must not call the
  `ConfigurationService`**: calls are serialized and would wait for themselves.
- At shutdown the runtime stops every running service in a pre-shutdown hook,
  dependents first, before infrastructure closes: add no hook of your own for
  a registered service.
- Errors: `runtime.ErrInvalid`, `ErrCycle`, `ErrUnknown`, `ErrRejected`.

## 4. Lifecycle hooks and health

```go
lifecycle := application.ResolveLifecycle(values)
lifecycle.AddPreShutdownHook(func() { worker.drain() }) // before resources close
lifecycle.AddHook(func() { _ = client.Close() })        // closes resources
```

- Pre-shutdown hooks run first, then close hooks; each group in **reverse
  registration order**, so register a resource after the resources it is
  built on. The application's shutdown timeout bounds them all.
- Hooks are for what react does not already stop: react's modules, runtime
  services, the REST server, rmq endpoints, the outbox, the inbox and the
  lease registry stop themselves. A hook must not call `Shutdown`.
- Health: probe each non-nil `react.IHealthChecker` (data source, Redis
  service, rmq service, REST server) with a bounded context, combine the
  failures with `errors.Join`, and add `runtime` statuses and
  `rmq.Service.Readiness().Consumers` for readiness.

## 5. Logging (`observability`)

- Log through `react.ILogger` (`observability.ResolveLogger(values)`) or the
  service's `*observability.Service` (`Info(ctx, msg, args...)`, `Error`, …).
- Enrich records through the context, not by formatting identifiers into
  the message: `observability.WithTraceId`, `WithCorrelationId`,
  `WithRequestId`, `WithAttribute(ctx, key, value)`. Pass that `ctx` down.
- Values fixed for every record of one service (a venue, a partition) go on
  the service once: `service.WithAttribute(key, value)`; a context attribute
  with the same key overrides it. `service.Strict(ctx)` is `Record(ctx)` that
  panics instead of returning an error, for code that has set the logger.
- Never log credentials, keys, full configuration values or unbounded
  payloads.

## 6. Leases (`application/lease`)

```go
registry := lease.Register(lease.Options[string]().
	WithKey(func(partition string) (string, error) {
		if partition == "" {
			return "", errors.New("orders: partition is required")
		}
		return "orders:lease:" + partition, nil
	})) // its lease.Configuration comes from lease.ConfigToken
```

- Provide a `lease.IStore` under `react.LeaseStoreToken` from a global
  module: there is no built-in store. It must be shared by every instance (a
  Redis hash per key over `reactredis.Service.Client()`, a table), atomic per
  call, and issue a **fencing token** from a per-key counter that is never
  reset. Read the `IStore` doc comments; test with a map-backed fake.
- The holder identity is the application's ID and tag: set the
  application configuration's `id` (`APPLICATION_ID`) to a stable instance
  ID. A missing store, an empty ID or an invalid configuration fails
  composition with `lease.ErrInvalid`.
- Resolve with `lease.ResolveRegistry[S](values)` (`react.LeaseRegistryToken`).
  `Hold(ctx, scope)` returns a context that ends at the lease's expiry
  (`context.Cause` is `lease.ErrExpired`): run the work under it.
- Send `lease.FenceOf(ctx)` with every downstream write and let the target
  reject a lower token: that, not the deadline, protects against a paused
  holder.
- The registry refreshes on the application lifecycle and releases at
  shutdown; `WithLifecycle(false)` leaves `Run` and `Close` to you (for an
  `onLost` callback). `Release`, `Retain` and `Close` return store failures
  (`lease.ErrUnavailable`).
- Options are wiring: `WithKey` (required), `WithClock`, `WithLifecycle`. The
  timing is a `lease.Configuration` (`ttl`, `refresh` below the TTL,
  `callTimeout`; defaults `DefaultTTL`, `DefaultRefresh`,
  `DefaultCallTimeout`), required under `lease.ConfigToken`: a projection of
  the loaded configuration or `lease.ProvideConfig(lease.Config())`.

## 7. Checklist

- [ ] Each service is the simplest kind of section 1 that fits.
- [ ] Base services list `application.BaseServiceInjections` and check a nil
      `Observability`.
- [ ] Dynamic services register in their constructor, inject and declare
      their dependencies, start, and never call the runtime from their own
      methods; a configuration store is provided.
- [ ] Background loops run under a context the service owns and stop in
      `Stop`; `Stop` tolerates a service that never started.
- [ ] Hooks are added only for what react does not stop, in dependency order.
- [ ] Logs carry identifiers through the context, never secrets.
- [ ] Leases: shared store with fencing tokens, stable instance ID, work under
      the hold's context, fence sent downstream.
- [ ] Tests use map-backed stores and `t.Context()`; no sleeps.
