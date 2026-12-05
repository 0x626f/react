# Application runtime

Package `github.com/0x626f/react/application/runtime` manages services that
follow editable configuration. A service registers itself with its initial
configuration and the services it depends on. The runtime then starts and stops
it in dependency order and applies configuration updates safely: every service
that depends on the updated one stops first, and they start again afterwards.

The package exposes one service, `*runtime.ConfigurationService`, and the contracts
around it.

| Name | Role |
| --- | --- |
| `runtime.Register(options)` | The `gioc` module that provides the `ConfigurationService` as `runtime.ConfigurationServiceToken`. |
| `runtime.Config()` | The default `*runtime.Configuration`: the call bounds, with a `With` method each. The application provides it under `runtime.ConfigToken` (`runtime.ProvideConfig` or a `config.Provider` projection). |
| `runtime.IDynamicService` | `Start`, `Stop` and `Update(ctx, config.IConfig) (bool, error)`, implemented by each managed service. |
| `runtime.IConfigurationStore` | Keeps one `config.IConfig` per `gioc.Token`, in any format: `Load(ctx, key)` and `Save(ctx, key, value)`. The consumer provides it. |
| `runtime.DynamicServiceStatus` | `Running`, `Stopped`, `Updating`, `Failed`. |

## Add the module

The parent module provides a `runtime.IConfigurationStore`, for example a
database repository, with `runtime.ProvideConfigurationStore(store)`, which
provides it under `runtime.ConfigurationStoreToken`. The runtime has no built-in
store; composition fails when it is missing or nil.

```go
runtime.Register(nil)
runtime.ProvideConfigurationStore(store)
runtime.ProvideConfig(runtime.Config()) // or project a loaded one under runtime.ConfigToken
```

The options are the module's wiring: `WithToken` names the provided service.
The call bounds are a `*runtime.Configuration` that the application provides
under the fixed token `runtime.ConfigToken`. The container resolves it after
the configuration is loaded, so the values can come from a file or the
environment:

| Field | YAML / env | Default (`runtime.Config()`) |
| --- | --- | --- |
| `StartDuration` | `startDuration` / `RUNTIME_START_DURATION` | none: the parent context's deadline |
| `StopDuration` | `stopDuration` / `RUNTIME_STOP_DURATION` | none |
| `UpdateDuration` | `updateDuration` / `RUNTIME_UPDATE_DURATION` | none |
| `ShutdownDuration` | `shutdownDuration` / `RUNTIME_SHUTDOWN_DURATION` | `runtime.DefaultShutdownDuration` (20s) |

Project it from the application's configuration with
`config.Provider(runtime.ConfigToken, func(loaded *AppConfig) (any, error) { return &loaded.Runtime, nil })`,
or build it in code and provide it with
`runtime.ProvideConfig(runtime.Config().WithStopDuration(10 * time.Second))`.
The configuration is required: without `runtime.ConfigToken` composition fails
with `gioc.ErrMissingDependency`, and a nil configuration or a negative
duration fails it with `runtime.ErrInvalid`.

`runtime.Register(nil)` registers the defaults of `runtime.Options()`: the service is provided as
`runtime.ConfigurationServiceToken`, the store comes from
`runtime.ConfigurationStoreToken` and the configuration from
`runtime.ConfigToken`. With `runtime.Config()` no call has a deadline of its
own, and the stop at shutdown is bounded by `runtime.DefaultShutdownDuration`
(20s). A zero
start, stop or update duration leaves the parent context as it is, so
the caller decides; the runtime maps no errors to codes. The parent context is
the application's lifetime context for `Register` and `Update`, which includes
their store `Load` and `Save` calls (bounded by `UpdateDuration`), and
the caller's context for `Start` and `Stop`. `Register` and `Update` fail in a
shutdown hook after a signal, because a signal ends the lifetime context before
any hook runs. `Start` and `Stop` take the context after the key, as the
requirement specifies.

The module adds a pre-shutdown hook to the application's lifecycle
(`react.ApplicationLifecycleToken`, so it imports `application.Register`'s
module). At shutdown it stops every running or failed service, dependents
first, before the infrastructure close hooks run. It goes on after a service
fails to stop, so every service gets its `Stop`, and logs the failures. The
hook runs after the lifetime context has ended, so it stops the services under
a context detached from that cancellation and bounded by
`ShutdownDuration`; each `Stop` is still bounded by `StopDuration`. Keep the
shutdown duration under the pre-shutdown part of the application's shutdown
timeout: the shutdown timeout minus the close timeout
(`application.Configuration.CloseTimeout`), 20s by default.

## Register a service

A service resolves its injections in its constructor, registers itself with its
initial configuration, and starts.

```go
package reports

import (
	"context"
	"errors"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/application/runtime"
)

const (
	WorkerToken   gioc.Token = "ReportsWorker"
	DatabaseToken gioc.Token = "ReportsDatabase" // another registered IDynamicService
)

type Settings struct {
	BatchSize int `json:"batchSize"`
}

func (settings *Settings) Validate() error {
	if settings.BatchSize <= 0 {
		return errors.New("reports: batchSize must be positive")
	}
	return nil
}

type worker struct {
	settings *Settings
}

func (worker *worker) Start(ctx context.Context) error { /* open what the worker needs */ return nil }
func (worker *worker) Stop(ctx context.Context) error  { /* release it */ return nil }

// Update runs while the worker is stopped. true and nil: the new configuration
// is in effect. Otherwise false and the reason; the old one stays in effect.
func (worker *worker) Update(ctx context.Context, value config.IConfig) (bool, error) {
	settings, ok := value.(*Settings)
	if !ok {
		return false, errors.New("reports: unexpected configuration type")
	}
	worker.settings = settings
	return true, nil
}

var WorkerInjections = gioc.Inject(runtime.ConfigurationServiceToken, react.ApplicationContextToken, DatabaseToken)

func newWorker(values gioc.Injections) (*worker, error) {
	values.Require(WorkerInjections...)
	services := runtime.ResolveConfigurationService(values)
	ctx := gioc.MustResolve[context.Context](react.ApplicationContextToken, values)

	initial := &Settings{BatchSize: 100}
	instance := &worker{settings: initial}
	if err := services.Register(WorkerToken, instance, initial, DatabaseToken); err != nil {
		return nil, err
	}
	return instance, services.Start(WorkerToken, ctx)
}
```

Dependencies need not be registered yet; they count once they are.

## Update a service

```go
updated, err := services.Update(WorkerToken, &Settings{BatchSize: 500})
```

For `Update(key, value)` the runtime:

1. validates `value` (`config.IConfig.Validate`); nothing stops if it fails;
2. stops the running or failed services that depend on `key`, then `key` itself. Services
   stop in reverse dependency order: if `A` depends on `B` and `C` and `B` is
   updated, `A` stops before `B`;
3. calls `Update(ctx, value)` on the service;
4. saves `value` with `IConfigurationStore.Save(ctx, key, value)`;
5. starts the stopped services again, dependencies first: `B`, then `A`.

A service that was stopped stays stopped. Update calls run one at a time:
a second `Update` (or `Start`, `Stop`, `Register`) waits for the first.

| Result | Meaning |
| --- | --- |
| `true, nil` | The service was updated and the configuration saved. |
| `true, err` | The service was updated but the save or a restart failed. |
| `false, err` | The service was not updated; the old configuration stays and the services that were stopped start again, except the dependents of a service that failed to stop: they stay stopped. |

## Start, stop and status

```go
err := services.Start(WorkerToken, ctx)   // dependencies first, then the worker
err = services.Stop(DatabaseToken, ctx)   // dependents first, then the database
status := services.Status(WorkerToken)    // Running, Stopped, Updating or Failed
```

- `Start` starts the registered dependencies that are not running, in
  dependency order. A service whose dependency fails to start stays stopped;
  independent services still start.
- `Stop` stops the running or failed dependents first. A service that fails to
  stop is `Failed`, and nothing it depends on stops. Call `Stop` again to retry;
  it also stops a service whose `Start` failed, so `Stop` must tolerate a
  service that is not running.
- A service that panics in `Start`, `Stop` or `Update` is marked `Failed`, the
  panic continues, and later calls are not blocked. When an update ends, by a
  failure or a panic, a service it stopped and did not start again is `Stopped`,
  and one it never reached keeps its earlier status.
- `Status` never waits. It reports `Updating` for the services an update has
  taken out of service. A key that is not registered reports `Stopped`.

## Rules

- Register in the constructor and register dependencies by token; a registration
  that would close a dependency cycle fails with `ErrCycle`.
- A service's `Start`, `Stop` and `Update` must not call the
  `ConfigurationService`; the calls are serialized, so they would wait for
  themselves.
- `Register` validates the initial configuration (`config.IConfig.Validate`); an
  invalid one fails with `ErrInvalid`. It neither saves nor applies it: the
  service is expected to run with it already.
- When the store holds a configuration for the key, `Register` applies it
  through the service's `Update` before returning; it replaces the initial one.
  `Load` returns `nil, nil` when nothing is stored.
- `Update` and `Register` run under the application's lifetime context. Once it
  ends at shutdown, an update in flight fails its save and restarts, so finish
  or stop updating before the application ends.
- The context given to `Start` bounds that call only; keep a service's own
  context for work that outlives it.
- Errors are `ErrInvalid`, `ErrCycle`, `ErrUnknown` and `ErrRejected` (a service
  returned `false, nil`); test them with `errors.Is`.
