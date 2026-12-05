# Application

Package `github.com/0x626f/react/application` composes a Go process from GIOC
modules. `Register` supplies the application name, the instance ID and
tag (generated when not set), the signal-aware lifetime context, and shutdown
hooks. The name, ID, tag and shutdown timeouts are a `Configuration` the
application provides under `application.ConfigToken`, usually loaded with the
rest of the process configuration ([Configure](#configure)). `Setup` builds one
graph from a root module that imports `Register` and the domain modules. `Run`
waits for the application to end, then closes
infrastructure. Services start themselves while the domain is constructed.

| Package | Use it for |
| --- | --- |
| [`application/config`](config/README.md) | Load process configuration and provide typed values to the graph. |
| [`application/runtime`](runtime/README.md) | Register services with dependencies, start and stop them, and update their configuration. |
| [`application/lease`](lease/README.md) | Coordinate ownership of resources across application instances. |

## Compose and run

The domain module imports `runtime.Register` and registers its services during
construction. The [runtime guide](runtime/README.md#register-a-service) shows
a service that registers and starts itself. Feature and infrastructure modules
participate in the same graph.

```go
package reports

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/runtime"
)

func root(imports ...*gioc.Module) *gioc.Module {
	return gioc.NewModule("ReportsModule").Global().
		Import(application.Register(nil)). // its Configuration comes from the config module
		Import(imports...).
		Import(runtime.Register(nil)).
		Provide(workerProvider) // newWorker registers and starts the service
}

func serve(imports ...*gioc.Module) error {
	process, err := application.Setup(root(imports...))
	if err != nil {
		return err
	}
	return process.Run()
}
```

Pass the [config module](config/README.md#register-a-configuration-module)
and any infrastructure modules through `imports`. Add `runtime.ProvideConfigurationStore(store)`
to the module that imports `runtime.Register`: the runtime keeps service
configuration in that `runtime.IConfigurationStore` and has no built-in store.

By default, `os.Interrupt` and `SIGTERM` cancel the application context.
`Options().WithInterruptionSignals(...)` can select other signals. After the
first signal, default handling returns, so a second one ends the process even
while shutdown hooks hang. `Run` blocks until
the context ends, then runs the shutdown hooks. The services registered with
`runtime.ConfigurationService` stop in its pre-shutdown hook, dependents first,
before the infrastructure closes.

The hooks together get the shutdown timeout, `Configuration.ShutdownTimeout`
(default `DefaultShutdownTimeout`, 25s: under the 30s Kubernetes grace period
between `SIGTERM` and `SIGKILL`). `Configuration.CloseTimeout` sets the part of it kept
for the close hooks (`AddHook`). Zero means a fifth of the shutdown timeout
(5s of the default). The pre-shutdown hooks get the rest, 20s by default. If
they overrun it, `Run` stops waiting for them and starts the close hooks
anyway, so leases are released and connections closed after a slow drain. The
close hooks then get what is left of the shutdown timeout, at least the close
timeout. When a tier's time passes, `Run` stops waiting for it and returns an
error wrapping `ErrShutdownTimeout` that names the hooks that did not finish,
so the process can exit; the hooks of that tier after the one that hangs do
not start. A negative shutdown timeout, a negative close timeout or a close
timeout not below the shutdown timeout fails composition with `ErrBootstrap`.
A `Process` that is never run can release its resources with `Process.Shutdown`.
`Setup` also runs registered cleanup hooks if graph construction fails, and
it fails with `ErrBootstrap` when the root module does not import `Register`.

## Configure

`Register`'s options are its wiring: the signals, the parent context and the
hooks switch. The values a deployment tunes are an `application.Configuration`
that the application provides under the fixed token `application.ConfigToken`.
The container resolves it after the configuration is loaded, so the values
can come from a file or the environment:

| Field | YAML / env | Default (`application.Config()`) |
| --- | --- | --- |
| `Name` | `name` / `APPLICATION_NAME` | none: required |
| `Id` | `id` / `APPLICATION_ID` | generated `application-id-<uuid>` |
| `Tag` | `tag` / `APPLICATION_TAG` | generated `application-tag-<uuid>` |
| `ShutdownTimeout` | `shutdownTimeout` / `APPLICATION_SHUTDOWN_TIMEOUT` | `DefaultShutdownTimeout` (25s) |
| `CloseTimeout` | `closeTimeout` / `APPLICATION_CLOSE_TIMEOUT` | a fifth of the shutdown timeout |

Embed it in the application's configuration and project it under
`application.ConfigToken` with `config.Provider`:

```go
type AppConfig struct {
	Application application.Configuration `yaml:"application"`
}

func (config *AppConfig) Validate() error { return config.Application.Validate() }

config.Register(config.Options[*AppConfig]().
	WithSources(config.Source("config.yaml", true)).
	WithProviders(config.Provider(application.ConfigToken, func(loaded *AppConfig) (any, error) {
		return &loaded.Application, nil
	})))
application.Register(nil)
```

```yaml
application:
  name: reports
  id: reports-7
  tag: v1.4.2
  shutdownTimeout: 40s
```

For a configuration built in code (tests, a command), start from the
defaults, override them with the `With` methods, and provide the result with
`application.ProvideConfig` from a global module:
`application.ProvideConfig(application.Config().WithName("reports").WithTag("document"))`.
The configuration is required: without `application.ConfigToken` composition
fails with `gioc.ErrMissingDependency`, and a nil or invalid configuration,
including one without a name, fails it with `ErrBootstrap`.

## Use the lifecycle on its own

`Register` provides the application name, `context.Context` and `react.ILifecycle`
under `react.ApplicationNameToken`, `react.ApplicationContextToken` and
`react.ApplicationLifecycleToken`. The instance ID and tag
(`react.ApplicationIdToken`, `react.ApplicationTagToken`) are always provided:
the configuration's `Id` and `Tag`, or, when one is empty, a generated
`application-id-<uuid>` or `application-tag-<uuid>` (once per container, so
every consumer sees the same value). Use `Register` directly with a container when a command
needs a lifetime and shutdown hooks. The caller owns shutdown in this setup.

```go
package reports

import (
	"context"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
)

func runCommand(ctx context.Context, execute func(context.Context, react.ILifecycle) error) error {
	settings := gioc.NewModule("ReportsCommandConfigModule").Global().Provide(
		application.ProvideConfig(application.Config().WithName("reports-command")),
	)
	module := application.Register(application.Options().WithContext(ctx))
	container := gioc.NewContainer()
	if err := container.AddModules(settings, module); err != nil {
		return err
	}
	if err := container.Run(); err != nil {
		return err
	}
	lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
	if err != nil {
		return err
	}
	defer func() { _ = lifecycle.Shutdown() }()

	commandCtx, cancel := lifecycle.DeriveContext()
	defer cancel()
	return execute(commandCtx, lifecycle)
}
```

Register drain callbacks with `AddPreShutdownHook` and resource close
callbacks with `AddHook`. Pre-shutdown hooks run first. Each group runs in
reverse registration order: a resource is registered after the resources it is
built on (an HTTP server after its database pool), so it closes before them.
`Shutdown` runs once: a concurrent or later call waits for the first and
returns its result, every hook runs even if one panics, the context always
ends, and the error joins the hooks' panics and, when a tier overran its part
of the shutdown timeout, the hooks that did not finish (`ErrShutdownTimeout`). `Process.Run` and
`Process.Shutdown` return the same error. A hook added after `Shutdown` has
started runs at once. A hook must not call `Shutdown`.
[Lifecycle implementation](application.lifecycle.go)

## Reuse base service dependencies

A service can embed `BaseService` and include
`application.BaseServiceInjections` in its factory. `Bootstrap` resolves the
logger and lifecycle, derives a service context, and associates an
observability service with the logger. `BaseConfigurableService[T]` also
resolves a config value of type `T`. Use `application.InjectFromBase` to
combine a service's own tokens with the base injections. Import
`observability.Register()` and provide its logger configuration under
`observability.ConfigToken` when using the standard logger.
[Base service implementation](application.base.service.go)
