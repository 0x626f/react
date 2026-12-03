# Application

Package `github.com/0x626f/react/application` composes a Go process from GIOC
modules. `Register` supplies the application name, the instance ID and
tag (generated when not set), the signal-aware lifetime context, and shutdown hooks. `Setup` builds one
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
	return gioc.NewModule("Reports").Global().
		Import(application.Register(application.NewOptions().WithName("reports"))).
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
`NewOptions().WithInterruptionSignals(...)` can select other signals. After the
first signal, default handling returns, so a second one ends the process even
while shutdown hooks hang. `Run` blocks until
the context ends, then runs the shutdown hooks. Stop services before that, for
example from a pre-shutdown hook that calls `ConfigurationService.Stop`.
A `Process` that is never run can release its resources with `Process.Shutdown`.
`Setup` also runs registered cleanup hooks if graph construction fails, and
it fails with `ErrBootstrap` when the root module does not import `Register`.

## Use the lifecycle on its own

`Register` provides the application name, `context.Context` and `react.ILifecycle`
under `react.ApplicationNameToken`, `react.ApplicationContextToken` and
`react.ApplicationLifecycleToken`. The instance ID and tag
(`react.ApplicationIdToken`, `react.ApplicationTagToken`) are always provided:
the values of `WithId` and `WithTag`, or, when one is not set, a generated
`application-id-<uuid>` or `application-tag-<uuid>` (once per `Register`
module, so every consumer sees the same value). Use `Register` directly with a container when a command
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
	module := application.Register(application.NewOptions().
		WithName("reports-command").
		WithContext(ctx))
	container := gioc.NewContainer()
	if err := container.AddModules(module); err != nil {
		return err
	}
	if err := container.Run(); err != nil {
		return err
	}
	lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
	if err != nil {
		return err
	}
	defer lifecycle.Shutdown()

	commandCtx, cancel := lifecycle.DeriveContext()
	defer cancel()
	return execute(commandCtx, lifecycle)
}
```

Register drain callbacks with `AddPreShutdownHook` and resource close
callbacks with `AddHook`. Pre-shutdown hooks run first. Each group runs
in registration order. `Shutdown` runs once: a concurrent or later call waits for
the first and returns, every hook runs even if one panics, the context always
ends, the hooks' panics are joined into one error that every call panics with
(`Process.Run` and `Process.Shutdown` return it instead), and a hook added after `Shutdown` has
started runs at once. A hook must not call `Shutdown`.
[Lifecycle implementation](application.lifecycle.go)

## Reuse base service dependencies

A service can embed `BaseService` and include
`application.BaseServiceInjections` in its factory. `Bootstrap` resolves the
logger and lifecycle, derives a service context, and associates an
observability service with the logger. `BaseConfigurableService[T]` also
resolves a config value of type `T`. Use `application.InjectFromBase` to
combine a service's own tokens with the base injections. Import
`observability.Module()` and provide its logger configuration under
`react.LoggerConfigToken` when using the standard logger.
[Base service implementation](application.base.service.go)
