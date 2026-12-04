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
	return gioc.NewModule("ReportsModule").Global().
		Import(application.Register(application.Options().WithName("reports"))).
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

The hooks together get the shutdown timeout, `WithShutdownTimeout`
(default `DefaultShutdownTimeout`, 25s: under the 30s Kubernetes grace period
between `SIGTERM` and `SIGKILL`). `WithCloseTimeout` sets the part of it kept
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
	module := application.Register(application.Options().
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
`observability.Module()` and provide its logger configuration under
`react.LoggerConfigToken` when using the standard logger.
[Base service implementation](application.base.service.go)
