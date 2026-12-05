# Resource leases

Package `github.com/0x626f/react/application/lease` coordinates ownership of
resources such as report partitions. A `Registry[S]` maps each comparable
resource value to a store key and associates its hold with an application
instance. Holders renew their keys until they release them or the keys expire.

`IStore` defines atomic acquisition, holder lookup, and ownership-checked
release. The package has no built-in store: provide one under
`react.LeaseStoreToken`, backed by storage that every instance shares, for
example a Redis hash per key built on the client of `reactredis.Service`. Tests
use a small map-backed `IStore`.

## Fencing tokens

Every lease carries a fencing token, `Holder.Fence`. `IStore.Take` issues it
when it creates a lease, greater than every token it issued for that key
before, and keeps it while the same instance extends the lease. A store keeps
a per-key counter that outlives the lease: it is never reset when a lease
expires or is dropped (in Redis, `INCR` on a counter key without a TTL, in the
same script that writes the lease). `Take` returns the lease as stored, with
its token.

The context `Hold` returns carries the token: read it with
`lease.FenceOf(ctx)` and send it with every write on the resource. The
downstream system keeps the highest token it accepted per resource and rejects
a write with a lower one, so an instance that lost its lease without noticing
(a long GC pause, a partition) cannot overwrite its successor's work. When a
refresh finds that the store issued the lease again under a new token (the
store lost it), the hold ends with `ErrExpired` and the reissued lease is
dropped; the next `Hold` takes it with the new token.

## Register a partition registry

The application module supplies the name, the unique instance ID and the
deployment tag (`application.Configuration`'s `Id` and `Tag`); an application
that sets neither gets a generated `application-id-<uuid>` and
`application-tag-<uuid>`, which are only unique per process start, so set the
ID, for example from `APPLICATION_ID`, where holders must be recognisable
across restarts. The store module
provides `react.LeaseStoreToken`, and `lease.Register` provides
`*lease.Registry[string]` under `react.LeaseRegistryToken`. Instances
coordinating the same resource use the same key and distinct IDs. The registry
refreshes its leases with `Run` on the application's context and releases them
with `Close` in a shutdown hook; `WithLifecycle(false)` leaves both to the
caller, for example to pass `Run` an `onLost` callback.

```go
package reports

import (
	"errors"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/lease"
)

// leaseRoot composes the reports process. configModule loads AppConfig and
// projects its sections under application.ConfigToken and lease.ConfigToken
// (see Configure).
func leaseRoot(configModule, leaseStore *gioc.Module) *gioc.Module {
	registry := lease.Register(lease.Options[string]().
		WithKey(func(partition string) (string, error) {
			if partition == "" {
				return "", errors.New("reports: partition is required")
			}
			return "reports:lease:" + partition, nil
		}))
	return gioc.NewModule("ReportsModule").Global().Import(
		configModule,
		application.Register(nil),
		leaseStore, // your module: provides react.LeaseStoreToken
		registry,
	)
}
```

Build the returned root with `application.Setup`. Resolve the registry by
declaring `react.LeaseRegistryToken` in the consumer's injection list.

The options are the registry's wiring: `WithKey` is required, `WithClock`
defaults to `time.Now`, and `WithLifecycle` defaults to `true`. Register provides the
options under `react.LeaseOptionsToken` for `NewRegistry`.

## Configure

The registry's timing is a `lease.Configuration` that the application
provides under the fixed token `lease.ConfigToken`. The container resolves it
after the configuration is loaded, so the values can come from a file or the
environment:

| Field | YAML / env | Default (`lease.Config()`) |
| --- | --- | --- |
| `TTL` | `ttl` / `LEASE_TTL` | `DefaultTTL` (30m) |
| `Refresh` | `refresh` / `LEASE_REFRESH` | `DefaultRefresh` (10m) |
| `CallTimeout` | `callTimeout` / `LEASE_CALL_TIMEOUT` | `DefaultCallTimeout` (3s) |

```go
type AppConfig struct {
	Application application.Configuration `yaml:"application"`
	Lease       lease.Configuration       `yaml:"lease"`
}

func (config *AppConfig) Validate() error {
	return errors.Join(config.Application.Validate(), config.Lease.Validate())
}

config.Register(config.Options[*AppConfig]().
	WithSources(config.Source("config.yaml", true)).
	WithProviders(
		config.Provider(application.ConfigToken, func(loaded *AppConfig) (any, error) { return &loaded.Application, nil }),
		config.Provider(lease.ConfigToken, func(loaded *AppConfig) (any, error) { return &loaded.Lease, nil }),
	))
```

```yaml
application:
  name: reports
  id: reports-7
lease:
  ttl: 5m
  refresh: 1m
```

In code, override the defaults and provide the result from a global module:
`lease.ProvideConfig(lease.Config().WithTTL(5 * time.Minute).WithRefresh(time.Minute))`.
A zero field takes its default. The refresh interval in force must be shorter
than the TTL in force, and durations must not be negative.

The configuration is required: without `lease.ConfigToken` composition fails
with `gioc.ErrMissingDependency`. Invalid options, a nil or invalid
configuration fail it with `ErrInvalid`, and so do a nil store, a `react.LeaseStoreToken` value that is not an `IStore`,
and an empty application instance ID: a registry that cannot guard its
resources is never built. An application without a shared store does not
register the module.

`Release`, `Retain` and `Close` return the store failures, wrapping
`ErrUnavailable`. The registry holds none of the released resources when they
return, but an unreachable store keeps the leases until the TTL ends. `Close`
sends no more drops after the first store failure, so an outage costs one call
timeout, not one per lease. The remaining leases stay in the store until their
TTL ends, and the error counts them. `Run` and `RefreshAll` report lost
resources through `onLost`; after the store fails once, `RefreshAll` does not
call it again in the same pass. A nil registry fails
`Hold`, `Check`, `Holder` and `Evict` with `ErrUnavailable` and releases
nothing.

A hold's deadline is the TTL after the start of the store call that last took
or extended the lease, so it never outlasts the store's lease. The hold's
context ends at that deadline even when no refresh runs, with
`context.Cause` reporting `ErrExpired`; each successful refresh pushes the
deadline forward. `Hold` never returns a hold whose context has ended: it takes
the lease again. Clock skew between instances and the store, and pauses of
the holder, are covered by the fencing token, not by the deadline.
`Hold`, `Release` and the refresh of one resource run one at a time, so a
`Release` never leaves behind a lease that a concurrent `Hold` or refresh
recreated. Calls for different resources still run in parallel.
