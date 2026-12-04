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

The application module supplies the name, the unique instance ID (`WithId`)
and the deployment tag (`WithTag`); an application that sets neither gets a
generated `application-id-<uuid>` and `application-tag-<uuid>`, which are only
unique per process start, so set `WithId` where holders must be recognisable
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

func leaseRoot(instanceID string, leaseStore *gioc.Module) *gioc.Module {
	registry := lease.Register(lease.Options[string]().
		WithKey(func(partition string) (string, error) {
			if partition == "" {
				return "", errors.New("reports: partition is required")
			}
			return "reports:lease:" + partition, nil
		}))
	return gioc.NewModule("ReportsModule").Global().Import(
		application.Register(application.Options().WithName("reports").WithId(instanceID).WithTag("prod")),
		leaseStore, // your module: provides react.LeaseStoreToken
		registry,
	)
}
```

Build the returned root with `application.Setup`. Resolve the registry by
declaring `react.LeaseRegistryToken` in the consumer's injection list.

The options: `WithKey` is required; `WithTTL`, `WithRefresh` and `WithCallTimeout`
default to `DefaultTTL`, `DefaultRefresh` and `DefaultCallTimeout`,
`WithClock` defaults to `time.Now`, and `WithLifecycle` defaults to `true`. The
refresh interval must be shorter than the TTL, and durations must not be
negative. Invalid options fail composition with `ErrOptions`, and so do a
missing or nil store, a `react.LeaseStoreToken` value that is not an `IStore`,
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
