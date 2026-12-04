# Resource leases

Package `github.com/0x626f/react/application/lease` coordinates ownership of
resources such as report partitions. A `Registry[S]` maps each comparable
resource value to a store key and associates its hold with an application
instance. Holders renew their keys until they release them or the keys expire.

`ILeaseStore` defines atomic acquisition, holder lookup, and ownership-checked
release. The package has no built-in store: provide one under
`react.LeaseStoreToken`, backed by storage that every instance shares, for
example a Redis hash per key built on the client of `reactredis.Service`. Tests
use a small map-backed `ILeaseStore`.

## Register a partition registry

The application module supplies the name, the unique instance ID (`WithId`)
and the deployment tag (`WithTag`); an application that sets neither gets a
generated `application-id-<uuid>` and `application-tag-<uuid>`, which are only
unique per process start, so set `WithId` where holders must be recognisable
across restarts. The store module
provides `react.LeaseStoreToken`, and `lease.Register` provides
`*lease.Registry[string]` under `react.LeaseRegistryToken`. Instances
coordinating the same resource use the same key and distinct IDs.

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
default to `DefaultTTL`, `DefaultRefresh` and `DefaultCallTimeout`, and
`WithClock` defaults to `time.Now`. The refresh interval must be shorter than the
TTL, and durations must not be negative. Invalid options fail composition with
`ErrOptions` even when no store or instance ID is provided, and so does a
`react.LeaseStoreToken` value that is not an `ILeaseStore`.

The registry resolves to nil when the store resolves nil or the instance ID is
the empty string. Applications that require exclusive ownership should check for nil
during setup.

`Release`, `Retain` and `Close` return the store failures, wrapping
`ErrUnavailable`. `Run` and `RefreshAll` report lost resources through
`onLost`; after the store fails once, `RefreshAll` does not call it again in the
same pass. The resources are no longer held when they return, but an
unreachable store keeps the leases until the TTL ends. Every method of a nil
registry is safe to call.

A hold's deadline is measured from before its store call, so it never outlasts
the store's lease. `Hold` never returns a hold whose deadline has passed: it
ends that hold's context and takes the lease again. Otherwise the context ends
when the next refresh pass finds the deadline passed, so during an outage work
already running can outlive the lease by up to one refresh interval: work that
must stop at once should also check the store.
`Hold`, `Release` and the refresh of one resource run one at a time, so a
`Release` never leaves behind a lease that a concurrent `Hold` or refresh
recreated. Calls for different resources still run in parallel.
