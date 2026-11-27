package redis

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/lease"
	"github.com/0x626f/react/observability"
	"github.com/alicebob/miniredis/v2"
)

// leaseInstance builds one application instance whose registry keeps its
// leases in the Redis at url, as a container does.
func leaseInstance(t *testing.T, url, id string, tag *string) *lease.Registry[string] {
	t.Helper()
	key := func(name string) (string, error) { return "app:lease:token-ramp:" + name, nil }
	identity := gioc.NewModule("LeaseInstance").Global().Provide(
		ProvideConfig(&Config{URL: url}),
		gioc.ValueProvider[react.ILogger](react.LoggerToken, author.New(author.Config{Level: author.NONE}), true),
		gioc.ValueProvider(react.ApplicationNameToken, "token-ramp", true),
		gioc.ValueProvider(react.ApplicationIdToken, &id, true),
		gioc.ValueProvider(react.ApplicationTagToken, tag, true),
	)
	container := gioc.NewContainer()
	lifetime := application.ContextModule(application.ContextConfig{EnableShutDownHooks: true})
	if err := container.AddModules(identity, lifetime, observability.ServiceModule(observability.Config{}), ForFeature(Leases), lease.Module(lease.Config[string]{Key: key})); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lifecycle.Shutdown)
	registry, err := gioc.Get[*lease.Registry[string]](container, react.LeaseRegistryToken)
	if err != nil || registry == nil {
		t.Fatalf("registry %v: %v", registry, err)
	}
	return registry
}

func TestLeaseStoreKeepsLeasesAsExpiringHashes(t *testing.T) {
	server := miniredis.RunT(t)
	url := "redis://" + server.Addr()
	prod := "prod"
	first := leaseInstance(t, url, "ramp-a", &prod)
	second := leaseInstance(t, url, "ramp-b", nil)
	ctx := context.Background()
	held, err := first.Hold(ctx, "ethereum")
	if err != nil {
		t.Fatal(err)
	}
	stored := "app:lease:token-ramp:ethereum"
	if server.HGet(stored, "applicationId") != "ramp-a" || server.HGet(stored, "applicationTag") != "prod" || server.HGet(stored, "service") != "token-ramp" || server.TTL(stored) != lease.DefaultTTL {
		t.Fatalf("keys %v ttl %v", server.Keys(), server.TTL(stored))
	}
	var conflict *lease.ConflictError[string]
	if _, err = second.Hold(ctx, "ethereum"); !errors.As(err, &conflict) || conflict.Holder.ApplicationID != "ramp-a" || conflict.Holder.Since.IsZero() {
		t.Fatalf("second hold: %v", err)
	}
	server.FastForward(20 * time.Minute)
	first.RefreshAll(ctx, nil)
	if server.TTL(stored) != lease.DefaultTTL {
		t.Fatalf("refresh left ttl %v", server.TTL(stored))
	}
	second.Release(ctx, "ethereum")
	if !server.Exists(stored) {
		t.Fatal("another instance removed the lease")
	}
	if removed, err := second.Evict(ctx, "ethereum"); err != nil || !removed || held.Err() != nil {
		t.Fatalf("evict %v %v", removed, err)
	}
	server.SetError("down")
	if _, err = second.Hold(ctx, "base"); !errors.Is(err, lease.ErrUnavailable) {
		t.Fatalf("hold during outage: %v", err)
	}
}
