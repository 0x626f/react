package redis

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/0x626f/react/application/lease"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestLeaseStoreKeepsLeasesAsExpiringHashes(t *testing.T) {
	server := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	key := func(name string) (string, error) { return "app:lease:token-ramp:" + name, nil }
	first, err := lease.New(lease.Config[string]{Store: NewLeaseStore(client), Key: key, Service: "token-ramp", ApplicationID: "ramp-a", ApplicationTag: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := lease.New(lease.Config[string]{Store: NewLeaseStore(client), Key: key, Service: "token-ramp", ApplicationID: "ramp-b"})
	if err != nil {
		t.Fatal(err)
	}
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
