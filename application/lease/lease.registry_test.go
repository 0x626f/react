package lease

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

type platform struct {
	Name    string
	ChainID int
}

var (
	ethereum = platform{Name: "ethereum", ChainID: 1}
	base     = platform{Name: "base", ChainID: 8453}
)

const ethereumKey = "app:lease:token-ramp:ethereum.1"

func platformKey(scope platform) (string, error) {
	if scope.Name == "" {
		return "", errors.New("platform name is required")
	}
	return fmt.Sprintf("app:lease:token-ramp:%s.%d", scope.Name, scope.ChainID), nil
}

// testClock is shared by the store and the registries.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (clock *testClock) Now() time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.now
}

func (clock *testClock) Advance(duration time.Duration) {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	clock.now = clock.now.Add(duration)
}

// failingStore fails every call while down is set.
type failingStore struct {
	Store
	down bool
}

var errDown = errors.New("down")

func (store *failingStore) Take(ctx context.Context, key string, holder Holder, ttl time.Duration) (bool, error) {
	if store.down {
		return false, errDown
	}
	return store.Store.Take(ctx, key, holder, ttl)
}

func (store *failingStore) Holder(ctx context.Context, key string) (Holder, bool, error) {
	if store.down {
		return Holder{}, false, errDown
	}
	return store.Store.Holder(ctx, key)
}

// newRegistry builds a registry as the container would.
func newRegistry(store Store, config Config[platform], service string, id, tag *string) (*Registry[platform], error) {
	return NewRegistry[platform](gioc.Injections{
		{Token: react.LeaseStoreToken, Instance: store},
		{Token: react.LeaseConfigToken, Instance: &config},
		{Token: react.ApplicationNameToken, Instance: service},
		{Token: react.ApplicationIdToken, Instance: id},
		{Token: react.ApplicationTagToken, Instance: tag},
	})
}

func text(value string) *string { return &value }

type fixture struct {
	clock         *testClock
	memory        *MemoryStore
	store         *failingStore
	first, second *Registry[platform]
}

func registries(t *testing.T) fixture {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	memory := &MemoryStore{Now: clock.Now}
	store := &failingStore{Store: memory}
	config := Config[platform]{Key: platformKey, Now: clock.Now}
	first, err := newRegistry(store, config, "token-ramp", text("ramp-a"), text("prod"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := newRegistry(store, config, "token-ramp", text("ramp-b"), nil)
	if err != nil {
		t.Fatal(err)
	}
	return fixture{clock: clock, memory: memory, store: store, first: first, second: second}
}

func TestLeaseRecordsItsHolderUnderTheKey(t *testing.T) {
	fixture := registries(t)
	ctx := context.Background()
	if _, err := fixture.first.Hold(ctx, ethereum); err != nil {
		t.Fatal(err)
	}
	holder, found, err := fixture.memory.Holder(ctx, ethereumKey)
	if err != nil || !found || holder.ApplicationID != "ramp-a" || holder.ApplicationTag != "prod" || holder.Service != "token-ramp" || !holder.Since.Equal(fixture.clock.Now()) {
		t.Fatalf("holder %+v found %v err %v", holder, found, err)
	}
	if _, err := newRegistry(fixture.memory, Config[platform]{Key: platformKey, TTL: time.Minute, Refresh: time.Minute}, "token-ramp", text("a"), nil); err == nil {
		t.Fatal("refresh not shorter than the TTL accepted")
	}
	if registry, err := newRegistry(nil, Config[platform]{Key: platformKey}, "token-ramp", text("a"), nil); err != nil || registry != nil {
		t.Fatalf("without a store the registry must be nil: %v %v", registry, err)
	}
	if _, err := newRegistry(fixture.memory, Config[platform]{}, "token-ramp", text("a"), nil); err == nil {
		t.Fatal("a registry without a key function was built")
	}
	if registry, err := newRegistry(fixture.memory, Config[platform]{Key: platformKey}, "token-ramp", nil, nil); err != nil || registry != nil {
		t.Fatalf("without an instance ID the registry must be nil: %v %v", registry, err)
	}
	if _, err := fixture.first.Hold(ctx, platform{}); err == nil {
		t.Fatal("key error ignored")
	}
}

func TestLeaseRefusesASecondInstanceOnTheSameResource(t *testing.T) {
	fixture := registries(t)
	first, second := fixture.first, fixture.second
	ctx := context.Background()
	if _, err := first.Hold(ctx, ethereum); err != nil {
		t.Fatal(err)
	}
	_, err := second.Hold(ctx, ethereum)
	var conflict *ConflictError[platform]
	if !errors.As(err, &conflict) || conflict.Holder.ApplicationID != "ramp-a" || conflict.Holder.ApplicationTag != "prod" || conflict.Key != ethereumKey {
		t.Fatalf("hold: %v", err)
	}
	if err = second.Check(ctx, []platform{base, ethereum}); !errors.As(err, &conflict) || conflict.Scope != ethereum {
		t.Fatalf("check: %v", err)
	}
	// Another resource is free, and the holder checks its own resources clean.
	if _, err = second.Hold(ctx, base); err != nil {
		t.Fatal(err)
	}
	if err = first.Check(ctx, []platform{ethereum}); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseIsReleasedOnlyByItsHolder(t *testing.T) {
	fixture := registries(t)
	first, second := fixture.first, fixture.second
	ctx := context.Background()
	held, err := first.Hold(ctx, ethereum)
	if err != nil {
		t.Fatal(err)
	}
	second.Release(ctx, ethereum)
	if _, found, _ := fixture.memory.Holder(ctx, ethereumKey); !found {
		t.Fatal("another instance removed the lease")
	}
	first.Close(ctx)
	if held.Err() == nil || len(fixture.memory.Keys()) != 0 {
		t.Fatalf("close kept %v", fixture.memory.Keys())
	}
	if _, err = second.Hold(ctx, ethereum); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseRefreshExtendsAndDetectsATakeover(t *testing.T) {
	fixture := registries(t)
	first, second := fixture.first, fixture.second
	ctx := context.Background()
	held, err := first.Hold(ctx, ethereum)
	if err != nil {
		t.Fatal(err)
	}
	since := fixture.clock.Now()
	fixture.clock.Advance(20 * time.Minute)
	first.RefreshAll(ctx, nil)
	fixture.clock.Advance(DefaultTTL - time.Second)
	holder, found, _ := fixture.memory.Holder(ctx, ethereumKey)
	if !found || !holder.Since.Equal(since) {
		t.Fatalf("refresh did not extend the lease or reset its start: %+v %v", holder, found)
	}
	// The lease expires unrefreshed and another instance takes it.
	fixture.clock.Advance(time.Second)
	if _, err = second.Hold(ctx, ethereum); err != nil {
		t.Fatal(err)
	}
	var lost []platform
	first.RefreshAll(ctx, func(scope platform, _ error) { lost = append(lost, scope) })
	if held.Err() == nil || len(lost) != 1 || lost[0] != ethereum || len(first.Held()) != 0 {
		t.Fatalf("takeover not detected: lost %v held %v", lost, first.Held())
	}
}

func TestLeaseSurvivesAnOutageUntilItWouldExpire(t *testing.T) {
	fixture := registries(t)
	first := fixture.first
	ctx := context.Background()
	held, err := first.Hold(ctx, ethereum)
	if err != nil {
		t.Fatal(err)
	}
	fixture.store.down = true
	first.RefreshAll(ctx, nil)
	if held.Err() != nil {
		t.Fatal("a failed refresh dropped a lease that has not expired")
	}
	fixture.clock.Advance(DefaultTTL)
	first.RefreshAll(ctx, nil)
	if held.Err() == nil {
		t.Fatal("an expired lease was kept")
	}
	if _, err = first.Hold(ctx, base); !errors.Is(err, ErrUnavailable) || !errors.Is(err, errDown) {
		t.Fatalf("hold during outage: %v", err)
	}
}

func TestLeaseRetainReleasesRemovedResources(t *testing.T) {
	fixture := registries(t)
	first := fixture.first
	ctx := context.Background()
	for _, scope := range []platform{ethereum, base} {
		if _, err := first.Hold(ctx, scope); err != nil {
			t.Fatal(err)
		}
	}
	first.Retain(ctx, []platform{base})
	if _, found, _ := fixture.memory.Holder(ctx, ethereumKey); found {
		t.Fatal("retain kept a removed resource's lease")
	}
	if held := first.Held(); len(held) != 1 || held[0] != base {
		t.Fatalf("held %v", held)
	}
}

func TestModuleProvidesTheRegistry(t *testing.T) {
	container := gioc.NewContainer()
	identity := gioc.NewModule("LeaseIdentity").Global().Provide(
		gioc.ValueProvider[Store](react.LeaseStoreToken, &MemoryStore{}, true),
		gioc.ValueProvider(react.ApplicationNameToken, "token-ramp", true),
		gioc.ValueProvider(react.ApplicationIdToken, text("ramp-a"), true),
		gioc.ValueProvider(react.ApplicationTagToken, (*string)(nil), true),
	)
	if err := container.AddModules(identity, Module(Config[platform]{Key: platformKey})); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	registry, err := gioc.Get[*Registry[platform]](container, react.LeaseRegistryToken)
	if err != nil || registry == nil || registry.Self().ApplicationID != "ramp-a" {
		t.Fatalf("registry %v: %v", registry, err)
	}
	if _, err = registry.Hold(context.Background(), ethereum); err != nil {
		t.Fatal(err)
	}
}

func TestNilRegistryGuardsNothing(t *testing.T) {
	var registry *Registry[platform]
	held, err := registry.Hold(context.Background(), ethereum)
	if err != nil || held.Err() != nil || registry.Check(context.Background(), []platform{ethereum}) != nil {
		t.Fatal("a nil registry refused a resource")
	}
	registry.Close(context.Background())
}

func TestLeaseEvictRemovesOnlyAnotherHolder(t *testing.T) {
	fixture := registries(t)
	first, second := fixture.first, fixture.second
	ctx := context.Background()
	if _, err := first.Hold(ctx, ethereum); err != nil {
		t.Fatal(err)
	}
	if removed, err := first.Evict(ctx, ethereum); err != nil || removed {
		t.Fatalf("evicted its own lease: %v %v", removed, err)
	}
	if removed, err := second.Evict(ctx, ethereum); err != nil || !removed || len(fixture.memory.Keys()) != 0 {
		t.Fatalf("evict: %v %v %v", removed, err, fixture.memory.Keys())
	}
	if _, err := second.Hold(ctx, ethereum); err != nil {
		t.Fatal(err)
	}
}
