package lease

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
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
	ILeaseStore
	down bool
}

var errDown = errors.New("down")

func (store *failingStore) Take(ctx context.Context, key string, holder Holder, ttl time.Duration) (bool, error) {
	if store.down {
		return false, errDown
	}
	return store.ILeaseStore.Take(ctx, key, holder, ttl)
}

func (store *failingStore) Holder(ctx context.Context, key string) (Holder, bool, error) {
	if store.down {
		return Holder{}, false, errDown
	}
	return store.ILeaseStore.Holder(ctx, key)
}

// newRegistry builds a registry as the container would.
func newRegistry(store ILeaseStore, options *RegisterOptions[platform], service string, id, tag *string) (*Registry[platform], error) {
	return NewRegistry[platform](gioc.Injections{
		{Token: react.LeaseStoreToken, Instance: store},
		{Token: react.LeaseConfigToken, Instance: options},
		{Token: react.ApplicationNameToken, Instance: service},
		{Token: react.ApplicationIdToken, Instance: id},
		{Token: react.ApplicationTagToken, Instance: tag},
	})
}

type fixture struct {
	clock         *testClock
	memory        *memoryStore
	store         *failingStore
	first, second *Registry[platform]
}

func registries(t *testing.T) fixture {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	memory := &memoryStore{Now: clock.Now}
	store := &failingStore{ILeaseStore: memory}
	options := Options[platform]().WithKey(platformKey).WithClock(clock.Now)
	first, err := newRegistry(store, options, "token-ramp", new("ramp-a"), new("prod"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := newRegistry(store, options, "token-ramp", new("ramp-b"), nil)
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
	if _, err := newRegistry(fixture.memory, Options[platform]().WithKey(platformKey).WithTTL(time.Minute).WithRefresh(time.Minute), "token-ramp", new("a"), nil); err == nil {
		t.Fatal("refresh not shorter than the TTL accepted")
	}
	if registry, err := newRegistry(nil, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil); err != nil || registry != nil {
		t.Fatalf("without a store the registry must be nil: %v %v", registry, err)
	}
	if _, err := newRegistry(fixture.memory, Options[platform](), "token-ramp", new("a"), nil); err == nil {
		t.Fatal("a registry without a key function was built")
	}
	if registry, err := newRegistry(fixture.memory, Options[platform]().WithKey(platformKey), "token-ramp", nil, nil); err != nil || registry != nil {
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
	if err := first.Close(ctx); err != nil {
		t.Fatal(err)
	}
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

func TestHoldDoesNotReturnAnExpiredHold(t *testing.T) {
	fixture := registries(t)
	ctx := t.Context()
	held, err := fixture.first.Hold(ctx, ethereum)
	if err != nil {
		t.Fatal(err)
	}
	fixture.store.down = true
	fixture.clock.Advance(DefaultTTL)
	fixture.store.down = false
	taken, err := fixture.second.Hold(ctx, ethereum)
	if err != nil {
		t.Fatalf("second instance hold of the expired lease: %v", err)
	}
	_, err = fixture.first.Hold(ctx, ethereum)
	if _, conflict := errors.AsType[*ConflictError[platform]](err); !conflict {
		t.Fatalf("hold of an expired hold another instance took: got %v, want a *ConflictError", err)
	}
	if held.Err() == nil {
		t.Fatal("the expired hold's context is still live")
	}
	if got := fixture.first.Held(); len(got) != 0 {
		t.Fatalf("held after expiry: got %v, want none", got)
	}
	if taken.Err() != nil {
		t.Fatal("the second instance lost the lease it took")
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
		gioc.ValueProvider[ILeaseStore](react.LeaseStoreToken, &memoryStore{}, true),
		gioc.ValueProvider(react.ApplicationNameToken, "token-ramp", true),
		gioc.ValueProvider(react.ApplicationIdToken, new("ramp-a"), true),
		gioc.ValueProvider(react.ApplicationTagToken, (*string)(nil), true),
	)
	if err := container.AddModules(identity, Register(Options[platform]().WithKey(platformKey))); err != nil {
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
	if err := registry.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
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

func TestOptionsSetTheTimingsAndKeepTheDefaultsOtherwise(t *testing.T) {
	custom := Options[platform]().WithKey(platformKey).WithTTL(time.Hour).WithRefresh(time.Minute).WithCallTimeout(time.Second)
	registry, err := newRegistry(&memoryStore{}, custom, "token-ramp", new("a"), nil)
	if err != nil || registry.ttl != time.Hour || registry.refresh != time.Minute || registry.timeout != time.Second {
		t.Fatalf("custom registry = %+v, %v", registry, err)
	}
	registry, err = newRegistry(&memoryStore{}, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil)
	if err != nil || registry.ttl != DefaultTTL || registry.refresh != DefaultRefresh || registry.timeout != DefaultCallTimeout {
		t.Fatalf("default registry = %+v, %v", registry, err)
	}
}

// hookedStore runs beforeTake before every Take and can fail every Drop.
type hookedStore struct {
	ILeaseStore
	beforeTake func()
	failDrop   bool
	failTake   bool
	takes      int
}

func (store *hookedStore) Take(ctx context.Context, key string, holder Holder, ttl time.Duration) (bool, error) {
	if store.beforeTake != nil {
		store.beforeTake()
	}
	store.takes++
	if store.failTake {
		return false, errDown
	}
	taken, err := store.ILeaseStore.Take(ctx, key, holder, ttl)
	return taken, err
}

func (store *hookedStore) Drop(ctx context.Context, key, applicationID string) (bool, error) {
	if store.failDrop {
		return false, errDown
	}
	return store.ILeaseStore.Drop(ctx, key, applicationID)
}

func TestReleaseReportsAnUnreachableStoreButStopsHolding(t *testing.T) {
	store := &hookedStore{ILeaseStore: &memoryStore{}}
	registry, err := newRegistry(store, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = registry.Hold(t.Context(), ethereum); err != nil {
		t.Fatal(err)
	}
	store.failDrop = true
	if err = registry.Close(t.Context()); !errors.Is(err, ErrUnavailable) || !errors.Is(err, errDown) {
		t.Fatalf("close = %v", err)
	}
	if held := registry.Held(); len(held) != 0 {
		t.Fatalf("still held: %v", held)
	}
}

func TestANilRegistryAnswersEveryMethod(t *testing.T) {
	var registry *Registry[platform]
	if _, err := registry.Key(ethereum); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("key = %v", err)
	}
	if registry.TTL() != 0 || registry.Self() != (Holder{}) {
		t.Fatal("a nil registry reported a TTL or an identity")
	}
	if registry.Release(t.Context(), ethereum) != nil || registry.Close(t.Context()) != nil || registry.Retain(t.Context(), nil) != nil {
		t.Fatal("a nil registry failed to release")
	}
}

func TestRefreshMustBeShorterThanTheTTLNamesBothValues(t *testing.T) {
	_, err := newRegistry(&memoryStore{}, Options[platform]().WithKey(platformKey).WithTTL(time.Minute), "token-ramp", new("a"), nil)
	if err == nil || !strings.Contains(err.Error(), "10m0s") || !strings.Contains(err.Error(), "1m0s") {
		t.Fatalf("error = %v", err)
	}
}

func TestModuleUsesTheApplicationIdentity(t *testing.T) {
	store := gioc.NewModule("Store").Global().Provide(gioc.ValueProvider[ILeaseStore](react.LeaseStoreToken, &memoryStore{}, true))
	build := func(options *application.RegisterOptions) error {
		container := gioc.NewContainer()
		if err := container.AddModules(application.Register(options), store, Register(Options[platform]().WithKey(platformKey))); err != nil {
			return err
		}
		return container.Run()
	}
	if err := build(application.Options().WithName("token-ramp").WithId("a").WithTag("prod")); err != nil {
		t.Fatalf("with an ID and a tag = %v", err)
	}
	if err := build(application.Options().WithName("token-ramp")); err != nil {
		t.Fatalf("with a generated ID and tag = %v", err)
	}
}

func TestRefreshAllAsksAnUnreachableStoreOnlyOncePerPass(t *testing.T) {
	store := &hookedStore{ILeaseStore: &memoryStore{}}
	registry, err := newRegistry(store, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, scope := range []platform{ethereum, {Name: "solana", ChainID: 2}, {Name: "base", ChainID: 3}} {
		if _, err = registry.Hold(t.Context(), scope); err != nil {
			t.Fatal(err)
		}
	}
	store.takes, store.failTake = 0, true
	if registry.RefreshAll(t.Context(), nil); store.takes != 1 {
		t.Fatalf("refresh made %d store calls, want one", store.takes)
	}
	if len(registry.Held()) != 3 {
		t.Fatal("leases were lost before they expired")
	}
}

func TestAStoreOfTheWrongTypeFailsInsteadOfGuardingNothing(t *testing.T) {
	_, err := NewRegistry[platform](gioc.Injections{
		{Token: react.LeaseStoreToken, Instance: "not a store"},
		{Token: react.LeaseConfigToken, Instance: Options[platform]().WithKey(platformKey)},
		{Token: react.ApplicationNameToken, Instance: "token-ramp"},
		{Token: react.ApplicationIdToken, Instance: new("a")},
		{Token: react.ApplicationTagToken, Instance: (*string)(nil)},
	})
	if !errors.Is(err, ErrOptions) {
		t.Fatalf("error = %v", err)
	}
}

func TestATypedNilStoreGuardsNothing(t *testing.T) {
	registry, err := newRegistry((*memoryStore)(nil), Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil)
	if err != nil || registry != nil {
		t.Fatalf("registry = %v, %v; want nil, nil", registry, err)
	}
}

// releaseDuringTake makes the next Take start a Release of scope and wait until
// that Release is queued behind the running call before the store applies it.
// It returns a wait for the Release.
func releaseDuringTake(t *testing.T, registry *Registry[platform], store *hookedStore, scope platform) func() {
	t.Helper()
	key, err := registry.Key(scope)
	if err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	store.beforeTake = func() {
		store.beforeTake = nil
		group.Go(func() {
			if err := registry.Release(t.Context(), scope); err != nil {
				t.Error(err)
			}
		})
		for waiting := false; !waiting; runtime.Gosched() {
			registry.mu.Lock()
			waiting = registry.keys[key] != nil && registry.keys[key].users == 2
			registry.mu.Unlock()
		}
	}
	return group.Wait
}

func TestAReleaseDuringHoldRunsAfterItAndLeavesNoLease(t *testing.T) {
	memory := &memoryStore{}
	store := &hookedStore{ILeaseStore: memory}
	registry, err := newRegistry(store, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil)
	if err != nil {
		t.Fatal(err)
	}
	wait := releaseDuringTake(t, registry, store, ethereum)
	held, err := registry.Hold(t.Context(), ethereum)
	if err != nil {
		t.Fatal(err)
	}
	wait()
	if held.Err() == nil || len(registry.Held()) != 0 || len(memory.Keys()) != 0 {
		t.Fatalf("after the release: hold open %v, held %v, stored %v", held.Err() == nil, registry.Held(), memory.Keys())
	}
}

func TestAReleaseDuringARefreshRunsAfterItAndLeavesNoLease(t *testing.T) {
	memory := &memoryStore{}
	store := &hookedStore{ILeaseStore: memory}
	registry, err := newRegistry(store, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = registry.Hold(t.Context(), ethereum); err != nil {
		t.Fatal(err)
	}
	wait := releaseDuringTake(t, registry, store, ethereum)
	registry.RefreshAll(t.Context(), nil)
	wait()
	if len(registry.Held()) != 0 || len(memory.Keys()) != 0 {
		t.Fatalf("held %v, stored %v; want none", registry.Held(), memory.Keys())
	}
}

func TestKeyLocksAreForgottenAfterUse(t *testing.T) {
	registry, err := newRegistry(&memoryStore{}, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err = registry.Hold(t.Context(), ethereum); err != nil {
			t.Fatal(err)
		}
		registry.RefreshAll(t.Context(), nil)
		if err = registry.Release(t.Context(), ethereum); err != nil {
			t.Fatal(err)
		}
	}
	if len(registry.keys) != 0 {
		t.Fatalf("key locks = %v, want none", registry.keys)
	}
}
