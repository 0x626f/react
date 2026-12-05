package lease

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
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
	IStore
	down bool
}

var errDown = errors.New("down")

func (store *failingStore) Take(ctx context.Context, key string, holder Holder, ttl time.Duration) (Holder, bool, error) {
	if store.down {
		return Holder{}, false, errDown
	}
	return store.IStore.Take(ctx, key, holder, ttl)
}

func (store *failingStore) Holder(ctx context.Context, key string) (Holder, bool, error) {
	if store.down {
		return Holder{}, false, errDown
	}
	return store.IStore.Holder(ctx, key)
}

// newRegistry builds a registry with Config() as the container would.
func newRegistry(store IStore, options *RegisterOptions[platform], service string, id, tag *string) (*Registry[platform], error) {
	return NewRegistry[platform](gioc.Injections{
		{Token: react.LeaseStoreToken, Instance: store},
		{Token: react.LeaseOptionsToken, Instance: options},
		{Token: ConfigToken, Instance: Config()},
		{Token: react.ApplicationNameToken, Instance: service},
		{Token: react.ApplicationIdToken, Instance: id},
		{Token: react.ApplicationTagToken, Instance: tag},
	})
}

// configuredRegistry builds, as the container would, a registry of
// platformKey whose Configuration is config.
func configuredRegistry(store IStore, config *Configuration) (*Registry[platform], error) {
	return NewRegistry[platform](gioc.Injections{
		{Token: react.LeaseStoreToken, Instance: store},
		{Token: react.LeaseOptionsToken, Instance: Options[platform]().WithKey(platformKey)},
		{Token: react.ApplicationNameToken, Instance: "token-ramp"},
		{Token: react.ApplicationIdToken, Instance: new("a")},
		{Token: react.ApplicationTagToken, Instance: (*string)(nil)},
		{Token: ConfigToken, Instance: config},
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
	store := &failingStore{IStore: memory}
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
	if _, err := configuredRegistry(fixture.memory, Config().WithTTL(time.Minute).WithRefresh(time.Minute)); !errors.Is(err, ErrInvalid) {
		t.Fatal("refresh not shorter than the TTL accepted")
	}
	if _, err := newRegistry(nil, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("without a store = %v, want ErrInvalid", err)
	}
	if _, err := newRegistry(fixture.memory, Options[platform](), "token-ramp", new("a"), nil); err == nil {
		t.Fatal("a registry without a key function was built")
	}
	for _, id := range []*string{nil, new("")} {
		if _, err := newRegistry(fixture.memory, Options[platform]().WithKey(platformKey), "token-ramp", id, nil); !errors.Is(err, ErrInvalid) {
			t.Fatalf("without an instance ID = %v, want ErrInvalid", err)
		}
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
		gioc.ValueProvider[IStore](react.LeaseStoreToken, &memoryStore{}, true),
		gioc.ValueProvider(react.ApplicationNameToken, "token-ramp", true),
		gioc.ValueProvider(react.ApplicationIdToken, new("ramp-a"), true),
		gioc.ValueProvider(react.ApplicationTagToken, (*string)(nil), true),
		ProvideConfig(Config()),
	)
	if err := container.AddModules(identity, Register(Options[platform]().WithKey(platformKey).WithLifecycle(false))); err != nil {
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

func TestANilRegistryRefusesEveryResource(t *testing.T) {
	var registry *Registry[platform]
	if held, err := registry.Hold(t.Context(), ethereum); !errors.Is(err, ErrUnavailable) || held != nil {
		t.Fatalf("hold = %v, %v; want ErrUnavailable", held, err)
	}
	if err := registry.Check(t.Context(), []platform{ethereum}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("check = %v, want ErrUnavailable", err)
	}
	if _, _, err := registry.Holder(t.Context(), ethereum); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("holder = %v, want ErrUnavailable", err)
	}
	if _, err := registry.Evict(t.Context(), ethereum); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("evict = %v, want ErrUnavailable", err)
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

func TestTheConfigurationSetsTheTimingsAndAZeroFieldTakesItsDefault(t *testing.T) {
	registry, err := configuredRegistry(&memoryStore{}, Config().WithTTL(time.Hour).WithRefresh(time.Minute).WithCallTimeout(time.Second))
	if err != nil || registry.ttl != time.Hour || registry.refresh != time.Minute || registry.timeout != time.Second {
		t.Fatalf("custom registry = %+v, %v", registry, err)
	}
	for label, config := range map[string]*Configuration{"defaults": Config(), "zero": {}} {
		registry, err = configuredRegistry(&memoryStore{}, config)
		if err != nil || registry.ttl != DefaultTTL || registry.refresh != DefaultRefresh || registry.timeout != DefaultCallTimeout {
			t.Fatalf("%s: registry = %+v, %v, want the defaults", label, registry, err)
		}
	}
	if _, err = configuredRegistry(&memoryStore{}, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a nil configuration = %v, want ErrInvalid", err)
	}
}

// hookedStore runs beforeTake before every Take, can fail every Take or Drop,
// and counts both.
type hookedStore struct {
	IStore
	beforeTake func()
	failDrop   bool
	failTake   bool
	takes      int
	drops      int
}

func (store *hookedStore) Take(ctx context.Context, key string, holder Holder, ttl time.Duration) (Holder, bool, error) {
	if store.beforeTake != nil {
		store.beforeTake()
	}
	store.takes++
	if store.failTake {
		return Holder{}, false, errDown
	}
	return store.IStore.Take(ctx, key, holder, ttl)
}

func (store *hookedStore) Drop(ctx context.Context, key, applicationID string) (bool, error) {
	store.drops++
	if store.failDrop {
		return false, errDown
	}
	return store.IStore.Drop(ctx, key, applicationID)
}

func TestReleaseReportsAnUnreachableStoreButStopsHolding(t *testing.T) {
	store := &hookedStore{IStore: &memoryStore{}}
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
	_, err := configuredRegistry(&memoryStore{}, Config().WithTTL(time.Minute).WithRefresh(0))
	if err == nil || !strings.Contains(err.Error(), "10m0s") || !strings.Contains(err.Error(), "1m0s") {
		t.Fatalf("error = %v", err)
	}
}

func TestModuleUsesTheApplicationIdentity(t *testing.T) {
	store := gioc.NewModule("Store").Global().Provide(
		gioc.ValueProvider[IStore](react.LeaseStoreToken, &memoryStore{}, true),
		ProvideConfig(Config()),
	)
	build := func(config *application.Configuration) (Holder, error) {
		identity := gioc.NewModule("Identity").Global().Provide(application.ProvideConfig(config))
		app := application.Register(application.Options().WithContext(t.Context()))
		container := gioc.NewContainer()
		if err := container.AddModules(app, identity, store, Register(Options[platform]().WithKey(platformKey))); err != nil {
			return Holder{}, err
		}
		if err := container.Run(); err != nil {
			return Holder{}, err
		}
		registry, err := gioc.Get[*Registry[platform]](container, react.LeaseRegistryToken)
		return registry.Self(), err
	}
	if self, err := build(application.Config().WithName("token-ramp").WithId("a").WithTag("prod")); err != nil || self.ApplicationID != "a" || self.ApplicationTag != "prod" {
		t.Fatalf("with an ID and a tag = %+v, %v", self, err)
	}
	if self, err := build(application.Config().WithName("token-ramp")); err != nil || !strings.HasPrefix(self.ApplicationID, application.GeneratedIdPrefix) {
		t.Fatalf("with a generated ID and tag = %+v, %v", self, err)
	}
}

func TestRefreshAllAsksAnUnreachableStoreOnlyOncePerPass(t *testing.T) {
	store := &hookedStore{IStore: &memoryStore{}}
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

func TestCloseAsksAnUnreachableStoreOnlyOnce(t *testing.T) {
	store := &hookedStore{IStore: &memoryStore{}}
	registry, err := newRegistry(store, Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, scope := range []platform{ethereum, {Name: "solana", ChainID: 2}, {Name: "base", ChainID: 3}} {
		if _, err = registry.Hold(t.Context(), scope); err != nil {
			t.Fatal(err)
		}
	}
	store.failDrop = true
	if err = registry.Close(t.Context()); !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "2 more leases") {
		t.Fatalf("close = %v, want ErrUnavailable counting 2 more leases", err)
	}
	if store.drops != 1 {
		t.Fatalf("close made %d store calls, want one", store.drops)
	}
	if held := registry.Held(); len(held) != 0 {
		t.Fatalf("still held: %v", held)
	}
}

func TestAStoreOfTheWrongTypeFailsInsteadOfGuardingNothing(t *testing.T) {
	_, err := NewRegistry[platform](gioc.Injections{
		{Token: react.LeaseStoreToken, Instance: "not a store"},
		{Token: react.LeaseOptionsToken, Instance: Options[platform]().WithKey(platformKey)},
		{Token: ConfigToken, Instance: Config()},
		{Token: react.ApplicationNameToken, Instance: "token-ramp"},
		{Token: react.ApplicationIdToken, Instance: new("a")},
		{Token: react.ApplicationTagToken, Instance: (*string)(nil)},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("error = %v", err)
	}
}

func TestATypedNilStoreFailsInsteadOfGuardingNothing(t *testing.T) {
	if _, err := newRegistry((*memoryStore)(nil), Options[platform]().WithKey(platformKey), "token-ramp", new("a"), nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("error = %v, want ErrInvalid", err)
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
	store := &hookedStore{IStore: memory}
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
	store := &hookedStore{IStore: memory}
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

// plainRegistry builds a registry on memory with the default clock, which a
// synctest bubble fakes.
func plainRegistry(t *testing.T, memory *memoryStore, id string) *Registry[platform] {
	t.Helper()
	registry, err := newRegistry(memory, Options[platform]().WithKey(platformKey), "token-ramp", new(id), nil)
	if err != nil {
		t.Fatal(err)
	}
	return registry
}

func TestALeaseContextEndsAtItsDeadlineWithoutARefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		memory := &memoryStore{}
		registry := plainRegistry(t, memory, "a")
		held, err := registry.Hold(t.Context(), ethereum)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(DefaultTTL - time.Second)
		if held.Err() != nil {
			t.Fatal("the lease context ended before its deadline")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if !errors.Is(context.Cause(held), ErrExpired) {
			t.Fatalf("cause = %v, want ErrExpired", context.Cause(held))
		}
		again, err := registry.Hold(t.Context(), ethereum)
		if err != nil || again.Err() != nil {
			t.Fatalf("hold after the deadline = %v, %v; want a new live lease", again, err)
		}
		if fence, _ := FenceOf(again); fence != 2 {
			t.Fatalf("fence after the deadline = %d, want 2", fence)
		}
		_ = registry.Close(t.Context())
	})
}

func TestARefreshPushesTheLeaseDeadlineForward(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := plainRegistry(t, &memoryStore{}, "a")
		held, err := registry.Hold(t.Context(), ethereum)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(DefaultRefresh)
		registry.RefreshAll(t.Context(), nil)
		time.Sleep(DefaultTTL - time.Second)
		if held.Err() != nil {
			t.Fatalf("the refreshed lease ended early: %v", context.Cause(held))
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if !errors.Is(context.Cause(held), ErrExpired) {
			t.Fatalf("cause = %v, want ErrExpired", context.Cause(held))
		}
		var lost []error
		registry.RefreshAll(t.Context(), func(_ platform, reason error) { lost = append(lost, reason) })
		if len(lost) != 1 || !errors.Is(lost[0], ErrExpired) || len(registry.Held()) != 0 {
			t.Fatalf("refresh after the deadline lost %v, held %v; want one ErrExpired and none held", lost, registry.Held())
		}
	})
}

func TestFenceGrowsWithEachNewLeaseAndIsKeptOnRefresh(t *testing.T) {
	fixture := registries(t)
	ctx := t.Context()
	held, err := fixture.first.Hold(ctx, ethereum)
	if err != nil {
		t.Fatal(err)
	}
	derived, cancel := context.WithCancel(held)
	defer cancel()
	if fence, ok := FenceOf(derived); !ok || fence != 1 {
		t.Fatalf("first fence = %d, %v; want 1", fence, ok)
	}
	fixture.first.RefreshAll(ctx, nil)
	if holder, _, _ := fixture.memory.Holder(ctx, ethereumKey); holder.Fence != 1 || held.Err() != nil {
		t.Fatalf("after a refresh the fence is %d, hold ended %v; want 1 and live", holder.Fence, held.Err())
	}
	if err = fixture.first.Release(ctx, ethereum); err != nil {
		t.Fatal(err)
	}
	taken, err := fixture.second.Hold(ctx, ethereum)
	if err != nil {
		t.Fatal(err)
	}
	if fence, _ := FenceOf(taken); fence != 2 {
		t.Fatalf("fence of the next holder = %d, want 2", fence)
	}
	if _, ok := FenceOf(ctx); ok {
		t.Fatal("a context that is not a lease reported a fence")
	}
}

func TestALeaseTheStoreIssuedAgainEndsTheHold(t *testing.T) {
	fixture := registries(t)
	ctx := t.Context()
	held, err := fixture.first.Hold(ctx, ethereum)
	if err != nil {
		t.Fatal(err)
	}
	// The store loses the lease, as after a restart.
	if _, err = fixture.memory.Drop(ctx, ethereumKey, "ramp-a"); err != nil {
		t.Fatal(err)
	}
	var lost []error
	fixture.first.RefreshAll(ctx, func(_ platform, reason error) { lost = append(lost, reason) })
	if len(lost) != 1 || !errors.Is(lost[0], ErrExpired) || !errors.Is(context.Cause(held), ErrExpired) {
		t.Fatalf("lost %v, cause %v; want ErrExpired", lost, context.Cause(held))
	}
	if keys := fixture.memory.Keys(); len(keys) != 0 {
		t.Fatalf("the lease issued again was kept: %v", keys)
	}
	taken, err := fixture.second.Hold(ctx, ethereum)
	if fence, _ := FenceOf(taken); err != nil || fence != 3 {
		t.Fatalf("next hold = fence %d, %v; want 3", fence, err)
	}
}
