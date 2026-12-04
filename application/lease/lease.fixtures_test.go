package lease

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/0x626f/react"
)

// memoryStore keeps leases in process memory for tests. Leases expire by Now,
// which defaults to time.Now.
type memoryStore struct {
	Now func() time.Time

	mu     sync.Mutex
	leases map[string]memoryLease
	// fences is the last Fence issued per key; it outlives the leases.
	fences map[string]uint64
}

type memoryLease struct {
	holder  Holder
	expires time.Time
}

var _ IStore = (*memoryStore)(nil)

func (store *memoryStore) now() time.Time {
	if store.Now == nil {
		return time.Now()
	}
	return store.Now()
}

// live returns the unexpired lease of key; the caller holds mu.
func (store *memoryStore) live(key string) (memoryLease, bool) {
	lease, found := store.leases[key]
	if found && !store.now().Before(lease.expires) {
		delete(store.leases, key)
		return memoryLease{}, false
	}
	return lease, found
}

func (store *memoryStore) Take(_ context.Context, key string, holder Holder, ttl time.Duration) (Holder, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.leases == nil {
		store.leases, store.fences = map[string]memoryLease{}, map[string]uint64{}
	}
	current, found := store.live(key)
	if found && current.holder.ApplicationID != holder.ApplicationID {
		return Holder{}, false, nil
	}
	if found {
		current.holder.ApplicationTag = holder.ApplicationTag
		holder = current.holder
	} else {
		store.fences[key]++
		holder.Fence = store.fences[key]
	}
	store.leases[key] = memoryLease{holder: holder, expires: store.now().Add(ttl)}
	return holder, true, nil
}

func (store *memoryStore) Holder(_ context.Context, key string) (Holder, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	current, found := store.live(key)
	return current.holder, found, nil
}

func (store *memoryStore) Drop(_ context.Context, key, applicationID string) (bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	current, found := store.live(key)
	if !found || current.holder.ApplicationID != applicationID {
		return false, nil
	}
	delete(store.leases, key)
	return true, nil
}

// Keys lists the unexpired lease keys.
func (store *memoryStore) Keys() []string {
	store.mu.Lock()
	defer store.mu.Unlock()
	keys := []string{}
	for key := range store.leases {
		if _, found := store.live(key); found {
			keys = append(keys, key)
		}
	}
	return keys
}

// fakeLifecycle is a react.ILifecycle whose Shutdown runs the close hooks
// newest first, then ends its context.
type fakeLifecycle struct {
	ctx    context.Context
	cancel context.CancelFunc
	hooks  []func()
}

var _ react.ILifecycle = (*fakeLifecycle)(nil)

func newFakeLifecycle(parent context.Context) *fakeLifecycle {
	ctx, cancel := context.WithCancel(parent)
	return &fakeLifecycle{ctx: ctx, cancel: cancel}
}

func (lifecycle *fakeLifecycle) Await()              { <-lifecycle.ctx.Done() }
func (lifecycle *fakeLifecycle) AddHook(hook func()) { lifecycle.hooks = append(lifecycle.hooks, hook) }
func (lifecycle *fakeLifecycle) AddPreShutdownHook(hook func()) {
	lifecycle.hooks = append(lifecycle.hooks, hook)
}
func (lifecycle *fakeLifecycle) DeriveContext() (context.Context, context.CancelFunc) {
	return context.WithCancel(lifecycle.ctx)
}

func (lifecycle *fakeLifecycle) Shutdown() error {
	for _, hook := range slices.Backward(lifecycle.hooks) {
		hook()
	}
	lifecycle.cancel()
	return nil
}
