package lease

import (
	"context"
	"sync"
	"time"
)

// MemoryStore keeps leases in process memory: the store of a single instance,
// or of tests. Leases expire by Now, which defaults to time.Now.
type MemoryStore struct {
	Now func() time.Time

	mu     sync.Mutex
	leases map[string]memoryLease
}

type memoryLease struct {
	holder  Holder
	expires time.Time
}

var _ Store = (*MemoryStore)(nil)

func (store *MemoryStore) now() time.Time {
	if store.Now == nil {
		return time.Now()
	}
	return store.Now()
}

// live returns the unexpired lease of key; the caller holds mu.
func (store *MemoryStore) live(key string) (memoryLease, bool) {
	lease, found := store.leases[key]
	if found && !store.now().Before(lease.expires) {
		delete(store.leases, key)
		return memoryLease{}, false
	}
	return lease, found
}

func (store *MemoryStore) Take(_ context.Context, key string, holder Holder, ttl time.Duration) (bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.leases == nil {
		store.leases = map[string]memoryLease{}
	}
	current, found := store.live(key)
	if found && current.holder.ApplicationID != holder.ApplicationID {
		return false, nil
	}
	if found {
		current.holder.ApplicationTag = holder.ApplicationTag
		holder = current.holder
	}
	store.leases[key] = memoryLease{holder: holder, expires: store.now().Add(ttl)}
	return true, nil
}

func (store *MemoryStore) Holder(_ context.Context, key string) (Holder, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	current, found := store.live(key)
	return current.holder, found, nil
}

func (store *MemoryStore) Drop(_ context.Context, key, applicationID string) (bool, error) {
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
func (store *MemoryStore) Keys() []string {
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
