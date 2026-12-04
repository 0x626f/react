package lease

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Registry holds this instance's leases. A nil Registry guards nothing: every
// resource is available, which is the behavior without a shared store.
type Registry[S comparable] struct {
	store   ILeaseStore
	key     func(S) (string, error)
	self    Holder
	ttl     time.Duration
	refresh time.Duration
	timeout time.Duration
	now     func() time.Time

	// mu guards holds and keys; it is never held across a store call.
	mu    sync.Mutex
	holds map[string]*hold[S]
	// keys serializes the store calls of each key, so a Hold, Release or
	// refresh of one key never interleaves with another of the same key. An
	// entry exists only while a call uses it.
	keys map[string]*keyLock
}

// keyLock serializes the store calls of one key; users counts the calls that
// hold or wait for it.
type keyLock struct {
	sync.Mutex
	users int
}

// hold is one held resource. ctx ends when the lease is lost or released.
type hold[S comparable] struct {
	scope   S
	ctx     context.Context
	cancel  context.CancelFunc
	expires time.Time
}

// RegistryInjections are the dependencies of a Registry: its ILeaseStore and
// RegisterOptions, and the application's name, instance ID and tag. Every one is
// required; application.Register always provides the ID and tag, generating
// them when they are not set.
var RegistryInjections = gioc.Inject(react.LeaseStoreToken, react.LeaseConfigToken, react.ApplicationNameToken, react.ApplicationIdToken, react.ApplicationTagToken)

// NewRegistry builds the registry of this application instance. Invalid
// RegisterOptions fail with ErrOptions, and a store that is not an ILeaseStore fails,
// before anything else is checked. An empty instance ID or a nil store
// (react.LeaseStoreToken resolves nil) then gives a nil Registry, which guards
// nothing.
func NewRegistry[S comparable](injections gioc.Injections) (*Registry[S], error) {
	injections.Require(RegistryInjections...)
	configured := gioc.MustResolve[*RegisterOptions[S]](react.LeaseConfigToken, injections)
	service := gioc.MustResolve[string](react.ApplicationNameToken, injections)
	options, err := configured.resolved()
	if err == nil && service == "" {
		err = fmt.Errorf("%w: the application name is required", ErrOptions)
	}
	if err != nil {
		return nil, err
	}
	stored, err := injections.Resolve(react.LeaseStoreToken)
	if err != nil {
		return nil, err
	}
	var store ILeaseStore
	if !react.IsNil(stored) {
		var ok bool
		if store, ok = stored.(ILeaseStore); !ok {
			return nil, fmt.Errorf("%w: %s provides %T, not an ILeaseStore", ErrOptions, react.LeaseStoreToken, stored)
		}
	}
	id := gioc.MustResolve[*string](react.ApplicationIdToken, injections)
	if store == nil || id == nil || *id == "" {
		// Without a shared store (for example without Redis) nothing is guarded.
		return nil, nil
	}
	tag := ""
	if value := gioc.MustResolve[*string](react.ApplicationTagToken, injections); value != nil {
		tag = *value
	}
	return &Registry[S]{
		store: store, key: options.key, ttl: options.ttl, refresh: options.refresh, timeout: options.callTimeout, now: options.now,
		self:  Holder{Service: service, ApplicationID: *id, ApplicationTag: tag},
		holds: map[string]*hold[S]{},
		keys:  map[string]*keyLock{},
	}, nil
}

// Key is the store key of a resource's lease.
func (registry *Registry[S]) Key(scope S) (string, error) {
	if registry == nil {
		return "", ErrUnavailable
	}
	return registry.key(scope)
}

// take creates the lease or extends this instance's own; it reports false when
// another instance holds it. A missing key (expired, or the store restarted)
// is taken again, so a holder that only missed refreshes keeps its resource.
func (registry *Registry[S]) take(ctx context.Context, key string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, registry.timeout)
	defer cancel()
	holder := registry.self
	holder.Since = registry.now().UTC().Truncate(time.Second)
	taken, err := registry.store.Take(ctx, key, holder, registry.ttl)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return taken, nil
}

func (registry *Registry[S]) holder(ctx context.Context, key string) (Holder, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, registry.timeout)
	defer cancel()
	holder, found, err := registry.store.Holder(ctx, key)
	if err != nil {
		return Holder{}, false, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return holder, found && holder.ApplicationID != "", nil
}

// Holder reads who holds a resource; found is false when nobody does.
func (registry *Registry[S]) Holder(ctx context.Context, scope S) (Holder, bool, error) {
	if registry == nil {
		return Holder{}, false, nil
	}
	key, err := registry.Key(scope)
	if err != nil {
		return Holder{}, false, err
	}
	return registry.holder(ctx, key)
}

// Check reports the first of scopes held by another instance as a
// *ConflictError, without taking anything, so a duplicate can be refused
// before a configuration is applied.
func (registry *Registry[S]) Check(ctx context.Context, scopes []S) error {
	if registry == nil {
		return nil
	}
	for _, scope := range scopes {
		key, err := registry.Key(scope)
		if err != nil {
			return err
		}
		holder, found, err := registry.holder(ctx, key)
		if err != nil {
			return err
		}
		if found && holder.ApplicationID != registry.self.ApplicationID {
			return &ConflictError[S]{Scope: scope, Key: key, Holder: holder}
		}
	}
	return nil
}

// Hold takes a resource's lease, or returns the one already held. A held lease
// whose deadline has passed is never returned: its context ends and the lease
// is taken again. The returned context ends when the lease is lost (another
// instance took it, or it expired unrefreshed) or released; work on the
// resource must stop with it. Another holder is reported as a *ConflictError.
// Hold, Release and the refresh of one resource run one at a time.
func (registry *Registry[S]) Hold(ctx context.Context, scope S) (context.Context, error) {
	if registry == nil {
		return context.Background(), nil
	}
	key, err := registry.Key(scope)
	if err != nil {
		return nil, err
	}
	defer registry.lock(key)()
	started := registry.now()
	registry.mu.Lock()
	current := registry.holds[key]
	if current != nil && !started.Before(current.expires) {
		// Expired unrefreshed: another instance may hold the lease already,
		// so the hold ends now rather than at the next refresh pass.
		current.cancel()
		delete(registry.holds, key)
		current = nil
	}
	registry.mu.Unlock()
	if current != nil && current.ctx.Err() == nil {
		return current.ctx, nil
	}
	taken, err := registry.take(ctx, key)
	if err != nil {
		return nil, err
	}
	if !taken {
		holder, found, err := registry.holder(ctx, key)
		if err != nil {
			return nil, err
		}
		if !found {
			// Released between the two calls; the next attempt takes it.
			return nil, fmt.Errorf("%w: lease released while reading its holder", ErrUnavailable)
		}
		return nil, &ConflictError[S]{Scope: scope, Key: key, Holder: holder}
	}
	leaseCtx, cancel := context.WithCancel(context.Background())
	registry.mu.Lock()
	registry.holds[key] = &hold[S]{scope: scope, ctx: leaseCtx, cancel: cancel, expires: started.Add(registry.ttl)}
	registry.mu.Unlock()
	return leaseCtx, nil
}

// lock serializes the store calls of key and returns its unlock.
func (registry *Registry[S]) lock(key string) func() {
	registry.mu.Lock()
	current := registry.keys[key]
	if current == nil {
		current = &keyLock{}
		registry.keys[key] = current
	}
	current.users++
	registry.mu.Unlock()
	current.Lock()
	return func() {
		current.Unlock()
		registry.mu.Lock()
		defer registry.mu.Unlock()
		if current.users--; current.users == 0 {
			delete(registry.keys, key)
		}
	}
}

// Held lists the resources this instance holds, in key order.
func (registry *Registry[S]) Held() []S {
	if registry == nil {
		return nil
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	keys := slices.Sorted(maps.Keys(registry.holds))
	result := make([]S, 0, len(keys))
	for _, key := range keys {
		result = append(result, registry.holds[key].scope)
	}
	return result
}

// Retain releases every held resource not in scopes, such as resources a new
// configuration no longer serves. It returns the joined Release failures.
func (registry *Registry[S]) Retain(ctx context.Context, scopes []S) error {
	if registry == nil {
		return nil
	}
	var failures []error
	for _, scope := range registry.Held() {
		if !slices.Contains(scopes, scope) {
			failures = append(failures, registry.Release(ctx, scope))
		}
	}
	return errors.Join(failures...)
}

// Release frees a resource this instance holds; another instance's lease is
// never removed. The resource is no longer held when Release returns, even
// when the store cannot be reached; the error, which wraps ErrUnavailable,
// says the lease may then stay in the store until its TTL ends.
func (registry *Registry[S]) Release(ctx context.Context, scope S) error {
	if registry == nil {
		return nil
	}
	key, err := registry.Key(scope)
	if err != nil {
		return err
	}
	defer registry.lock(key)()
	registry.mu.Lock()
	current := registry.holds[key]
	delete(registry.holds, key)
	registry.mu.Unlock()
	if current != nil {
		current.cancel()
	}
	return registry.drop(ctx, key)
}

// drop removes this instance's lease of key from the store.
func (registry *Registry[S]) drop(ctx context.Context, key string) error {
	ctx, cancel := context.WithTimeout(ctx, registry.timeout)
	defer cancel()
	if _, err := registry.store.Drop(ctx, key, registry.self.ApplicationID); err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return nil
}

// Evict removes another instance's lease of a resource, for a holder known to
// be gone (crashed before releasing it). This instance's own lease is kept;
// it reports whether a lease was removed.
func (registry *Registry[S]) Evict(ctx context.Context, scope S) (bool, error) {
	if registry == nil {
		return false, nil
	}
	key, err := registry.Key(scope)
	if err != nil {
		return false, err
	}
	holder, found, err := registry.holder(ctx, key)
	if err != nil || !found || holder.ApplicationID == registry.self.ApplicationID {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, registry.timeout)
	defer cancel()
	removed, err := registry.store.Drop(ctx, key, holder.ApplicationID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return removed, nil
}

// Close releases every held resource, on graceful shutdown. It returns the
// joined Release failures.
func (registry *Registry[S]) Close(ctx context.Context) error {
	if registry == nil {
		return nil
	}
	var failures []error
	for _, scope := range registry.Held() {
		failures = append(failures, registry.Release(ctx, scope))
	}
	return errors.Join(failures...)
}

// Run extends held leases every refresh interval until ctx ends. A lease
// another instance took is lost at once; one that cannot be refreshed (the
// store is unreachable) is kept until it would have expired, then lost.
// onLost, when set, is called for each lost resource.
func (registry *Registry[S]) Run(ctx context.Context, onLost func(S, error)) {
	if registry == nil {
		return
	}
	ticker := time.NewTicker(registry.refresh)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			registry.RefreshAll(ctx, onLost)
		}
	}
}

// RefreshAll extends every held lease once; see Run. After the store fails
// once, the remaining leases are not sent to it in this pass, so an outage
// costs one call timeout, not one per lease; each is still lost when it would
// have expired.
func (registry *Registry[S]) RefreshAll(ctx context.Context, onLost func(S, error)) {
	if registry == nil {
		return
	}
	registry.mu.Lock()
	keys := slices.Sorted(maps.Keys(registry.holds))
	registry.mu.Unlock()
	var outage error
	for _, key := range keys {
		if scope, lost := registry.extend(ctx, key, &outage); lost != nil && onLost != nil {
			onLost(scope, lost)
		}
	}
}

// extend extends the lease of key unless *outage is set, which it sets when
// the store fails. It returns the scope and the reason when the lease is lost.
func (registry *Registry[S]) extend(ctx context.Context, key string, outage *error) (S, error) {
	defer registry.lock(key)()
	registry.mu.Lock()
	current := registry.holds[key]
	registry.mu.Unlock()
	if current == nil {
		// Released since the pass listed it.
		var none S
		return none, nil
	}
	started := registry.now()
	taken, err := false, *outage
	if err == nil {
		taken, err = registry.take(ctx, key)
		*outage = err
	}
	var lost error
	switch {
	case err == nil && taken:
		registry.mu.Lock()
		current.expires = started.Add(registry.ttl)
		registry.mu.Unlock()
		return current.scope, nil
	case err == nil:
		lost = &ConflictError[S]{Scope: current.scope, Key: key}
	case !registry.now().Before(current.expires):
		lost = err
	default:
		return current.scope, nil
	}
	current.cancel()
	registry.mu.Lock()
	delete(registry.holds, key)
	registry.mu.Unlock()
	return current.scope, lost
}

// TTL is how long a lease outlives its last refresh.
func (registry *Registry[S]) TTL() time.Duration {
	if registry == nil {
		return 0
	}
	return registry.ttl
}

// Self is this instance's holder identity.
func (registry *Registry[S]) Self() Holder {
	if registry == nil {
		return Holder{}
	}
	return registry.self
}
