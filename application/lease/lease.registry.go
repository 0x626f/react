// Package lease guards resources against duplicate deployments: one instance
// of a service holds a resource (for example a platform or a partition) at a
// time. Each held resource is a key in a shared Store that expires unless its
// holder refreshes it, so a crashed instance frees its resources after the TTL.
// The registry is generic over the resource type S; Config.Key names a
// resource's lease key in the store. Module provides the registry; the store
// comes from react.LeaseStoreToken (MemoryStore for one instance,
// react/redis for instances that share Redis).
package lease

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

const (
	// DefaultTTL is how long a lease outlives its last refresh.
	DefaultTTL = 30 * time.Minute
	// DefaultRefresh is how often held leases are extended.
	DefaultRefresh = 10 * time.Minute
	// DefaultCallTimeout bounds one store call.
	DefaultCallTimeout = 3 * time.Second
)

// ErrUnavailable reports that the lease store could not be reached.
var ErrUnavailable = errors.New("lease: lease store unavailable")

// Holder identifies the instance holding a resource.
type Holder struct {
	Service        string    `json:"service"`
	ApplicationID  string    `json:"applicationId"`
	ApplicationTag string    `json:"applicationTag,omitempty"`
	Since          time.Time `json:"since"`
}

// Store keeps leases shared by every instance of a service, for example in
// Redis. Each call is atomic.
type Store interface {
	// Take creates the lease of key for holder, or extends holder's own, so it
	// expires after ttl. A new lease records holder as it is given (Since
	// included); an existing one of the same ApplicationID keeps its Since and
	// takes holder's ApplicationTag. It reports false, without changing
	// anything, when another ApplicationID holds key.
	Take(ctx context.Context, key string, holder Holder, ttl time.Duration) (bool, error)
	// Holder reads who holds key; found is false when nobody does.
	Holder(ctx context.Context, key string) (holder Holder, found bool, err error)
	// Drop deletes the lease of key only while applicationID holds it and
	// reports whether it was deleted.
	Drop(ctx context.Context, key, applicationID string) (bool, error)
}

// ConflictError reports a resource another instance of the service holds.
type ConflictError[S comparable] struct {
	Scope  S
	Key    string
	Holder Holder
}

func (err *ConflictError[S]) Error() string {
	if err.Holder.ApplicationID == "" {
		return fmt.Sprintf("lease: %s was taken by another instance", err.Key)
	}
	return fmt.Sprintf("lease: %s is already held by %s %s", err.Key, err.Holder.Service, err.Holder.ApplicationID)
}

// Config configures the registry (react.LeaseConfigToken). The holder's
// identity is the application's: its name, instance ID and tag.
type Config[S comparable] struct {
	// Key is the store key of a resource's lease, for example
	// "app:lease:<service>:<resource>". It must be unique per resource.
	Key func(S) (string, error)
	// TTL, Refresh and CallTimeout default to DefaultTTL, DefaultRefresh and
	// DefaultCallTimeout.
	TTL         time.Duration
	Refresh     time.Duration
	CallTimeout time.Duration
	// Now is the clock leases expire by; it defaults to time.Now.
	Now func() time.Time
}

// Registry holds this instance's leases. A nil Registry guards nothing: every
// resource is available, which is the behavior without a shared store.
type Registry[S comparable] struct {
	store   Store
	key     func(S) (string, error)
	self    Holder
	ttl     time.Duration
	refresh time.Duration
	timeout time.Duration
	now     func() time.Time

	mu    sync.Mutex
	holds map[string]*hold[S]
}

// hold is one held resource. ctx ends when the lease is lost or released.
type hold[S comparable] struct {
	scope   S
	ctx     context.Context
	cancel  context.CancelFunc
	expires time.Time
}

// RegistryInjections are the dependencies of a Registry: its Store and
// Config, and the application's name, instance ID and tag.
var RegistryInjections = gioc.Inject(react.LeaseStoreToken, react.LeaseConfigToken, react.ApplicationNameToken, react.ApplicationIdToken, react.ApplicationTagToken)

// Module provides the Registry of resources of type S (react.LeaseRegistryToken)
// and its config (react.LeaseConfigToken). The application provides the
// store under react.LeaseStoreToken.
func Module[S comparable](config Config[S]) *gioc.Module {
	return gioc.NewModule("Lease").Global().Provide(
		gioc.ValueProvider(react.LeaseConfigToken, &config, true),
		gioc.FactoryProvider(react.LeaseRegistryToken, gioc.NewFactory(RegistryInjections, gioc.Singleton, NewRegistry[S]), true),
	)
}

// NewRegistry builds the registry of this application instance. Without an
// instance ID (react.ApplicationIdToken is nil) or a store
// (react.LeaseStoreToken is nil) it returns a nil Registry, which guards
// nothing.
func NewRegistry[S comparable](injections gioc.Injections) (*Registry[S], error) {
	gioc.Require(injections, RegistryInjections...)
	id := gioc.MustResolve[*string](react.ApplicationIdToken, injections)
	if id == nil || *id == "" {
		return nil, nil
	}
	store, _ := gioc.Resolve[Store](react.LeaseStoreToken, injections)
	if store == nil {
		// Without a shared store (for example without Redis) nothing is guarded.
		return nil, nil
	}
	configured := gioc.MustResolve[*Config[S]](react.LeaseConfigToken, injections)
	service := gioc.MustResolve[string](react.ApplicationNameToken, injections)
	tag := ""
	if value := gioc.MustResolve[*string](react.ApplicationTagToken, injections); value != nil {
		tag = *value
	}
	if configured == nil || configured.Key == nil || service == "" {
		return nil, errors.New("lease: key and application name are required")
	}
	config := *configured
	if config.TTL <= 0 {
		config.TTL = DefaultTTL
	}
	if config.Refresh <= 0 {
		config.Refresh = DefaultRefresh
	}
	if config.CallTimeout <= 0 {
		config.CallTimeout = DefaultCallTimeout
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.Refresh >= config.TTL {
		return nil, errors.New("lease: refresh must be shorter than the TTL")
	}
	return &Registry[S]{
		store: store, key: config.Key, ttl: config.TTL, refresh: config.Refresh, timeout: config.CallTimeout, now: config.Now,
		self:  Holder{Service: service, ApplicationID: *id, ApplicationTag: tag},
		holds: map[string]*hold[S]{},
	}, nil
}

// Key is the store key of a resource's lease.
func (registry *Registry[S]) Key(scope S) (string, error) { return registry.key(scope) }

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

// Hold takes a resource's lease, or returns the one already held. The returned
// context ends when the lease is lost (another instance took it, or it expired
// unrefreshed) or released; work on the resource must stop with it. Another
// holder is reported as a *ConflictError.
func (registry *Registry[S]) Hold(ctx context.Context, scope S) (context.Context, error) {
	if registry == nil {
		return context.Background(), nil
	}
	key, err := registry.Key(scope)
	if err != nil {
		return nil, err
	}
	registry.mu.Lock()
	current := registry.holds[key]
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
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if current = registry.holds[key]; current != nil && current.ctx.Err() == nil {
		current.expires = registry.now().Add(registry.ttl)
		return current.ctx, nil
	}
	leaseCtx, cancel := context.WithCancel(context.Background())
	registry.holds[key] = &hold[S]{scope: scope, ctx: leaseCtx, cancel: cancel, expires: registry.now().Add(registry.ttl)}
	return leaseCtx, nil
}

// Held lists the resources this instance holds, in key order.
func (registry *Registry[S]) Held() []S {
	if registry == nil {
		return nil
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	keys := make([]string, 0, len(registry.holds))
	for key := range registry.holds {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	result := make([]S, 0, len(keys))
	for _, key := range keys {
		result = append(result, registry.holds[key].scope)
	}
	return result
}

// Retain releases every held resource not in scopes, such as resources a new
// configuration no longer serves.
func (registry *Registry[S]) Retain(ctx context.Context, scopes []S) {
	if registry == nil {
		return
	}
	for _, scope := range registry.Held() {
		if !slices.Contains(scopes, scope) {
			registry.Release(ctx, scope)
		}
	}
}

// Release frees a resource this instance holds; another instance's lease is
// never removed.
func (registry *Registry[S]) Release(ctx context.Context, scope S) {
	if registry == nil {
		return
	}
	key, err := registry.Key(scope)
	if err != nil {
		return
	}
	registry.mu.Lock()
	current := registry.holds[key]
	delete(registry.holds, key)
	registry.mu.Unlock()
	if current != nil {
		current.cancel()
	}
	ctx, cancel := context.WithTimeout(ctx, registry.timeout)
	defer cancel()
	_, _ = registry.store.Drop(ctx, key, registry.self.ApplicationID)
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

// Close releases every held resource, on graceful shutdown.
func (registry *Registry[S]) Close(ctx context.Context) {
	if registry == nil {
		return
	}
	for _, scope := range registry.Held() {
		registry.Release(ctx, scope)
	}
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

// RefreshAll extends every held lease once; see Run.
func (registry *Registry[S]) RefreshAll(ctx context.Context, onLost func(S, error)) {
	if registry == nil {
		return
	}
	registry.mu.Lock()
	keys := make([]string, 0, len(registry.holds))
	for key := range registry.holds {
		keys = append(keys, key)
	}
	registry.mu.Unlock()
	slices.Sort(keys)
	for _, key := range keys {
		taken, err := registry.take(ctx, key)
		registry.mu.Lock()
		current := registry.holds[key]
		var lost error
		switch {
		case current == nil:
		case err == nil && taken:
			current.expires = registry.now().Add(registry.ttl)
		case err == nil:
			lost = &ConflictError[S]{Scope: current.scope, Key: key}
		case !registry.now().Before(current.expires):
			lost = err
		}
		if lost != nil {
			current.cancel()
			delete(registry.holds, key)
		}
		registry.mu.Unlock()
		if lost != nil && onLost != nil {
			onLost(current.scope, lost)
		}
	}
}

// TTL is how long a lease outlives its last refresh.
func (registry *Registry[S]) TTL() time.Duration { return registry.ttl }

// Self is this instance's holder identity.
func (registry *Registry[S]) Self() Holder { return registry.self }
