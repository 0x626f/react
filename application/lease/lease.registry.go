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

// Registry holds this instance's leases. A nil Registry holds nothing: Hold,
// Check, Holder and Evict fail with ErrUnavailable, so a missing registry
// never lets work on a resource proceed unguarded.
type Registry[S comparable] struct {
	store   IStore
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

// hold is one held resource. ctx ends when the lease is lost or released, and
// at the latest when deadline fires at expires. expires and deadline change
// only under the key's lock.
type hold[S comparable] struct {
	scope    S
	fence    uint64
	ctx      context.Context
	cancel   context.CancelCauseFunc
	expires  time.Time
	deadline *time.Timer
}

// end stops the hold's deadline and ends its context with cause
// (context.Canceled when nil); a context that has already ended keeps its
// first cause.
func (current *hold[S]) end(cause error) {
	current.deadline.Stop()
	current.cancel(cause)
}

// fenceKey keys the Fence of a lease context.
type fenceKey struct{}

// FenceOf returns the fencing token (Holder.Fence) of the lease whose context
// Hold returned, or of a context derived from it. ok is false for any other
// context. Send it with every write on the resource so the downstream system
// can reject a stale holder.
func FenceOf(ctx context.Context) (fence uint64, ok bool) {
	fence, ok = ctx.Value(fenceKey{}).(uint64)
	return fence, ok
}

// RegistryInjections are the dependencies of a Registry: its IStore,
// RegisterOptions and Configuration, and the application's name, instance ID
// and tag. Every one is required; application.Register always provides the
// name, ID and tag, generating the ID and tag when they are not set.
var RegistryInjections = gioc.Inject(react.LeaseStoreToken, react.LeaseOptionsToken, ConfigToken, react.ApplicationNameToken, react.ApplicationIdToken, react.ApplicationTagToken)

// NewRegistry builds the registry of this application instance. Its timing is
// the *Configuration under ConfigToken. Invalid RegisterOptions, a nil or
// invalid Configuration, an empty application name or instance ID, a nil store
// (react.LeaseStoreToken resolves nil) and a store that is not an IStore fail
// with ErrInvalid: a registry that cannot guard its resources is never built.
// It neither refreshes nor releases leases on its own; Register wires Run and
// Close to the application's lifecycle.
func NewRegistry[S comparable](injections gioc.Injections) (*Registry[S], error) {
	injections.Require(RegistryInjections...)
	configured := gioc.MustResolve[*RegisterOptions[S]](react.LeaseOptionsToken, injections)
	service := gioc.MustResolve[string](react.ApplicationNameToken, injections)
	options, err := configured.resolved()
	if err == nil && service == "" {
		err = fmt.Errorf("%w: the application name is required", ErrInvalid)
	}
	if err != nil {
		return nil, err
	}
	config, err := resolveConfiguration(injections)
	if err != nil {
		return nil, err
	}
	stored, err := injections.Resolve(react.LeaseStoreToken)
	if err != nil {
		return nil, err
	}
	if react.IsNil(stored) {
		return nil, fmt.Errorf("%w: %s provides no store", ErrInvalid, react.LeaseStoreToken)
	}
	store, ok := stored.(IStore)
	if !ok {
		return nil, fmt.Errorf("%w: %s provides %T, not an IStore", ErrInvalid, react.LeaseStoreToken, stored)
	}
	id := gioc.MustResolve[*string](react.ApplicationIdToken, injections)
	if id == nil || *id == "" {
		return nil, fmt.Errorf("%w: the application instance ID is required", ErrInvalid)
	}
	tag := ""
	if value := gioc.MustResolve[*string](react.ApplicationTagToken, injections); value != nil {
		tag = *value
	}
	return &Registry[S]{
		store: store, key: options.key, ttl: config.ttl(), refresh: config.refresh(), timeout: config.callTimeout(), now: options.now,
		self:  Holder{Service: service, ApplicationID: *id, ApplicationTag: tag},
		holds: map[string]*hold[S]{},
		keys:  map[string]*keyLock{},
	}, nil
}

// resolveConfiguration returns the validated *Configuration under
// ConfigToken.
func resolveConfiguration(injections gioc.Injections) (*Configuration, error) {
	config, err := gioc.Resolve[*Configuration](ConfigToken, injections)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, ConfigToken, err)
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return config, nil
}

// Key is the store key of a resource's lease.
func (registry *Registry[S]) Key(scope S) (string, error) {
	if registry == nil {
		return "", ErrUnavailable
	}
	return registry.key(scope)
}

// take creates the lease or extends this instance's own, and returns it as
// stored; it reports false when another instance holds it. A missing key
// (expired, or the store restarted) is taken again under a new Fence.
func (registry *Registry[S]) take(ctx context.Context, key string) (Holder, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, registry.timeout)
	defer cancel()
	holder := registry.self
	holder.Since = registry.now().UTC().Truncate(time.Second)
	stored, taken, err := registry.store.Take(ctx, key, holder, registry.ttl)
	if err != nil {
		return Holder{}, false, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return stored, taken, nil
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
		return Holder{}, false, ErrUnavailable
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
		return ErrUnavailable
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
// context carries the lease's fencing token (FenceOf) and ends when the lease
// is lost (another instance took it, the store issued it again, or it reached
// its deadline unrefreshed) or released; work on the resource must stop with
// it. Its deadline is the TTL after the start of the store call that last
// took or extended the lease, so it ends no later than the lease can expire in
// the store, even when no refresh runs; context.Cause then reports
// ErrExpired. A held lease whose context has ended is never returned: the
// lease is taken again. Another holder is reported as a *ConflictError. Hold,
// Release and the refresh of one resource run one at a time.
func (registry *Registry[S]) Hold(ctx context.Context, scope S) (context.Context, error) {
	if registry == nil {
		return nil, ErrUnavailable
	}
	key, err := registry.Key(scope)
	if err != nil {
		return nil, err
	}
	defer registry.lock(key)()
	started := registry.now()
	registry.mu.Lock()
	current := registry.holds[key]
	if current != nil && (current.ctx.Err() != nil || !started.Before(current.expires)) {
		// Expired unrefreshed: another instance may hold the lease already,
		// so the hold ends now rather than at the next refresh pass.
		current.end(ErrExpired)
		delete(registry.holds, key)
		current = nil
	}
	registry.mu.Unlock()
	if current != nil {
		return current.ctx, nil
	}
	stored, taken, err := registry.take(ctx, key)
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
	// The lease context is not derived from ctx, which bounds only this call:
	// the lease outlives it until it is lost or released.
	leaseCtx, cancel := context.WithCancelCause(context.WithValue(context.Background(), fenceKey{}, stored.Fence))
	expires := started.Add(registry.ttl)
	held := &hold[S]{scope: scope, fence: stored.Fence, ctx: leaseCtx, cancel: cancel, expires: expires}
	held.deadline = time.AfterFunc(expires.Sub(registry.now()), func() { cancel(ErrExpired) })
	registry.mu.Lock()
	registry.holds[key] = held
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
	return registry.release(ctx, key, new(error))
}

// release ends the hold of key and drops its lease from the store, unless
// *outage is set, which it sets when the store fails.
func (registry *Registry[S]) release(ctx context.Context, key string, outage *error) error {
	defer registry.lock(key)()
	registry.mu.Lock()
	current := registry.holds[key]
	delete(registry.holds, key)
	registry.mu.Unlock()
	if current != nil {
		current.end(context.Canceled)
	}
	if *outage != nil {
		return nil
	}
	*outage = registry.drop(ctx, key)
	return *outage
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
		return false, ErrUnavailable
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

// Close releases every held resource, on graceful shutdown. No resource is
// held when it returns. After the store fails once, the remaining leases are
// not sent to it, so an outage costs one call timeout, not one per lease; they
// stay in the store until their TTL ends, and the error, which wraps
// ErrUnavailable, counts them.
func (registry *Registry[S]) Close(ctx context.Context) error {
	if registry == nil {
		return nil
	}
	registry.mu.Lock()
	keys := slices.Sorted(maps.Keys(registry.holds))
	registry.mu.Unlock()
	var outage error
	skipped := 0
	for _, key := range keys {
		if outage != nil {
			skipped++
		}
		_ = registry.release(ctx, key, &outage)
	}
	if skipped > 0 {
		return fmt.Errorf("%w; %d more leases were not released", outage, skipped)
	}
	return outage
}

// Run extends held leases every refresh interval until ctx ends; Register
// starts it on the application's context unless WithLifecycle(false) is set.
// A lease another instance took, or the store issued again under a new Fence,
// is lost at once; one that cannot be refreshed (the store is unreachable) is
// kept until it would have expired, then lost, and its context has already
// ended by its deadline. onLost, when set, is called for each lost resource.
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
// the store fails, and pushes the hold's deadline to the TTL after the start
// of the call. It returns the scope and the reason when the lease is lost.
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
	if current.ctx.Err() != nil {
		// Its deadline passed before this refresh.
		registry.forget(key, current, nil)
		return current.scope, context.Cause(current.ctx)
	}
	started := registry.now()
	stored, taken, err := Holder{}, false, *outage
	if err == nil {
		stored, taken, err = registry.take(ctx, key)
		*outage = err
	}
	var lost error
	switch {
	case err == nil && taken && stored.Fence != current.fence:
		// The store lost the lease and issued it again: work fenced with the
		// old token is stale, so the hold ends and the new lease is dropped.
		lost = fmt.Errorf("%w: the store issued the lease again", ErrExpired)
		lost = errors.Join(lost, registry.drop(ctx, key))
	case err == nil && taken && !current.deadline.Stop():
		// The deadline fired while the store call ran.
		lost = errors.Join(ErrExpired, registry.drop(ctx, key))
	case err == nil && taken:
		expires := started.Add(registry.ttl)
		current.deadline.Reset(expires.Sub(registry.now()))
		registry.mu.Lock()
		current.expires = expires
		registry.mu.Unlock()
		return current.scope, nil
	case err == nil:
		lost = &ConflictError[S]{Scope: current.scope, Key: key}
	case !registry.now().Before(current.expires):
		lost = err
	default:
		return current.scope, nil
	}
	registry.forget(key, current, lost)
	return current.scope, lost
}

// forget ends current with cause and removes it from the held leases.
func (registry *Registry[S]) forget(key string, current *hold[S], cause error) {
	current.end(cause)
	registry.mu.Lock()
	delete(registry.holds, key)
	registry.mu.Unlock()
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
