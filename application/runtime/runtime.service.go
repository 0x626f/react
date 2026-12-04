package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
)

// ConfigurationService manages services that follow editable configuration.
// A service registers under a token with its initial configuration and the
// tokens of the services it depends on. A service stops before any service it
// depends on stops, and starts after them.
//
// Start, Stop, Update and Register run one at a time: each waits for the one
// before it to finish. Status never waits. The services' own methods must not
// call the ConfigurationService, or they wait for themselves.
type ConfigurationService struct {
	parent         context.Context
	store          IConfigurationStore
	startDuration  time.Duration
	stopDuration   time.Duration
	updateDuration time.Duration
	// operation serializes Register, Start, Stop and Update.
	operation sync.Mutex
	// mu guards order, entries and the fields of each entry; it is never held
	// while a service runs.
	mu      sync.Mutex
	order   []gioc.Token
	entries map[gioc.Token]*entry
}

type entry struct {
	service      IDynamicService
	dependencies []gioc.Token
	status       DynamicServiceStatus
}

// Register adds service under key with its initial configuration and the keys
// it depends on. A dependency need not be registered yet; it counts once it is.
// A registration whose dependencies lead back to key fails with ErrCycle, and
// a key that is already registered fails with ErrInvalid.
//
// When the store holds a configuration for key, the service is updated to it
// before Register returns, and that configuration replaces initial. The
// service is registered stopped; call Start to run it.
func (service *ConfigurationService) Register(key gioc.Token, dynamic IDynamicService, initial config.IConfig, dependencies ...gioc.Token) error {
	if key == "" || react.IsNil(dynamic) || react.IsNil(initial) || slices.Contains(dependencies, "") {
		return fmt.Errorf("%w: key, service and configuration are required", ErrInvalid)
	}
	if err := initial.Validate(); err != nil {
		return fmt.Errorf("%w: initial configuration of %s: %w", ErrInvalid, key, err)
	}
	needs := slices.Compact(slices.Sorted(slices.Values(dependencies)))
	service.operation.Lock()
	defer service.operation.Unlock()
	service.mu.Lock()
	_, exists := service.entries[key]
	cycle := slices.Contains(needs, key) || service.reachesLocked(needs, key)
	service.mu.Unlock()
	switch {
	case exists:
		return fmt.Errorf("%w: %s is already registered", ErrInvalid, key)
	case cycle:
		return fmt.Errorf("%w: %s", ErrCycle, key)
	}
	loadCtx, cancel := bounded(service.parent, service.updateDuration)
	stored, err := service.store.Load(loadCtx, key)
	cancel()
	if err != nil {
		return fmt.Errorf("runtime: load %s: %w", key, err)
	}
	if !react.IsNil(stored) {
		if err = stored.Validate(); err != nil {
			return fmt.Errorf("runtime: stored configuration of %s: %w", key, err)
		}
		if err = service.apply(dynamic, stored); err != nil {
			return fmt.Errorf("runtime: stored configuration of %s: %w", key, err)
		}
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	service.order = append(service.order, key)
	service.entries[key] = &entry{service: dynamic, dependencies: needs, status: Stopped}
	return nil
}

// Update replaces the configuration of the service under key. It validates the
// configuration, stops the running or failed services that depend on key, in
// reverse dependency order, then the service itself; updates the service; saves
// the configuration; and starts the stopped services again in dependency
// order. A service that was stopped stays stopped.
//
// It returns true and nil when the service was updated and the configuration
// saved; true and the error when the service was updated but the save, or the
// restart of a service, failed; false and the error otherwise. After a false
// result the previous configuration stays in effect and the services it
// stopped start again, except the dependents of a service that failed to stop:
// they stay stopped, because what they depend on is not running.
func (service *ConfigurationService) Update(key gioc.Token, value config.IConfig) (bool, error) {
	if react.IsNil(value) {
		return false, fmt.Errorf("%w: configuration is required", ErrInvalid)
	}
	if err := value.Validate(); err != nil {
		return false, fmt.Errorf("%w: configuration of %s: %w", ErrInvalid, key, err)
	}
	service.operation.Lock()
	defer service.operation.Unlock()
	target, stopping, prior, err := service.planUpdate(key)
	if err != nil {
		return false, err
	}
	var stopped []gioc.Token
	// Runs on every exit, a panic included: no service stays Updating.
	defer func() { service.settle(prior, stopped) }()
	err = service.stopAll(service.parent, stopping, Updating, &stopped)
	if err == nil {
		err = service.guarded(key, func() error { return service.apply(target.service, value) })
	}
	if err != nil {
		return false, errors.Join(err, service.startAll(service.parent, reversed(stopped)))
	}
	saveCtx, cancel := bounded(service.parent, service.updateDuration)
	saved := service.store.Save(saveCtx, key, value)
	cancel()
	if saved != nil {
		saved = fmt.Errorf("runtime: save %s: %w", key, saved)
	}
	return true, errors.Join(saved, service.startAll(service.parent, reversed(stopped)))
}

// Start starts the service under key after the services it depends on, in
// dependency order. A service that already runs is left alone, and a Failed one
// is started again. A failure leaves the services started before it running.
func (service *ConfigurationService) Start(key gioc.Token, ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: context is required", ErrInvalid)
	}
	service.operation.Lock()
	defer service.operation.Unlock()
	needed, err := service.related(key, service.dependenciesLocked, Stopped, Failed)
	if err != nil {
		return err
	}
	return service.startAll(ctx, reversed(needed))
}

// Stop stops the service under key after the running or failed services that
// depend on it, in reverse dependency order. A service that failed to start or
// to stop is stopped again. A failure marks that service Failed and leaves the
// services that did not stop as they were.
func (service *ConfigurationService) Stop(key gioc.Token, ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: context is required", ErrInvalid)
	}
	service.operation.Lock()
	defer service.operation.Unlock()
	running, err := service.related(key, service.dependentsLocked, Running, Failed)
	if err != nil {
		return err
	}
	var stopped []gioc.Token
	return service.stopAll(ctx, running, Stopped, &stopped)
}

// shutdown stops every running or failed service, each before the services
// it depends on, under ctx. Unlike Stop it goes on after a failure, because
// the application is ending: every service gets its Stop, and every failure
// is returned.
func (service *ConfigurationService) shutdown(ctx context.Context) error {
	service.operation.Lock()
	defer service.operation.Unlock()
	service.mu.Lock()
	registered := make(map[gioc.Token]bool, len(service.order))
	for _, key := range service.order {
		registered[key] = true
	}
	running := service.orderedLocked(registered, Running, Failed)
	service.mu.Unlock()
	failures := make([]error, 0, len(running))
	for _, key := range running {
		var stopped []gioc.Token
		failures = append(failures, service.stopAll(ctx, []gioc.Token{key}, Stopped, &stopped))
	}
	return errors.Join(failures...)
}

// Status reports the service under key; a key that is not registered is
// Stopped. It never waits for an update.
func (service *ConfigurationService) Status(key gioc.Token) DynamicServiceStatus {
	service.mu.Lock()
	defer service.mu.Unlock()
	if registered := service.entries[key]; registered != nil {
		return registered.status
	}
	return Stopped
}

// related lists key and the services relation finds for it whose status is
// one of statuses, in stop order, or fails with ErrUnknown.
func (service *ConfigurationService) related(key gioc.Token, relation func(gioc.Token) map[gioc.Token]bool, statuses ...DynamicServiceStatus) ([]gioc.Token, error) {
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.entries[key] == nil {
		return nil, fmt.Errorf("%w: %s", ErrUnknown, key)
	}
	return service.orderedLocked(relation(key), statuses...), nil
}

// planUpdate marks the target and the services the update takes out of service
// Updating. It returns the target, the running or failed services to stop in
// stop order, and the status each marked service had before.
func (service *ConfigurationService) planUpdate(key gioc.Token) (*entry, []gioc.Token, map[gioc.Token]DynamicServiceStatus, error) {
	service.mu.Lock()
	defer service.mu.Unlock()
	target := service.entries[key]
	if target == nil {
		return nil, nil, nil, fmt.Errorf("%w: %s", ErrUnknown, key)
	}
	stopping := service.orderedLocked(service.dependentsLocked(key), Running, Failed)
	prior := map[gioc.Token]DynamicServiceStatus{}
	for _, affected := range append(slices.Clone(stopping), key) {
		prior[affected] = service.entries[affected].status
		service.entries[affected].status = Updating
	}
	return target, stopping, prior, nil
}

// settle ends an update: a service still Updating is Stopped when the update
// stopped it, and otherwise goes back to the status it had before.
func (service *ConfigurationService) settle(prior map[gioc.Token]DynamicServiceStatus, stopped []gioc.Token) {
	service.mu.Lock()
	defer service.mu.Unlock()
	for key, status := range prior {
		registered := service.entries[key]
		switch {
		case registered.status != Updating:
		case slices.Contains(stopped, key):
			registered.status = Stopped
		default:
			registered.status = status
		}
	}
}

// apply updates dynamic to value within the update duration.
func (service *ConfigurationService) apply(dynamic IDynamicService, value config.IConfig) error {
	ctx, cancel := bounded(service.parent, service.updateDuration)
	defer cancel()
	applied, err := dynamic.Update(ctx, value)
	switch {
	case err != nil:
		return err
	case !applied:
		return ErrRejected
	}
	return nil
}

// stopAll stops keys in order, marks each stopped service as settled, and
// appends it to *stopped, which the caller owns so the list survives a panic.
// The first failure marks that service Failed and ends the pass; the keys after
// it keep their status.
func (service *ConfigurationService) stopAll(parent context.Context, keys []gioc.Token, settled DynamicServiceStatus, stopped *[]gioc.Token) error {
	for _, key := range keys {
		ctx, cancel := bounded(parent, service.stopDuration)
		err := service.guarded(key, func() error { return service.entry(key).service.Stop(ctx) })
		cancel()
		if err != nil {
			service.set(Failed, key)
			return fmt.Errorf("runtime: stop %s: %w", key, err)
		}
		service.set(settled, key)
		*stopped = append(*stopped, key)
	}
	return nil
}

// startAll starts keys in order, which lists a service after its dependencies.
// A service whose dependency is not running stays stopped. Every failure is
// returned.
func (service *ConfigurationService) startAll(parent context.Context, keys []gioc.Token) error {
	var failures []error
	for _, key := range keys {
		registered := service.entry(key)
		if !service.dependenciesRunning(registered) {
			service.set(Stopped, key)
			continue
		}
		ctx, cancel := bounded(parent, service.startDuration)
		err := service.guarded(key, func() error { return registered.service.Start(ctx) })
		cancel()
		if err != nil {
			service.set(Failed, key)
			failures = append(failures, fmt.Errorf("runtime: start %s: %w", key, err))
			continue
		}
		service.set(Running, key)
	}
	return errors.Join(failures...)
}

// guarded runs call; a panic marks key Failed and continues to unwind, so a
// service that panics never stays Updating or Running.
func (service *ConfigurationService) guarded(key gioc.Token, call func() error) error {
	defer func() {
		if recovered := recover(); recovered != nil {
			service.set(Failed, key)
			panic(recovered)
		}
	}()
	return call()
}

// dependenciesRunning reports whether every registered dependency runs.
func (service *ConfigurationService) dependenciesRunning(registered *entry) bool {
	service.mu.Lock()
	defer service.mu.Unlock()
	for _, dependency := range registered.dependencies {
		if needed := service.entries[dependency]; needed != nil && needed.status != Running {
			return false
		}
	}
	return true
}

func (service *ConfigurationService) entry(key gioc.Token) *entry {
	service.mu.Lock()
	defer service.mu.Unlock()
	return service.entries[key]
}

func (service *ConfigurationService) set(status DynamicServiceStatus, keys ...gioc.Token) {
	service.mu.Lock()
	defer service.mu.Unlock()
	for _, key := range keys {
		service.entries[key].status = status
	}
}

// reachesLocked reports whether target is a dependency, direct or not, of any
// of from.
func (service *ConfigurationService) reachesLocked(from []gioc.Token, target gioc.Token) bool {
	visited := map[gioc.Token]bool{}
	pending := slices.Clone(from)
	for len(pending) > 0 {
		key := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if key == target {
			return true
		}
		if visited[key] {
			continue
		}
		visited[key] = true
		if registered := service.entries[key]; registered != nil {
			pending = append(pending, registered.dependencies...)
		}
	}
	return false
}

// dependenciesLocked is key and the registered services it depends on,
// directly or not.
func (service *ConfigurationService) dependenciesLocked(key gioc.Token) map[gioc.Token]bool {
	found := map[gioc.Token]bool{}
	pending := []gioc.Token{key}
	for len(pending) > 0 {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		registered := service.entries[current]
		if registered == nil || found[current] {
			continue
		}
		found[current] = true
		pending = append(pending, registered.dependencies...)
	}
	return found
}

// dependentsLocked is key and the registered services that depend on it,
// directly or not.
func (service *ConfigurationService) dependentsLocked(key gioc.Token) map[gioc.Token]bool {
	found := map[gioc.Token]bool{key: true}
	for changed := true; changed; {
		changed = false
		for _, candidate := range service.order {
			if found[candidate] {
				continue
			}
			if slices.ContainsFunc(service.entries[candidate].dependencies, func(dependency gioc.Token) bool { return found[dependency] }) {
				found[candidate] = true
				changed = true
			}
		}
	}
	return found
}

// orderedLocked lists the members of set whose status is one of statuses, each
// before the services it depends on; ties keep registration order. Reverse
// the result to list dependencies first.
func (service *ConfigurationService) orderedLocked(set map[gioc.Token]bool, statuses ...DynamicServiceStatus) []gioc.Token {
	remaining := slices.DeleteFunc(slices.Clone(service.order), func(key gioc.Token) bool { return !set[key] })
	ordered := make([]gioc.Token, 0, len(remaining))
	for len(remaining) > 0 {
		next := max(slices.IndexFunc(remaining, func(key gioc.Token) bool {
			return !slices.ContainsFunc(remaining, func(other gioc.Token) bool {
				return other != key && slices.Contains(service.entries[other].dependencies, key)
			})
		}), 0)
		ordered = append(ordered, remaining[next])
		remaining = slices.Delete(remaining, next, next+1)
	}
	return slices.DeleteFunc(ordered, func(key gioc.Token) bool {
		return !slices.Contains(statuses, service.entries[key].status)
	})
}

// bounded is parent limited to duration; a zero duration leaves it as is.
func bounded(parent context.Context, duration time.Duration) (context.Context, context.CancelFunc) {
	if duration <= 0 {
		return parent, func() {}
	}
	return context.WithTimeout(parent, duration)
}

// reversed is keys in the opposite order.
func reversed(keys []gioc.Token) []gioc.Token {
	result := slices.Clone(keys)
	slices.Reverse(result)
	return result
}
