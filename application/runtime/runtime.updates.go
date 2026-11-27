package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"
)

type entry struct {
	listener Listener
	service  DynamicService
	selector Selector
	key      string
	keyed    bool
}

type managed struct {
	store Store
	// mu guards the document; it is never held while a service stops or
	// starts. Saving and applying hold it, so they are serialized.
	mu       sync.Mutex
	document json.RawMessage
	// version changes with every saved document.
	version  uint64
	keyLocks map[string]*sync.Mutex
	// entriesMu guards the listener list only and is never held while a
	// listener runs, so a service may register or unregister from anywhere,
	// including while it stops inside an update.
	entriesMu sync.Mutex
	entries   []*entry
}

// plan is the effect of one candidate on the registered services.
type plan struct {
	// affected services stop before the save and start after it.
	affected []bool
	// prepared services check the candidate: every affected one and every
	// unkeyed one, which validates the whole document.
	prepared []bool
	keys     []string
}

func planUpdate(entries []*entry, base, candidate json.RawMessage) (plan, error) {
	result := plan{affected: make([]bool, len(entries)), prepared: make([]bool, len(entries))}
	keys := map[string]bool{}
	cascade := false
	for index, value := range entries {
		_, dynamic := value.listener.(DynamicService)
		if !dynamic {
			// A listener that only checks and applies is never stopped, so no
			// service waits for it.
			result.prepared[index] = true
			continue
		}
		changed := cascade || value.selector == nil
		if !changed {
			previous, err := value.selector.Select(base)
			if err != nil {
				return result, err
			}
			next, err := value.selector.Select(candidate)
			if err != nil {
				return result, err
			}
			changed = !Same(previous, next)
		}
		result.affected[index] = changed
		result.prepared[index] = changed || !value.keyed
		if changed {
			keys[value.key] = true
			// Services registered after an affected unkeyed service depend on it.
			cascade = cascade || !value.keyed
		}
	}
	for key := range keys {
		result.keys = append(result.keys, key)
	}
	slices.Sort(result.keys)
	return result, nil
}

func (config *managed) lock(keys []string) func() {
	config.mu.Lock()
	locks := make([]*sync.Mutex, 0, len(keys))
	for _, key := range keys {
		lock := config.keyLocks[key]
		if lock == nil {
			lock = &sync.Mutex{}
			config.keyLocks[key] = lock
		}
		locks = append(locks, lock)
	}
	config.mu.Unlock()
	for _, lock := range locks {
		lock.Lock()
	}
	return func() {
		for index := len(locks) - 1; index >= 0; index-- {
			locks[index].Unlock()
		}
	}
}

func (config *managed) snapshot() (json.RawMessage, uint64, []*entry) {
	config.mu.Lock()
	document, version := clone(config.document), config.version
	config.mu.Unlock()
	config.entriesMu.Lock()
	defer config.entriesMu.Unlock()
	return document, version, append([]*entry(nil), config.entries...)
}

func covers(held []string, keys []string) bool {
	for _, key := range keys {
		if !slices.Contains(held, key) {
			return false
		}
	}
	return true
}

func samePlan(left, right plan) bool {
	return slices.Equal(left.affected, right.affected) && slices.Equal(left.keys, right.keys)
}

func prepareAll(ctx context.Context, entries []*entry, planned plan, candidate json.RawMessage) ([]Prepared, json.RawMessage, error) {
	changes := make([]Prepared, len(entries))
	saved := candidate
	first := true
	for index, value := range entries {
		if !planned.prepared[index] {
			continue
		}
		prepared, err := value.listener.Prepare(ctx, clone(candidate))
		if err != nil {
			return nil, nil, err
		}
		if first && prepared.Document != nil {
			saved = prepared.Document
		}
		first = false
		if prepared.Value != nil {
			ctx = context.WithValue(ctx, preparedValueKey{}, prepared.Value)
		}
		changes[index] = prepared
	}
	if !object(saved) {
		return nil, nil, ErrDocument
	}
	return changes, saved, nil
}

// errRetry restarts an update whose batch grew while it waited.
var errRetry = errors.New("runtime: update batch changed")

func (config *managed) update(ctx context.Context, patch json.RawMessage) error {
	base, version, entries := config.snapshot()
	candidate, err := Merge(base, patch)
	if err != nil {
		return err
	}
	planned, err := planUpdate(entries, base, candidate)
	if err != nil {
		return err
	}
	unlock := config.lock(planned.keys)
	defer unlock()
	if latest, latestVersion, latestEntries := config.snapshot(); latestVersion != version || len(latestEntries) != len(entries) {
		// The document or the services changed while this update waited.
		held := planned.keys
		base, version, entries = latest, latestVersion, latestEntries
		if candidate, err = Merge(base, patch); err != nil {
			return err
		}
		if planned, err = planUpdate(entries, base, candidate); err != nil {
			return err
		}
		if !covers(held, planned.keys) {
			return errRetry
		}
	}
	changes, saved, err := prepareAll(ctx, entries, planned, candidate)
	if err != nil {
		return err
	}
	// Stop dependents before their dependencies. On failure, no candidate is
	// saved or applied; restart only the services that stopped successfully.
	stopped := make([]DynamicService, 0, len(entries))
	restart := func(ctx context.Context) error {
		for index := len(stopped) - 1; index >= 0; index-- {
			if err := stopped[index].Start(ctx); err != nil {
				return err
			}
		}
		return nil
	}
	recoverPrevious := func(err error) error {
		recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		return errors.Join(err, restart(recovery))
	}
	for index := len(entries) - 1; index >= 0; index-- {
		if !planned.affected[index] {
			continue
		}
		if dynamic, ok := entries[index].listener.(DynamicService); ok {
			if err := dynamic.Stop(ctx); err != nil {
				return recoverPrevious(err)
			}
			stopped = append(stopped, dynamic)
		}
	}
	config.mu.Lock()
	if config.version != version {
		// A disjoint batch saved meanwhile: merge onto its document and check
		// the result again. Its services are not in this batch.
		rebased, err := Merge(config.document, patch)
		var replanned plan
		if err == nil {
			replanned, err = planUpdate(entries, config.document, rebased)
		}
		if err == nil && !samePlan(planned, replanned) {
			err = errRetry
		}
		if err == nil {
			changes, saved, err = prepareAll(ctx, entries, planned, rebased)
		}
		if err != nil {
			config.mu.Unlock()
			if errors.Is(err, errRetry) {
				if recovery := recoverPrevious(nil); recovery != nil {
					return recovery
				}
				return errRetry
			}
			return recoverPrevious(err)
		}
	}
	if err = config.store.Save(ctx, saved); err != nil {
		config.mu.Unlock()
		return recoverPrevious(err)
	}
	config.document = clone(saved)
	config.version++
	var failures []error
	for _, change := range changes {
		if change.Apply != nil {
			failures = append(failures, change.Apply(ctx))
		}
	}
	config.mu.Unlock()
	if err := errors.Join(failures...); err != nil {
		return err
	}
	return restart(ctx)
}

type dynamicListener struct{ service DynamicService }

func (listener *dynamicListener) Start(ctx context.Context) error { return listener.service.Start(ctx) }
func (listener *dynamicListener) Stop(ctx context.Context) error  { return listener.service.Stop(ctx) }
func (listener *dynamicListener) UpdateConfig(ctx context.Context, document json.RawMessage) error {
	return listener.service.UpdateConfig(ctx, document)
}
func (listener *dynamicListener) Prepare(_ context.Context, document json.RawMessage) (Prepared, error) {
	return Prepared{Apply: func(ctx context.Context) error { return listener.service.UpdateConfig(ctx, clone(document)) }}, nil
}
