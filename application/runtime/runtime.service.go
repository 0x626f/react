package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/0x626f/gioc"
)

var (
	// ErrUnknown reports a configuration that no module registered.
	ErrUnknown = errors.New("runtime: configuration is not managed")
	// ErrDocument reports a configuration that is not a JSON object.
	ErrDocument = errors.New("runtime: configuration must be an object")
	// ErrNotEditable reports the removal of a field the configuration does not have.
	ErrNotEditable = errors.New("runtime: configuration field is not editable")
	// ErrStarted rejects a process service registered after the application runs.
	ErrStarted = errors.New("runtime: register process services before Run")
)

// Store persists one configuration document, for example as one database row.
// A Store that may be empty before its first save also implements Initializer.
type Store interface {
	Load(context.Context) (json.RawMessage, error)
	Save(context.Context, json.RawMessage) error
}

// ProcessService serves until its context ends. Constructors register it with
// the injected configuration service; the application starts it on Run.
type ProcessService interface {
	Run(context.Context) error
}

// DynamicService follows a managed configuration. Registration order is
// dependency order: stop reverses it; start preserves it.
type DynamicService interface {
	Start(context.Context) error
	Stop(context.Context) error
	UpdateConfig(context.Context, json.RawMessage) error
}

// Listener checks a candidate without applying it, so a rejected change is
// never saved. A DynamicService that is also a Listener prepares its own change.
type Listener interface {
	Prepare(ctx context.Context, document json.RawMessage) (Prepared, error)
}

// Prepared is a checked change. Document, when set by the first listener, is
// the form to save (for example with defaults filled). Value is a typed
// candidate later listeners of the same update read with PreparedValue. Apply
// runs after the change is saved.
type Prepared struct {
	Document json.RawMessage
	Value    any
	Apply    func(context.Context) error
}

// Selector names the part of a document a service follows. An update that
// leaves a service's selection unchanged neither stops nor restarts it. A
// service without a selector follows the whole document.
type Selector interface {
	Select(json.RawMessage) (json.RawMessage, error)
}

// KeyedService is a dynamic service of one key. Updates
// that change only the selections of different keys run concurrently: one
// key's drain never waits for another's. A keyed service never stops the
// services registered after it.
type KeyedService interface {
	DynamicService
	Selector
	Key() string
}

type preparedValueKey struct{}

// PreparedValue returns the typed candidate an earlier listener prepared in
// the current update, or nil.
func PreparedValue(ctx context.Context) any { return ctx.Value(preparedValueKey{}) }

// RuntimeConfigurationService is the application's runtime owner. It holds the
// process services started by Run and every updatable configuration with the
// dynamic services that follow it: a change is checked by the services it
// affects, saved, and then propagated to them. Nothing polls storage; a
// configuration changes only through Update.
type RuntimeConfigurationService struct {
	mu        sync.Mutex
	configs   map[gioc.Token]*managed
	processes []ProcessService
	started   bool
}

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

func NewConfigurationService() *RuntimeConfigurationService {
	return &RuntimeConfigurationService{configs: map[gioc.Token]*managed{}}
}

// RegisterProcess adds a process service; Run starts every registered service.
func (service *RuntimeConfigurationService) RegisterProcess(process ProcessService) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	if process == nil || service.started {
		return ErrStarted
	}
	service.processes = append(service.processes, process)
	return nil
}

// Begin closes process registration and returns the services to run.
func (service *RuntimeConfigurationService) Begin() []ProcessService {
	service.mu.Lock()
	defer service.mu.Unlock()
	service.started = true
	return append([]ProcessService(nil), service.processes...)
}

// Manage registers a configuration with its current document and its store.
func (service *RuntimeConfigurationService) Manage(token gioc.Token, store Store, document json.RawMessage) error {
	if store == nil || !object(document) {
		return ErrDocument
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	service.configs[token] = &managed{store: store, document: clone(document), keyLocks: map[string]*sync.Mutex{}}
	return nil
}

func (service *RuntimeConfigurationService) config(token gioc.Token) (*managed, error) {
	service.mu.Lock()
	defer service.mu.Unlock()
	config, ok := service.configs[token]
	if !ok {
		return nil, ErrUnknown
	}
	return config, nil
}

// Listen adds a listener that follows the configuration.
func (service *RuntimeConfigurationService) Listen(token gioc.Token, listener Listener) error {
	if listener == nil {
		return ErrUnknown
	}
	return service.add(token, &entry{listener: listener})
}

// Register appends a dynamic service to the configuration's lifecycle. A
// KeyedService joins its key's batch.
func (service *RuntimeConfigurationService) Register(token gioc.Token, dynamic DynamicService) error {
	if dynamic == nil {
		return ErrUnknown
	}
	value := &entry{service: dynamic}
	if listener, ok := dynamic.(Listener); ok {
		value.listener = listener
	} else {
		value.listener = &dynamicListener{service: dynamic}
	}
	value.selector, _ = dynamic.(Selector)
	if keyed, ok := dynamic.(KeyedService); ok {
		value.key, value.keyed = keyed.Key(), true
		if value.key == "" {
			return ErrUnknown
		}
	}
	return service.add(token, value)
}

func (service *RuntimeConfigurationService) add(token gioc.Token, value *entry) error {
	config, err := service.config(token)
	if err != nil {
		return err
	}
	config.entriesMu.Lock()
	defer config.entriesMu.Unlock()
	config.entries = append(config.entries, value)
	return nil
}

// Unregister removes a dynamic service, for example one whose owner ended.
func (service *RuntimeConfigurationService) Unregister(token gioc.Token, dynamic DynamicService) {
	config, err := service.config(token)
	if err != nil {
		return
	}
	config.entriesMu.Lock()
	defer config.entriesMu.Unlock()
	config.entries = slices.DeleteFunc(config.entries, func(value *entry) bool { return value.service == dynamic })
}

// Document returns the configuration as it is saved.
func (service *RuntimeConfigurationService) Document(token gioc.Token) (json.RawMessage, error) {
	config, err := service.config(token)
	if err != nil {
		return nil, err
	}
	config.mu.Lock()
	defer config.mu.Unlock()
	return clone(config.document), nil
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

// Update applies a merge patch. The services whose selection changes form the
// update's batch: every unkeyed service checks the result, the batch stops in
// reverse registration order, the document is saved, every prepared service
// applies it and the batch starts in registration order. Updates of disjoint
// keyed batches run concurrently; their saves are serialized and each one is
// merged onto the latest document. A rejected change leaves storage and the
// services as they were. A failed Apply is returned after the change is saved:
// the saved configuration is what the services must reach.
func (service *RuntimeConfigurationService) Update(ctx context.Context, token gioc.Token, patch json.RawMessage) error {
	config, err := service.config(token)
	if err != nil {
		return err
	}
	for {
		if err = config.update(ctx, patch); !errors.Is(err, errRetry) {
			return err
		}
	}
}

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
