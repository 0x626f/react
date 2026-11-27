package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// operationTimeout bounds restoring and checking settings.
const operationTimeout = 30 * time.Second

// Settings holds the application's managed configuration. It restores the
// domain's typed Configuration once, before anything starts, and manages it
// as the document react.ManagedSettingsToken; further documents may be
// managed beside it (Manage). A change to a document is checked by every
// listener before anything stops, the affected dynamic services stop in
// reverse registration order, the document is saved, every prepared change is
// applied and the services start again. A rejected change is never saved.
// Nothing polls storage; a document changes only through an update. Services
// read Current when they start.
type Settings struct {
	mu      sync.RWMutex
	configs map[gioc.Token]*managed

	current Configuration
	binder  ConfigurationBinder
}

// SettingsInjections are the dependencies of Settings: the application's
// lifetime context, the domain's initial Configuration and the Store of its
// saved document.
var SettingsInjections = gioc.Inject(react.ApplicationContextToken, react.ConfigurationToken, react.RuntimeStoreToken)

// NewSettings restores the saved settings onto the domain's initial
// configuration (react.ConfigurationToken) from react.RuntimeStoreToken, or
// from memory when that store is nil: a first start saves the validated seed,
// the settings the application file names override the saved ones, and values
// from outside the document are bound. The result is the current
// configuration and the document react.ManagedSettingsToken.
func NewSettings(injections gioc.Injections) (*Settings, error) {
	gioc.Require(injections, SettingsInjections...)
	ctx := gioc.MustResolve[context.Context](react.ApplicationContextToken, injections)
	seed := gioc.MustResolve[Configuration](react.ConfigurationToken, injections)
	store, _ := gioc.Resolve[Store](react.RuntimeStoreToken, injections)
	if isNil(store) {
		store = &MemoryStore{}
	}
	if isNil(seed) {
		return nil, ErrState
	}
	binder, _ := seed.(ConfigurationBinder)
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	saved, err := store.Load(ctx)
	if initializer, ok := store.(Initializer); ok && err != nil && initializer.Empty(err) {
		// A first start: the validated initial settings become the saved settings.
		var raw json.RawMessage
		if err = seed.ValidateUpdate(); err == nil {
			raw, err = editable(seed, binder)
		}
		if err == nil {
			err = initializer.Initialize(ctx, raw)
		}
		if err == nil {
			saved, err = store.Load(ctx)
		}
	}
	if err != nil {
		return nil, err
	}
	document := saved
	if file, ok := seed.(FileSettings); ok {
		patch, err := Specified(file.FileSettings())
		if err != nil {
			return nil, err
		}
		if patch != nil {
			if document, err = Merge(saved, patch); err != nil {
				return nil, err
			}
		}
	}
	bound, err := bind(ctx, binder, document)
	if err != nil {
		return nil, err
	}
	if restorer, ok := seed.(ConfigurationRestorer); ok {
		err = restorer.RestoreServiceConfiguration(bound)
	} else {
		err = seed.ApplyServiceConfiguration(bound)
	}
	if err == nil {
		err = seed.ValidateUpdate()
	}
	if err != nil {
		return nil, err
	}
	if !Same(document, saved) {
		// The file changed a saved setting: save the result in its validated form.
		if document, err = editable(seed, binder); err == nil {
			err = store.Save(ctx, document)
		}
		if err != nil {
			return nil, err
		}
	}
	settings := &Settings{configs: map[gioc.Token]*managed{}, current: seed, binder: binder}
	if err = settings.Manage(react.ManagedSettingsToken, store, document); err != nil {
		return nil, err
	}
	return settings, settings.Listen(react.ManagedSettingsToken, &domainListener{settings: settings})
}

// Current returns the configuration the services run with.
func (settings *Settings) Current() Configuration {
	settings.mu.RLock()
	defer settings.mu.RUnlock()
	return settings.current
}

// CurrentOf returns the current configuration as the domain's type.
func CurrentOf[T Configuration](settings *Settings) T {
	value, _ := settings.Current().(T)
	return value
}

// Saved returns the configuration in its saved form, without bound values.
func (settings *Settings) Saved() json.RawMessage {
	raw, _ := editable(settings.Current(), settings.binder)
	return raw
}

// Update applies a merge patch to the domain's configuration: the change is
// checked, saved and then propagated to the services that follow it.
func (settings *Settings) Update(ctx context.Context, patch json.RawMessage) error {
	if !object(patch) {
		return ErrState
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	return settings.UpdateDocument(ctx, react.ManagedSettingsToken, patch)
}

// Preflight checks the current configuration's external requirements.
func (settings *Settings) Preflight(ctx context.Context) error {
	if preflight, ok := settings.Current().(ConfigurationPreflight); ok {
		return preflight.Preflight(ctx)
	}
	return nil
}

// Select is the part of a document the domain's services follow: all of it,
// unless the configuration selects a part (SettingsSelector).
func (settings *Settings) Select(document json.RawMessage) (json.RawMessage, error) {
	if selector, ok := settings.Current().(SettingsSelector); ok {
		return selector.SelectSettings(document)
	}
	return document, nil
}

// Manage registers a further configuration document with its current content
// and its store.
func (settings *Settings) Manage(token gioc.Token, store Store, document json.RawMessage) error {
	if store == nil || !object(document) {
		return ErrDocument
	}
	settings.mu.Lock()
	defer settings.mu.Unlock()
	settings.configs[token] = &managed{store: store, document: clone(document), keyLocks: map[string]*sync.Mutex{}}
	return nil
}

func (settings *Settings) config(token gioc.Token) (*managed, error) {
	settings.mu.RLock()
	defer settings.mu.RUnlock()
	config, ok := settings.configs[token]
	if !ok {
		return nil, ErrUnknown
	}
	return config, nil
}

// Listen adds a listener that checks and applies changes of a document.
func (settings *Settings) Listen(token gioc.Token, listener Listener) error {
	if listener == nil {
		return ErrUnknown
	}
	return settings.add(token, &entry{listener: listener})
}

// Register appends a dynamic service to a document's lifecycle. A
// KeyedService joins its key's batch.
func (settings *Settings) Register(token gioc.Token, dynamic DynamicService) error {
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
	return settings.add(token, value)
}

func (settings *Settings) add(token gioc.Token, value *entry) error {
	config, err := settings.config(token)
	if err != nil {
		return err
	}
	config.entriesMu.Lock()
	defer config.entriesMu.Unlock()
	config.entries = append(config.entries, value)
	return nil
}

// Unregister removes a dynamic service, for example one whose owner ended.
func (settings *Settings) Unregister(token gioc.Token, dynamic DynamicService) {
	config, err := settings.config(token)
	if err != nil {
		return
	}
	config.entriesMu.Lock()
	defer config.entriesMu.Unlock()
	config.entries = slices.DeleteFunc(config.entries, func(value *entry) bool { return value.service == dynamic })
}

// Document returns a configuration document as it is saved.
func (settings *Settings) Document(token gioc.Token) (json.RawMessage, error) {
	config, err := settings.config(token)
	if err != nil {
		return nil, err
	}
	config.mu.Lock()
	defer config.mu.Unlock()
	return clone(config.document), nil
}

// UpdateDocument applies a merge patch to a managed document. The services
// whose selection changes form the update's batch: every unkeyed service
// checks the result, the batch stops in reverse registration order, the
// document is saved, every prepared service applies it and the batch starts in
// registration order. Updates of disjoint keyed batches run concurrently;
// their saves are serialized and each one is merged onto the latest document.
// A rejected change leaves storage and the services as they were. A failed
// Apply is returned after the change is saved: the saved configuration is
// what the services must reach.
func (settings *Settings) UpdateDocument(ctx context.Context, token gioc.Token, patch json.RawMessage) error {
	config, err := settings.config(token)
	if err != nil {
		return err
	}
	for {
		if err = config.update(ctx, patch); !errors.Is(err, errRetry) {
			return err
		}
	}
}

// isNil reports a nil interface or one holding a nil pointer, as a provider
// of an optional dependency returns when it is not configured.
func isNil(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	return reflected.Kind() == reflect.Pointer && reflected.IsNil()
}

// domainListener checks candidates of the domain's configuration: values from
// outside the document are bound, and the configuration is validated and
// preflighted. The candidate is the prepared value later listeners read; it
// becomes current once the change is saved.
type domainListener struct{ settings *Settings }

func (listener *domainListener) Prepare(ctx context.Context, document json.RawMessage) (Prepared, error) {
	settings := listener.settings
	current := settings.Current()
	bound, err := bind(ctx, settings.binder, document)
	if err != nil {
		return Prepared{}, fmt.Errorf("%w: %w", ErrConfiguration, err)
	}
	candidate, err := current.With(bound)
	if err == nil {
		err = candidate.ValidateUpdate()
	}
	if err != nil {
		return Prepared{}, fmt.Errorf("%w: %w", ErrConfiguration, err)
	}
	if preflight, ok := candidate.(ConfigurationPreflight); ok {
		if err = preflight.Preflight(ctx); err != nil {
			return Prepared{}, err
		}
	}
	raw, err := editable(candidate, settings.binder)
	if err != nil {
		return Prepared{}, err
	}
	return Prepared{Document: raw, Value: candidate, Apply: func(context.Context) error {
		settings.mu.Lock()
		settings.current = candidate
		settings.mu.Unlock()
		return nil
	}}, nil
}
