package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/0x626f/gioc"
)

var (
	// SettingsToken resolves the domain's initial settings: the typed Settings
	// with the dependencies their validation and preflight use. The domain
	// provides it; the runtime restores the saved settings onto it.
	SettingsToken = gioc.NewToken("DomainSettings")
	// SettingsServiceToken resolves the application's SettingsService.
	SettingsServiceToken = gioc.NewToken("RuntimeSettings")
)

// Settings is a domain's managed settings. ServiceConfiguration is the saved,
// editable form; ApplyServiceConfiguration replaces the editable settings and
// rejects unknown fields; With prepares a candidate without changing these
// settings, keeping their dependencies. Optional behaviour: Preflight
// (ConfigurationPreflight), FileSettings, SettingsSelector, ConfigurationBinder
// and ConfigurationRestorer.
type Settings interface {
	ServiceConfiguration() any
	ApplyServiceConfiguration(json.RawMessage) error
	ValidateUpdate() error
	With(json.RawMessage) (Settings, error)
}

// operationTimeout bounds restoring and checking settings.
const operationTimeout = 30 * time.Second

// SettingsService holds the application's managed settings. It restores them
// once, before anything starts, and follows the managed configuration as its
// first listener: a candidate is bound, validated and preflighted before
// anything stops, and adopted once it is saved. Services read Current when
// they start.
type SettingsService struct {
	mu      sync.RWMutex
	current Settings
	binder  ConfigurationBinder
	service *RuntimeConfigurationService
	tracer  Tracer
}

var _ Listener = (*SettingsService)(nil)

// NewSettingsService restores the saved settings onto seed: a first start saves
// the validated seed, the settings the application file names override the
// saved ones, and shared values are bound. It then manages the document with
// the configuration service.
func NewSettingsService(ctx context.Context, seed Settings, store Store, service *RuntimeConfigurationService) (*SettingsService, error) {
	if seed == nil || store == nil || service == nil {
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
	settings := &SettingsService{current: seed, binder: binder, service: service}
	if err = service.Manage(ManagedSettingsToken, store, document); err != nil {
		return nil, err
	}
	return settings, service.Listen(ManagedSettingsToken, settings)
}

// UseTracer records the steps of settings updates with tracer, for example a
// LogTracer; nil disables tracing.
func (settings *SettingsService) UseTracer(tracer Tracer) {
	settings.mu.Lock()
	defer settings.mu.Unlock()
	settings.tracer = tracer
}

func (settings *SettingsService) currentTracer() Tracer {
	settings.mu.RLock()
	defer settings.mu.RUnlock()
	return settings.tracer
}

// Current returns the settings the services run with.
func (settings *SettingsService) Current() Settings {
	settings.mu.RLock()
	defer settings.mu.RUnlock()
	return settings.current
}

// CurrentOf returns the current settings as the domain's type.
func CurrentOf[T Settings](settings *SettingsService) T {
	value, _ := settings.Current().(T)
	return value
}

// Saved returns the settings in their saved form, without bound shared values.
func (settings *SettingsService) Saved() json.RawMessage {
	raw, _ := editable(settings.Current(), settings.binder)
	return raw
}

// Update applies a merge patch: the change is checked, saved and then
// propagated to the services that follow it.
func (settings *SettingsService) Update(ctx context.Context, patch json.RawMessage) error {
	if !object(patch) {
		return ErrState
	}
	if tracer := settings.currentTracer(); tracer != nil {
		ctx = tracer.Begin(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	return settings.service.Update(ctx, ManagedSettingsToken, patch)
}

// Preflight checks the current settings' external requirements.
func (settings *SettingsService) Preflight(ctx context.Context) error {
	if preflight, ok := settings.Current().(ConfigurationPreflight); ok {
		return preflight.Preflight(ctx)
	}
	return nil
}

// Prepare checks a candidate document: shared values are bound, and the
// settings are validated and preflighted. The candidate is the prepared
// value later listeners read; it becomes current once the change is saved.
func (settings *SettingsService) Prepare(ctx context.Context, document json.RawMessage) (Prepared, error) {
	settings.mu.RLock()
	current, tracer := settings.current, settings.tracer
	settings.mu.RUnlock()
	trace := func(ctx context.Context, step string, started time.Time, err error, fields map[string]string) {
		if tracer != nil {
			tracer.Step(ctx, step, time.Since(started), err, fields)
		}
	}
	started := time.Now()
	bound, err := bind(ctx, settings.binder, document)
	trace(ctx, "bind", started, err, describe(settings.binder, bound))
	if err != nil {
		return Prepared{}, fmt.Errorf("%w: %w", ErrConfiguration, err)
	}
	started = time.Now()
	candidate, err := current.With(bound)
	if err == nil {
		err = candidate.ValidateUpdate()
	}
	trace(ctx, "validate", started, err, nil)
	if err != nil {
		return Prepared{}, fmt.Errorf("%w: %w", ErrConfiguration, err)
	}
	if preflight, ok := candidate.(ConfigurationPreflight); ok {
		started = time.Now()
		err = preflight.Preflight(ctx)
		trace(ctx, "preflight", started, err, nil)
		if err != nil {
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

// Select is the part of a document the domain's services follow: all of it,
// unless the settings select a part (SettingsSelector).
func (settings *SettingsService) Select(document json.RawMessage) (json.RawMessage, error) {
	if selector, ok := settings.Current().(SettingsSelector); ok {
		return selector.SelectSettings(document)
	}
	return document, nil
}
