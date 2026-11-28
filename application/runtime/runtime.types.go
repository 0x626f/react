// Package runtime owns the application's runtime: the lifecycle of its process
// and domain services (Service) and its managed settings (Settings). Settings
// restores the domain's typed Configuration once, checks every change before
// anything stops, saves it and propagates it to the dynamic services that
// follow it; Service starts the domain's components in order and restarts them
// when the settings they follow change. Everything is built once by injection.
// The runtime knows nothing about what a service does with its settings.
package runtime

import (
	"context"
	"encoding/json"
	"errors"
)

var (
	// ErrConfiguration rejects a candidate configuration.
	ErrConfiguration = errors.New("runtime: invalid service configuration")
	// ErrState rejects a request the runtime cannot take in its state.
	ErrState = errors.New("runtime: invalid settings state")
	// ErrUnknown reports a configuration document that is not managed.
	ErrUnknown = errors.New("runtime: configuration is not managed")
	// ErrDocument reports a configuration that is not a JSON object.
	ErrDocument = errors.New("runtime: configuration must be an object")
	// ErrNotEditable reports the removal of a field the configuration does not have.
	ErrNotEditable = errors.New("runtime: configuration field is not editable")
	// ErrStarted rejects a process service registered after the application runs.
	ErrStarted = errors.New("runtime: register process services before Run")
)

// State is the lifecycle state of the domain's services.
type State string

const (
	Stopped State = "stopped"
	Running State = "running"
	Failed  State = "failed"
)

// Status reports the domain's services. Phase is idle, starting or draining;
// ErrorCode names the failure of a Failed state (see Service.UseErrorCodes).
type Status struct {
	Service   string `json:"service"`
	State     State  `json:"state"`
	Phase     string `json:"phase"`
	ErrorCode string `json:"errorCode,omitempty"`
}

// Configuration is a domain's managed settings. ServiceConfiguration is the
// saved, editable form; ApplyServiceConfiguration replaces the editable
// settings and rejects unknown fields; With prepares a candidate without
// changing these settings, keeping their dependencies. Optional behaviour:
// ConfigurationPreflight, FileSettings, SettingsSelector, ConfigurationBinder
// and ConfigurationRestorer.
type Configuration interface {
	ServiceConfiguration() any
	ApplyServiceConfiguration(json.RawMessage) error
	ValidateUpdate() error
	With(json.RawMessage) (Configuration, error)
}

// ConfigurationPreflight checks external requirements before instances are stopped.
type ConfigurationPreflight interface {
	Preflight(context.Context) error
}

// ConfigurationRestorer upgrades persisted settings before application startup.
type ConfigurationRestorer interface {
	RestoreServiceConfiguration(json.RawMessage) error
}

// SettingsSelector is implemented by a configuration whose services follow only
// part of its document; keyed services follow the rest. A change outside the
// selection is validated and saved without restarting the services.
type SettingsSelector interface {
	SelectSettings(json.RawMessage) (json.RawMessage, error)
}

// FileSettings is implemented by a configuration whose application file names
// editable settings. The returned value is the settings exactly as the file
// gives them, before defaults; at startup the fields it names override the
// saved ones and every other saved setting is kept.
type FileSettings interface {
	FileSettings() any
}

// ConfigurationBinder adds values resolved outside the saved configuration
// (Bind) for the running application and removes them before saving (Unbind).
type ConfigurationBinder interface {
	Bind(context.Context, json.RawMessage) (json.RawMessage, error)
	Unbind(json.RawMessage) (json.RawMessage, error)
}

// Store persists one configuration document, for example as one database row.
// A Store that may be empty before its first save also implements Initializer.
type Store interface {
	Load(context.Context) (json.RawMessage, error)
	Save(context.Context, json.RawMessage) error
}

// Initializer is a store that may be empty before its first save: Empty
// reports whether a Load error means no document is saved yet, and Initialize
// saves the first one.
type Initializer interface {
	Empty(error) bool
	Initialize(context.Context, json.RawMessage) error
}

// ProcessService serves until its context ends. Constructors register it with
// the runtime Service; the application starts it on Run.
type ProcessService interface {
	Run(context.Context) error
}

// DynamicService follows a managed configuration document. Registration order
// is dependency order: stop reverses it; start preserves it.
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

// KeyedService is a dynamic service of one key. Updates that change only the
// selections of different keys run concurrently: one key's drain never waits
// for another's. A keyed service never stops the services registered after it.
type KeyedService interface {
	DynamicService
	Selector
	Key() string
}

type preparedValueKey struct{}

// PreparedValue returns the typed candidate an earlier listener prepared in
// the current update, or nil.
func PreparedValue(ctx context.Context) any { return ctx.Value(preparedValueKey{}) }
