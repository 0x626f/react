// Package runtime owns runtime updates and settings management: the runtime
// configuration service that holds the application's process services and
// managed configurations, the domain's settings and the services that follow
// them. Everything is built once by injection; a settings change stops the
// services that follow it, saves it and starts them again. It knows nothing
// about what a service does with its settings; that belongs to the
// application.
package runtime

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/0x626f/gioc"
)

var (
	// ConfigurationServiceToken resolves the application's RuntimeConfigurationService.
	ConfigurationServiceToken = gioc.NewToken("RuntimeConfigurationService")
	// ManagedSettingsToken names the application's managed configuration.
	ManagedSettingsToken = gioc.NewToken("ApplicationManagedSettings")
)

// Options configure the runtime module.
type Options struct {
	// Name is the service the status reports.
	Name string
	// ErrorCodes maps a failure to the ErrorCode of the status; see
	// Services.UseErrorCodes.
	ErrorCodes func(error) string
}

// Module provides the runtime configuration service and the domain's services
// to the whole application. The settings service (SettingsServiceToken) is
// provided by the application shell.
func Module(options Options) *gioc.Module {
	return gioc.NewModule("ApplicationRuntime").Global().Provide(
		gioc.ValueProvider(ConfigurationServiceToken, NewConfigurationService(), true),
		gioc.FactoryProvider(ServicesToken, gioc.NewFactory(servicesInjections, gioc.Singleton, func(values gioc.Injections) (*Services, error) {
			return newServices(options, values)
		}), true),
	)
}

var (
	// ErrConfiguration rejects a candidate configuration.
	ErrConfiguration = errors.New("runtime: invalid service configuration")
	// ErrState rejects a request the runtime cannot take in its state.
	ErrState = errors.New("runtime: invalid settings state")
)

// State is the lifecycle state of the domain's services.
type State string

const (
	Stopped State = "stopped"
	Running State = "running"
	Failed  State = "failed"
)

// Status reports the domain's services. Phase is idle, starting or draining;
// ErrorCode names the failure of a Failed state (see Services.UseErrorCodes).
type Status struct {
	Service   string `json:"service"`
	State     State  `json:"state"`
	Phase     string `json:"phase"`
	ErrorCode string `json:"errorCode,omitempty"`
}

// ConfigurationPreflight checks external requirements before instances are stopped.
type ConfigurationPreflight interface {
	Preflight(context.Context) error
}

// ConfigurationRestorer upgrades persisted settings before application startup.
type ConfigurationRestorer interface {
	RestoreServiceConfiguration(json.RawMessage) error
}

// SettingsSelector is implemented by a configuration whose instance follows only
// part of its document; keyed services follow the rest. A change outside the
// selection is validated and saved without restarting the instance.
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

// BindingDescriber is a binder that summarizes a bound document for debug
// traces, without secrets or endpoint paths.
type BindingDescriber interface {
	Describe(json.RawMessage) map[string]string
}

// Initializer is a store that may be empty before its first save: Empty
// reports whether a Load error means no document is saved yet, and Initialize
// saves the first one.
type Initializer interface {
	Empty(error) bool
	Initialize(context.Context, json.RawMessage) error
}
