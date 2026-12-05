package runtime

import (
	"cmp"
	"errors"
	"time"

	"github.com/0x626f/react"
)

// DefaultShutdownDuration bounds the stop of every running service at
// application shutdown when Configuration.ShutdownDuration is zero. It fits
// the pre-shutdown part of application.DefaultShutdownTimeout; the close hooks
// after it keep their own part (application.Configuration.CloseTimeout).
const DefaultShutdownDuration = 20 * time.Second

// Configuration bounds the calls the ConfigurationService makes: the values
// a deployment tunes. Provide it under ConfigToken: load it with
// application/config, as a field of the application's configuration
// projected with config.Provider, or build it with Config and the With
// methods and provide it with ProvideConfig. No field may be negative. It
// implements config.IConfig.
type Configuration struct {
	// StartDuration bounds each service's Start. Zero leaves the parent
	// context's own deadline.
	StartDuration react.Duration `env:"RUNTIME_START_DURATION" json:"startDuration,omitempty" yaml:"startDuration,omitempty" toml:"startDuration,omitempty"`
	// StopDuration bounds each service's Stop. Zero leaves the parent
	// context's own deadline.
	StopDuration react.Duration `env:"RUNTIME_STOP_DURATION" json:"stopDuration,omitempty" yaml:"stopDuration,omitempty" toml:"stopDuration,omitempty"`
	// UpdateDuration bounds each service's Update and each store Load and
	// Save. Zero leaves the parent context's own deadline.
	UpdateDuration react.Duration `env:"RUNTIME_UPDATE_DURATION" json:"updateDuration,omitempty" yaml:"updateDuration,omitempty" toml:"updateDuration,omitempty"`
	// ShutdownDuration bounds the stop of every running service when the
	// application shuts down; DefaultShutdownDuration when zero. Keep it
	// under the pre-shutdown part of the application's shutdown timeout,
	// which bounds every shutdown hook together.
	ShutdownDuration react.Duration `env:"RUNTIME_SHUTDOWN_DURATION" json:"shutdownDuration,omitempty" yaml:"shutdownDuration,omitempty" toml:"shutdownDuration,omitempty"`
}

// Config returns the default Configuration: no deadline of its own on a
// start, stop or update, and DefaultShutdownDuration for the stop of every
// service at application shutdown. Override a value with the With methods.
func Config() *Configuration {
	return &Configuration{ShutdownDuration: react.Duration(DefaultShutdownDuration)}
}

// WithStartDuration sets the bound of each Start, replacing any set before.
func (config *Configuration) WithStartDuration(duration time.Duration) *Configuration {
	config.StartDuration = react.Duration(duration)
	return config
}

// WithStopDuration sets the bound of each Stop, replacing any set before.
func (config *Configuration) WithStopDuration(duration time.Duration) *Configuration {
	config.StopDuration = react.Duration(duration)
	return config
}

// WithUpdateDuration sets the bound of each Update, Load and Save, replacing
// any set before.
func (config *Configuration) WithUpdateDuration(duration time.Duration) *Configuration {
	config.UpdateDuration = react.Duration(duration)
	return config
}

// WithShutdownDuration sets the bound of the stop at application shutdown,
// replacing any set before.
func (config *Configuration) WithShutdownDuration(duration time.Duration) *Configuration {
	config.ShutdownDuration = react.Duration(duration)
	return config
}

// Validate rejects a negative duration; the error is a *react.FieldError
// naming the field, wrapping ErrInvalid. A nil Configuration is invalid.
func (config *Configuration) Validate() error {
	if config == nil {
		return react.InvalidField(ErrInvalid, "runtime", "configuration is required")
	}
	var failures []error
	for _, bound := range []struct {
		field    string
		duration react.Duration
	}{
		{"startDuration", config.StartDuration},
		{"stopDuration", config.StopDuration},
		{"updateDuration", config.UpdateDuration},
		{"shutdownDuration", config.ShutdownDuration},
	} {
		if bound.duration < 0 {
			failures = append(failures, react.InvalidField(ErrInvalid, bound.field, "must not be negative"))
		}
	}
	return errors.Join(failures...)
}

// shutdownDuration is the shutdown bound in force.
func (config *Configuration) shutdownDuration() time.Duration {
	return cmp.Or(config.ShutdownDuration.Value(), DefaultShutdownDuration)
}
