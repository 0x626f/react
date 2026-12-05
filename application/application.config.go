package application

import (
	"cmp"
	"errors"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// DefaultShutdownTimeout bounds the shutdown hooks together when
// Configuration.ShutdownTimeout is zero. It stays under the 30 second grace
// period Kubernetes gives a pod after SIGTERM, so the process can still report
// the hooks that hang before it is killed.
const DefaultShutdownTimeout = 25 * time.Second

// ProvideConfig provides config under ConfigToken, exported. Use it for a
// configuration built in code; project a loaded one with
// config.Provider(ConfigToken, …) instead.
func ProvideConfig(config *Configuration) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}

// Configuration is the application's name, instance identity and shutdown
// budget: the values a deployment tunes. Provide it under ConfigToken: load
// it with application/config, as a field of the application's configuration
// projected with config.Provider, or build it with Config and the With
// methods and provide it with ProvideConfig. Every zero field but Name has the
// meaning documented on it. It implements config.IConfig.
type Configuration struct {
	// Name names the application (react.ApplicationNameToken). It is
	// required.
	Name string `env:"APPLICATION_NAME" json:"name,omitempty" yaml:"name,omitempty" toml:"name,omitempty"`
	// Id identifies this instance (react.ApplicationIdToken); empty generates
	// "application-id-<uuid>" once per container. A generated ID is unique
	// only per process start: set it where instances must be told apart
	// across restarts (leases, logs, broker connections).
	Id string `env:"APPLICATION_ID" json:"id,omitempty" yaml:"id,omitempty" toml:"id,omitempty"`
	// Tag names the deployment (react.ApplicationTagToken); empty generates
	// "application-tag-<uuid>" once per container.
	Tag string `env:"APPLICATION_TAG" json:"tag,omitempty" yaml:"tag,omitempty" toml:"tag,omitempty"`
	// ShutdownTimeout bounds the time Shutdown, and so Process.Run, waits for
	// the shutdown hooks together. When it passes, Shutdown stops waiting, ends
	// the context and reports the hooks that did not finish
	// (ErrShutdownTimeout), so the process can exit. DefaultShutdownTimeout
	// when zero; it must not be negative. Keep it under the time the platform
	// waits between SIGTERM and SIGKILL.
	ShutdownTimeout react.Duration `env:"APPLICATION_SHUTDOWN_TIMEOUT" json:"shutdownTimeout,omitempty" yaml:"shutdownTimeout,omitempty" toml:"shutdownTimeout,omitempty"`
	// CloseTimeout is the part of the shutdown timeout kept for the close
	// hooks (AddHook). The pre-shutdown hooks get the rest; when they overrun
	// it, Shutdown stops waiting for them and starts the close hooks anyway,
	// so leases are released and connections closed even after a slow drain.
	// The close hooks then get what is left of the shutdown timeout, at least
	// the close timeout. A fifth of the shutdown timeout when zero; it must
	// not be negative and must be below the shutdown timeout.
	CloseTimeout react.Duration `env:"APPLICATION_CLOSE_TIMEOUT" json:"closeTimeout,omitempty" yaml:"closeTimeout,omitempty" toml:"closeTimeout,omitempty"`
}

// Config returns the default Configuration: no name, which WithName must set,
// a generated instance ID and tag, a DefaultShutdownTimeout shutdown timeout,
// and a fifth of it for the close hooks. Override a value with the With
// methods.
func Config() *Configuration {
	return &Configuration{ShutdownTimeout: react.Duration(DefaultShutdownTimeout)}
}

// WithName sets the application name, replacing any set before.
func (config *Configuration) WithName(name string) *Configuration {
	config.Name = name
	return config
}

// WithId sets the instance ID, replacing any set before.
func (config *Configuration) WithId(id string) *Configuration {
	config.Id = id
	return config
}

// WithTag sets the deployment tag, replacing any set before.
func (config *Configuration) WithTag(tag string) *Configuration {
	config.Tag = tag
	return config
}

// WithShutdownTimeout sets the shutdown timeout, replacing any set before.
func (config *Configuration) WithShutdownTimeout(timeout time.Duration) *Configuration {
	config.ShutdownTimeout = react.Duration(timeout)
	return config
}

// WithCloseTimeout sets the close timeout, replacing any set before.
func (config *Configuration) WithCloseTimeout(timeout time.Duration) *Configuration {
	config.CloseTimeout = react.Duration(timeout)
	return config
}

// Validate checks the name and the timeouts; the error is a
// *react.FieldError naming the field, wrapping ErrBootstrap. A nil
// Configuration is invalid.
func (config *Configuration) Validate() error {
	if config == nil {
		return react.InvalidField(ErrBootstrap, "application", "configuration is required")
	}
	var failures []error
	if config.Name == "" {
		failures = append(failures, react.InvalidField(ErrBootstrap, "name", "is required"))
	}
	if config.ShutdownTimeout < 0 {
		failures = append(failures, react.InvalidField(ErrBootstrap, "shutdownTimeout", "must not be negative"))
	}
	if config.CloseTimeout < 0 {
		failures = append(failures, react.InvalidField(ErrBootstrap, "closeTimeout", "must not be negative"))
	} else if config.CloseTimeout > 0 && config.ShutdownTimeout >= 0 && config.CloseTimeout.Value() >= config.shutdownTimeout() {
		failures = append(failures, react.InvalidField(ErrBootstrap, "closeTimeout", "must be below the shutdown timeout"))
	}
	return errors.Join(failures...)
}

// shutdownTimeout is the shutdown timeout in force.
func (config *Configuration) shutdownTimeout() time.Duration {
	return cmp.Or(config.ShutdownTimeout.Value(), DefaultShutdownTimeout)
}

// closeTimeout is the close timeout in force.
func (config *Configuration) closeTimeout() time.Duration {
	return cmp.Or(config.CloseTimeout.Value(), config.shutdownTimeout()/5)
}
