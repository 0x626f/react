package lease

import (
	"cmp"
	"errors"
	"fmt"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

const (
	// DefaultTTL is how long a lease outlives its last refresh when
	// Configuration.TTL is zero.
	DefaultTTL = 30 * time.Minute
	// DefaultRefresh is how often held leases are extended when
	// Configuration.Refresh is zero.
	DefaultRefresh = 10 * time.Minute
	// DefaultCallTimeout bounds one store call when Configuration.CallTimeout
	// is zero.
	DefaultCallTimeout = 3 * time.Second
)

// ProvideConfig provides config under ConfigToken, exported. Use it for a
// configuration built in code; project a loaded one with
// config.Provider(ConfigToken, …) instead.
func ProvideConfig(config *Configuration) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}

// Configuration is the registry's timing: the values a deployment tunes.
// Provide it under ConfigToken: load it with application/config, as a field
// of the application's configuration projected with config.Provider, or
// build it with Config and the With methods and provide it with
// ProvideConfig. No field may be negative, and the refresh interval in force must be
// shorter than the TTL in force. It implements config.IConfig.
type Configuration struct {
	// TTL is how long a lease lasts without a refresh; DefaultTTL when zero.
	TTL react.Duration `env:"LEASE_TTL" json:"ttl,omitempty" yaml:"ttl,omitempty" toml:"ttl,omitempty"`
	// Refresh is how often a held lease is refreshed; DefaultRefresh when
	// zero.
	Refresh react.Duration `env:"LEASE_REFRESH" json:"refresh,omitempty" yaml:"refresh,omitempty" toml:"refresh,omitempty"`
	// CallTimeout bounds each store call; DefaultCallTimeout when zero.
	CallTimeout react.Duration `env:"LEASE_CALL_TIMEOUT" json:"callTimeout,omitempty" yaml:"callTimeout,omitempty" toml:"callTimeout,omitempty"`
}

// Config returns the default Configuration: DefaultTTL, DefaultRefresh and
// DefaultCallTimeout. Override a value with the With methods.
func Config() *Configuration {
	return &Configuration{
		TTL:         react.Duration(DefaultTTL),
		Refresh:     react.Duration(DefaultRefresh),
		CallTimeout: react.Duration(DefaultCallTimeout),
	}
}

// WithTTL sets how long a lease lasts without a refresh, replacing any set
// before.
func (config *Configuration) WithTTL(ttl time.Duration) *Configuration {
	config.TTL = react.Duration(ttl)
	return config
}

// WithRefresh sets how often a held lease is refreshed, replacing any set
// before.
func (config *Configuration) WithRefresh(refresh time.Duration) *Configuration {
	config.Refresh = react.Duration(refresh)
	return config
}

// WithCallTimeout sets the bound of each store call, replacing any set before.
func (config *Configuration) WithCallTimeout(timeout time.Duration) *Configuration {
	config.CallTimeout = react.Duration(timeout)
	return config
}

// Validate checks the durations; the error is a *react.FieldError naming the
// field, wrapping ErrInvalid. A nil Configuration is invalid.
func (config *Configuration) Validate() error {
	if config == nil {
		return react.InvalidField(ErrInvalid, "lease", "configuration is required")
	}
	var failures []error
	invalid := func(field, reason string) { failures = append(failures, react.InvalidField(ErrInvalid, field, reason)) }
	if config.TTL < 0 {
		invalid("ttl", "must not be negative")
	}
	if config.Refresh < 0 {
		invalid("refresh", "must not be negative")
	}
	if config.CallTimeout < 0 {
		invalid("callTimeout", "must not be negative")
	}
	if config.TTL >= 0 && config.Refresh >= 0 && config.refresh() >= config.ttl() {
		invalid("refresh", fmt.Sprintf("(%s) must be shorter than the ttl (%s)", config.refresh(), config.ttl()))
	}
	return errors.Join(failures...)
}

// ttl is the TTL in force.
func (config *Configuration) ttl() time.Duration {
	return cmp.Or(config.TTL.Value(), DefaultTTL)
}

// refresh is the refresh interval in force.
func (config *Configuration) refresh() time.Duration {
	return cmp.Or(config.Refresh.Value(), DefaultRefresh)
}

// callTimeout is the store call bound in force.
func (config *Configuration) callTimeout() time.Duration {
	return cmp.Or(config.CallTimeout.Value(), DefaultCallTimeout)
}
