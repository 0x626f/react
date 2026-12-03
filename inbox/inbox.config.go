package inbox

import (
	"errors"

	"github.com/0x626f/react"
)

// Config configures the Service. A zero value has the one meaning
// documented on its field. It implements config.IConfig.
type Config struct {
	// Window is how long receipts are kept. Zero keeps them forever, runs no
	// purge and never rejects by age. Size it above the longest time a message
	// can wait before its first delivery: the producer's retry horizon plus
	// the transport's queueing time.
	Window react.Duration `json:"window,omitempty" yaml:"window,omitempty" toml:"window,omitempty"`
	// Margin is the largest clock skew between producers and the store; at
	// least zero.
	Margin react.Duration `json:"margin,omitempty" yaml:"margin,omitempty" toml:"margin,omitempty"`
	// PurgeInterval is the wait after a partial or failed purge; greater than
	// zero when Window is.
	PurgeInterval react.Duration `json:"purgeInterval,omitempty" yaml:"purgeInterval,omitempty" toml:"purgeInterval,omitempty"`
	// PurgeBatch is the most receipts one purge deletes; at least 1 when
	// Window is greater than zero.
	PurgeBatch int `json:"purgeBatch,omitempty" yaml:"purgeBatch,omitempty" toml:"purgeBatch,omitempty"`
}

// Validate checks every bound; the error is a *react.FieldError naming the
// field, wrapping ErrInvalid.
func (config *Config) Validate() error {
	if config == nil {
		return react.InvalidField(ErrInvalid, "config", "is required")
	}
	var failures []error
	invalid := func(field, reason string) { failures = append(failures, react.InvalidField(ErrInvalid, field, reason)) }
	if config.Window < 0 {
		invalid("window", "must not be negative")
	}
	if config.Margin < 0 {
		invalid("margin", "must not be negative")
	}
	if config.Window > 0 {
		if config.PurgeInterval <= 0 {
			invalid("purgeInterval", "must be greater than zero when window is set")
		}
		if config.PurgeBatch < 1 {
			invalid("purgeBatch", "must be at least 1 when window is set")
		}
	}
	return errors.Join(failures...)
}
