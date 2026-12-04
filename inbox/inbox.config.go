package inbox

import (
	"cmp"
	"errors"
	"time"

	"github.com/0x626f/react"
)

// Defaults of the Config fields left at zero.
const (
	// DefaultWindow is how long receipts are kept when Window is zero: two
	// weeks, twice outbox.DefaultRetention, so a message its producer can
	// still redeliver or replay finds its receipt.
	DefaultWindow = 14 * 24 * time.Hour
	// DefaultPurgeInterval is the purge wait when PurgeInterval is zero.
	DefaultPurgeInterval = time.Minute
	// DefaultPurgeBatch is the purge size when PurgeBatch is zero.
	DefaultPurgeBatch = 500
)

// Config configures the Service. A zero value has the one meaning
// documented on its field. It implements config.IConfig.
type Config struct {
	// Window is how long receipts are kept; DefaultWindow when zero. Size it
	// above the longest time a message can be delivered or redelivered after
	// it was produced: the producer's retry horizon and replay window
	// (outbox Retention) plus the transport's queueing time. While it is
	// positive, Accept requires ProducedAt. A negative value, for example
	// -1s, keeps receipts forever, runs no purge and never rejects by age.
	Window react.Duration `json:"window,omitempty" yaml:"window,omitempty" toml:"window,omitempty"`
	// Margin is the largest clock skew between producers and the store; at
	// least zero.
	Margin react.Duration `json:"margin,omitempty" yaml:"margin,omitempty" toml:"margin,omitempty"`
	// PurgeInterval is the wait after a partial or failed purge;
	// DefaultPurgeInterval when zero.
	PurgeInterval react.Duration `json:"purgeInterval,omitempty" yaml:"purgeInterval,omitempty" toml:"purgeInterval,omitempty"`
	// PurgeBatch is the most receipts one purge deletes; DefaultPurgeBatch
	// when zero.
	PurgeBatch int `json:"purgeBatch,omitempty" yaml:"purgeBatch,omitempty" toml:"purgeBatch,omitempty"`
}

// window is the window in force: 0 when receipts are kept forever.
func (config *Config) window() time.Duration {
	if config.Window < 0 {
		return 0
	}
	return cmp.Or(config.Window.Value(), DefaultWindow)
}

// purgeInterval is the purge wait in force.
func (config *Config) purgeInterval() time.Duration {
	return cmp.Or(config.PurgeInterval.Value(), DefaultPurgeInterval)
}

// purgeBatch is the purge size in force.
func (config *Config) purgeBatch() int {
	return cmp.Or(config.PurgeBatch, DefaultPurgeBatch)
}

// Validate checks every bound; the error is a *react.FieldError naming the
// field, wrapping ErrInvalid.
func (config *Config) Validate() error {
	if config == nil {
		return react.InvalidField(ErrInvalid, "config", "is required")
	}
	var failures []error
	invalid := func(field, reason string) { failures = append(failures, react.InvalidField(ErrInvalid, field, reason)) }
	if config.Margin < 0 {
		invalid("margin", "must not be negative")
	}
	if config.PurgeInterval < 0 {
		invalid("purgeInterval", "must not be negative")
	}
	if config.PurgeBatch < 0 {
		invalid("purgeBatch", "must not be negative")
	}
	return errors.Join(failures...)
}
