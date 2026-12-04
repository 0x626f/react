package outbox

import (
	"cmp"
	"errors"
	"time"

	"github.com/0x626f/react"
)

// Defaults of the Config fields left at zero.
const (
	// DefaultRetryBudget is the delivery attempts of a record when
	// Retry.Budget is zero.
	DefaultRetryBudget = 10
	// DefaultRetention is how long settled records are kept when Retention
	// is zero: a week.
	DefaultRetention = 7 * 24 * time.Hour
	// DefaultPurgeInterval is the purge wait when PurgeInterval is zero.
	DefaultPurgeInterval = time.Minute
	// DefaultPurgeBatch is the purge size when PurgeBatch is zero.
	DefaultPurgeBatch = 500
)

// Config configures the Service. Every bound and every switch is a
// field; a zero value has the one meaning documented on it, either a
// documented Default constant or a stated behavior. It implements
// config.IConfig.
type Config struct {
	// Workers is the number of concurrent deliveries; at least 1.
	Workers int `json:"workers" yaml:"workers" toml:"workers"`
	// ClaimBatch is the upper bound of one claim; at least 1.
	ClaimBatch int `json:"claimBatch" yaml:"claimBatch" toml:"claimBatch"`
	// LeaseDuration is how long a claim holds a record without a renewal;
	// greater than zero.
	LeaseDuration react.Duration `json:"leaseDuration" yaml:"leaseDuration" toml:"leaseDuration"`
	// LeaseMargin covers clock drift and store latency: the worker treats the
	// lease as ending LeaseMargin early. At least zero and below LeaseDuration.
	LeaseMargin react.Duration `json:"leaseMargin" yaml:"leaseMargin" toml:"leaseMargin"`
	// RenewInterval is how often a running delivery renews its lease; greater
	// than zero and below LeaseDuration − LeaseMargin.
	RenewInterval react.Duration `json:"renewInterval" yaml:"renewInterval" toml:"renewInterval"`
	// PollInterval is the wait after an empty claim or a claim error; greater
	// than zero.
	PollInterval react.Duration `json:"pollInterval" yaml:"pollInterval" toml:"pollInterval"`
	// DeliveryTimeout bounds one delivery. Zero bounds it only by the local
	// lease deadline.
	DeliveryTimeout react.Duration `json:"deliveryTimeout,omitempty" yaml:"deliveryTimeout,omitempty" toml:"deliveryTimeout,omitempty"`
	// ShutdownTimeout is how long Stop lets deliveries finish. Zero cancels
	// them at once.
	ShutdownTimeout react.Duration `json:"shutdownTimeout,omitempty" yaml:"shutdownTimeout,omitempty" toml:"shutdownTimeout,omitempty"`
	// Retry is the retry policy of failed deliveries.
	Retry Retry `json:"retry" yaml:"retry" toml:"retry"`
	// Digest makes Append write the digest attribute. A change applies to
	// appends after the update; a record without a digest compares as a
	// duplicate.
	Digest bool `json:"digest,omitempty" yaml:"digest,omitempty" toml:"digest,omitempty"`
	// Retention is how long settled records are kept: the deduplication and
	// replay window. Zero means DefaultRetention. A negative value, for
	// example -1s, keeps them forever and runs no purge.
	Retention react.Duration `json:"retention,omitempty" yaml:"retention,omitempty" toml:"retention,omitempty"`
	// PurgeInterval is the wait after a partial or failed purge;
	// DefaultPurgeInterval when zero.
	PurgeInterval react.Duration `json:"purgeInterval,omitempty" yaml:"purgeInterval,omitempty" toml:"purgeInterval,omitempty"`
	// PurgeBatch is the most records one purge deletes; DefaultPurgeBatch
	// when zero.
	PurgeBatch int `json:"purgeBatch,omitempty" yaml:"purgeBatch,omitempty" toml:"purgeBatch,omitempty"`
}

// Retry is the retry policy of failed or lost delivery attempts.
type Retry struct {
	// Delay is the first retry delay; greater than zero.
	Delay react.Duration `json:"delay" yaml:"delay" toml:"delay"`
	// MaxDelay caps the exponential growth. Zero keeps the delay constant.
	// Otherwise at least Delay.
	MaxDelay react.Duration `json:"maxDelay,omitempty" yaml:"maxDelay,omitempty" toml:"maxDelay,omitempty"`
	// Budget is the maximum number of delivery attempts, after which the
	// record fails. Zero means DefaultRetryBudget. A negative value, for
	// example -1, means no limit: a record that keeps failing, or keeps
	// crashing its worker, is then retried for ever.
	Budget int `json:"budget,omitempty" yaml:"budget,omitempty" toml:"budget,omitempty"`
}

// limit is the budget in force: 0 for no limit.
func (retry Retry) limit() int {
	if retry.Budget < 0 {
		return 0
	}
	return cmp.Or(retry.Budget, DefaultRetryBudget)
}

// tracksAttempts reports whether the policy needs the attempts attribute of a
// failed attempt: a budget or a growing delay. A takeover always counts.
func (retry Retry) tracksAttempts() bool {
	return retry.limit() > 0 || retry.MaxDelay > retry.Delay
}

// retention is the retention in force: 0 when records are kept forever.
func (config *Config) retention() time.Duration {
	if config.Retention < 0 {
		return 0
	}
	return cmp.Or(config.Retention.Value(), DefaultRetention)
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
	lease := config.LeaseDuration.Value()
	margin := config.LeaseMargin.Value()
	var failures []error
	invalid := func(field, reason string) { failures = append(failures, react.InvalidField(ErrInvalid, field, reason)) }
	if config.Workers < 1 {
		invalid("workers", "must be at least 1")
	}
	if config.ClaimBatch < 1 {
		invalid("claimBatch", "must be at least 1")
	}
	if lease <= 0 {
		invalid("leaseDuration", "must be greater than zero")
	}
	if margin < 0 || margin >= lease {
		invalid("leaseMargin", "must be at least zero and below leaseDuration")
	}
	if config.RenewInterval <= 0 || config.RenewInterval.Value() >= lease-margin {
		invalid("renewInterval", "must be greater than zero and below leaseDuration − leaseMargin")
	}
	if config.PollInterval <= 0 {
		invalid("pollInterval", "must be greater than zero")
	}
	if config.DeliveryTimeout < 0 {
		invalid("deliveryTimeout", "must not be negative")
	}
	if config.ShutdownTimeout < 0 {
		invalid("shutdownTimeout", "must not be negative")
	}
	if config.Retry.Delay <= 0 {
		invalid("retry.delay", "must be greater than zero")
	}
	if config.Retry.MaxDelay < 0 || (config.Retry.MaxDelay > 0 && config.Retry.MaxDelay < config.Retry.Delay) {
		invalid("retry.maxDelay", "must be zero or at least retry.delay")
	}
	if config.PurgeInterval < 0 {
		invalid("purgeInterval", "must not be negative")
	}
	if config.PurgeBatch < 0 {
		invalid("purgeBatch", "must not be negative")
	}
	return errors.Join(failures...)
}
