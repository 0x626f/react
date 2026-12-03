package outbox

import (
	"errors"

	"github.com/0x626f/react"
)

// Config configures the Service. Every bound and every switch is a
// field; a zero value has the one meaning documented on it, and there is no
// hidden default or limit. It implements config.IConfig.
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
	// replay window. Zero keeps them forever and runs no purge.
	Retention react.Duration `json:"retention,omitempty" yaml:"retention,omitempty" toml:"retention,omitempty"`
	// PurgeInterval is the wait after a partial or failed purge; greater than
	// zero when Retention is.
	PurgeInterval react.Duration `json:"purgeInterval,omitempty" yaml:"purgeInterval,omitempty" toml:"purgeInterval,omitempty"`
	// PurgeBatch is the most records one purge deletes; at least 1 when
	// Retention is greater than zero.
	PurgeBatch int `json:"purgeBatch,omitempty" yaml:"purgeBatch,omitempty" toml:"purgeBatch,omitempty"`
}

// Retry is the retry policy of failed or lost delivery attempts.
type Retry struct {
	// Delay is the first retry delay; greater than zero.
	Delay react.Duration `json:"delay" yaml:"delay" toml:"delay"`
	// MaxDelay caps the exponential growth. Zero keeps the delay constant.
	// Otherwise at least Delay.
	MaxDelay react.Duration `json:"maxDelay,omitempty" yaml:"maxDelay,omitempty" toml:"maxDelay,omitempty"`
	// Budget is the maximum number of delivery attempts. Zero means no limit.
	Budget int `json:"budget,omitempty" yaml:"budget,omitempty" toml:"budget,omitempty"`
}

// tracksAttempts reports whether the policy needs the attempts attribute: a
// budget or a growing delay.
func (retry Retry) tracksAttempts() bool {
	return retry.Budget > 0 || retry.MaxDelay > retry.Delay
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
	if config.Retry.Budget < 0 {
		invalid("retry.budget", "must not be negative")
	}
	if config.Retention < 0 {
		invalid("retention", "must not be negative")
	}
	if config.Retention > 0 {
		if config.PurgeInterval <= 0 {
			invalid("purgeInterval", "must be greater than zero when retention is set")
		}
		if config.PurgeBatch < 1 {
			invalid("purgeBatch", "must be at least 1 when retention is set")
		}
	}
	return errors.Join(failures...)
}
