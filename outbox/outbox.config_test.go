package outbox

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/0x626f/react"
)

func validConfig() Config {
	return Config{
		Workers:       2,
		ClaimBatch:    10,
		LeaseDuration: react.Duration(time.Minute),
		LeaseMargin:   react.Duration(time.Second),
		RenewInterval: react.Duration(10 * time.Second),
		PollInterval:  react.Duration(time.Second),
		Retry:         Retry{Delay: react.Duration(time.Second)},
	}
}

func TestOutboxConfigValidateRejectsEachInvalidField(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
		field  string
	}{
		{"no workers", func(config *Config) { config.Workers = 0 }, "workers"},
		{"no claim batch", func(config *Config) { config.ClaimBatch = 0 }, "claimBatch"},
		{"no lease", func(config *Config) { config.LeaseDuration = 0 }, "leaseDuration"},
		{"negative margin", func(config *Config) { config.LeaseMargin = -1 }, "leaseMargin"},
		{"margin as long as the lease", func(config *Config) { config.LeaseMargin = config.LeaseDuration }, "leaseMargin"},
		{"no renew interval", func(config *Config) { config.RenewInterval = 0 }, "renewInterval"},
		{"renew interval past the usable lease", func(config *Config) { config.RenewInterval = react.Duration(59 * time.Second) }, "renewInterval"},
		{"no poll interval", func(config *Config) { config.PollInterval = 0 }, "pollInterval"},
		{"negative delivery timeout", func(config *Config) { config.DeliveryTimeout = -1 }, "deliveryTimeout"},
		{"negative shutdown timeout", func(config *Config) { config.ShutdownTimeout = -1 }, "shutdownTimeout"},
		{"no retry delay", func(config *Config) { config.Retry.Delay = 0 }, "retry.delay"},
		{"max delay below the delay", func(config *Config) { config.Retry.MaxDelay = react.Duration(time.Millisecond) }, "retry.maxDelay"},
		{"negative max delay", func(config *Config) { config.Retry.MaxDelay = -1 }, "retry.maxDelay"},
		{"negative purge interval", func(config *Config) { config.PurgeInterval = -1 }, "purgeInterval"},
		{"negative purge batch", func(config *Config) { config.PurgeBatch = -1 }, "purgeBatch"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := validConfig()
			test.mutate(&config)
			err := config.Validate()
			var invalid *react.FieldError
			if !errors.Is(err, ErrInvalid) || !errors.As(err, &invalid) || invalid.Field != test.field {
				t.Fatalf("Validate() = %v, want ErrInvalid naming %s", err, test.field)
			}
		})
	}
}

func TestOutboxConfigValidateAcceptsValidConfigs(t *testing.T) {
	config := validConfig()
	if err := config.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
	config.Retention, config.PurgeInterval, config.PurgeBatch = react.Duration(time.Hour), react.Duration(time.Minute), 100
	config.Retry = Retry{Delay: react.Duration(time.Second), MaxDelay: react.Duration(time.Minute), Budget: 5}
	if err := config.Validate(); err != nil {
		t.Fatalf("Validate() with retention and a budget = %v", err)
	}
	config.Retention, config.Retry.Budget = -1, -1
	if err := config.Validate(); err != nil {
		t.Fatalf("Validate() keeping records forever with no budget = %v", err)
	}
	if err := (*Config)(nil).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil Validate() = %v, want ErrInvalid", err)
	}
}

func TestOutboxConfigValidateReportsEveryProblem(t *testing.T) {
	config := validConfig()
	config.Workers, config.PollInterval = 0, 0
	err := config.Validate()
	if err == nil || !errors.Is(err, ErrInvalid) {
		t.Fatalf("Validate() = %v, want ErrInvalid", err)
	}
	if message := err.Error(); !strings.Contains(message, "workers") || !strings.Contains(message, "pollInterval") {
		t.Fatalf("Validate() = %q, want both fields named", message)
	}
}

func TestRetryTracksAttemptsOnlyForABudgetOrAGrowingDelay(t *testing.T) {
	second := react.Duration(time.Second)
	tests := []struct {
		retry Retry
		want  bool
	}{
		{Retry{Delay: second}, true},
		{Retry{Delay: second, Budget: -1}, false},
		{Retry{Delay: second, MaxDelay: second, Budget: -1}, false},
		{Retry{Delay: second, MaxDelay: 2 * second, Budget: -1}, true},
		{Retry{Delay: second, Budget: 3}, true},
	}
	for _, test := range tests {
		if got := test.retry.tracksAttempts(); got != test.want {
			t.Errorf("%+v tracksAttempts() = %v, want %v", test.retry, got, test.want)
		}
	}
}

func TestConfigZeroValuesUseTheDocumentedDefaults(t *testing.T) {
	config := validConfig()
	if got := config.retention(); got != DefaultRetention {
		t.Errorf("retention() = %s, want DefaultRetention", got)
	}
	if got := config.purgeInterval(); got != DefaultPurgeInterval {
		t.Errorf("purgeInterval() = %s, want DefaultPurgeInterval", got)
	}
	if got := config.purgeBatch(); got != DefaultPurgeBatch {
		t.Errorf("purgeBatch() = %d, want DefaultPurgeBatch", got)
	}
	if got := config.Retry.limit(); got != DefaultRetryBudget {
		t.Errorf("limit() = %d, want DefaultRetryBudget", got)
	}
	config.Retention, config.PurgeInterval, config.PurgeBatch, config.Retry.Budget = react.Duration(time.Hour), react.Duration(time.Second), 7, 4
	if config.retention() != time.Hour || config.purgeInterval() != time.Second || config.purgeBatch() != 7 || config.Retry.limit() != 4 {
		t.Errorf("explicit values were not kept: %+v", config)
	}
	config.Retention, config.Retry.Budget = -1, -1
	if config.retention() != 0 || config.Retry.limit() != 0 {
		t.Errorf("negative values give retention %s and budget %d, want 0 (none) for both", config.retention(), config.Retry.limit())
	}
}
