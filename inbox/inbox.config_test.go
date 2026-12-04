package inbox

import (
	"errors"
	"testing"
	"time"

	"github.com/0x626f/react"
)

func TestInboxConfigValidateRejectsEachInvalidField(t *testing.T) {
	tests := []struct {
		name   string
		config Config
		field  string
	}{
		{"negative margin", Config{Margin: -1}, "margin"},
		{"negative purge interval", Config{PurgeInterval: -1}, "purgeInterval"},
		{"negative purge batch", Config{PurgeBatch: -1}, "purgeBatch"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.config.Validate()
			var invalid *react.FieldError
			if !errors.Is(err, ErrInvalid) || !errors.As(err, &invalid) || invalid.Field != test.field {
				t.Fatalf("Validate() = %v, want ErrInvalid naming %s", err, test.field)
			}
		})
	}
}

func TestInboxConfigValidateAcceptsValidConfigs(t *testing.T) {
	valid := []*Config{
		{},
		{Margin: react.Duration(time.Second)},
		{Window: react.Duration(time.Hour), PurgeInterval: react.Duration(time.Minute), PurgeBatch: 10},
		{Window: -1},
	}
	for _, config := range valid {
		if err := config.Validate(); err != nil {
			t.Errorf("Validate() of %+v = %v", config, err)
		}
	}
	if err := (*Config)(nil).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil Validate() = %v, want ErrInvalid", err)
	}
}

func TestInboxConfigZeroValuesUseTheDocumentedDefaults(t *testing.T) {
	config := Config{}
	if config.window() != DefaultWindow || config.purgeInterval() != DefaultPurgeInterval || config.purgeBatch() != DefaultPurgeBatch {
		t.Fatalf("zero config gives window %s, interval %s, batch %d; want the defaults", config.window(), config.purgeInterval(), config.purgeBatch())
	}
	config = Config{Window: react.Duration(time.Hour), PurgeInterval: react.Duration(time.Second), PurgeBatch: 3}
	if config.window() != time.Hour || config.purgeInterval() != time.Second || config.purgeBatch() != 3 {
		t.Fatalf("explicit values were not kept: %+v", config)
	}
	if forever := (Config{Window: -1}); forever.window() != 0 {
		t.Fatalf("a negative window gives %s, want 0 (keep forever)", forever.window())
	}
}
