package inbox

import (
	"errors"
	"testing"
	"time"

	"github.com/0x626f/react"
)

func TestInboxConfigValidateRejectsEachInvalidField(t *testing.T) {
	hour, minute := react.Duration(time.Hour), react.Duration(time.Minute)
	tests := []struct {
		name   string
		config Config
		field  string
	}{
		{"negative window", Config{Window: -1}, "window"},
		{"negative margin", Config{Margin: -1}, "margin"},
		{"window without a purge interval", Config{Window: hour, PurgeBatch: 1}, "purgeInterval"},
		{"window without a purge batch", Config{Window: hour, PurgeInterval: minute}, "purgeBatch"},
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
