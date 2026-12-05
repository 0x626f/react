package runtime

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/0x626f/react"
)

func TestConfigReturnsTheDefaults(t *testing.T) {
	defaults := Config()
	if *defaults != (Configuration{ShutdownDuration: react.Duration(DefaultShutdownDuration)}) {
		t.Fatalf("Config() = %+v, want only a %v shutdown duration", *defaults, DefaultShutdownDuration)
	}
	if (&Configuration{}).shutdownDuration() != DefaultShutdownDuration {
		t.Fatalf("a zero shutdown duration is not %v", DefaultShutdownDuration)
	}
	if Config() == defaults {
		t.Fatal("Config returned a shared value")
	}
}

func TestConfigurationBuildersReplaceAndChain(t *testing.T) {
	configured := Config()
	chained := configured.WithStartDuration(time.Second).WithStartDuration(2 * time.Second).
		WithStopDuration(time.Second).WithStopDuration(3 * time.Second).
		WithUpdateDuration(time.Second).WithUpdateDuration(4 * time.Second).
		WithShutdownDuration(time.Second).WithShutdownDuration(5 * time.Second)
	want := Configuration{
		StartDuration:    react.Duration(2 * time.Second),
		StopDuration:     react.Duration(3 * time.Second),
		UpdateDuration:   react.Duration(4 * time.Second),
		ShutdownDuration: react.Duration(5 * time.Second),
	}
	if chained != configured || *configured != want {
		t.Fatalf("configuration = %+v, want %+v on the same value", *configured, want)
	}
}

func TestConfigurationValidateNamesEveryNegativeDuration(t *testing.T) {
	negative := Config().WithStartDuration(-1).WithStopDuration(-1).WithUpdateDuration(-1).WithShutdownDuration(-1)
	err := negative.Validate()
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("validate = %v, want ErrInvalid", err)
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		t.Fatalf("validate = %T, want joined field errors", err)
	}
	var fields []string
	for _, failure := range joined.Unwrap() {
		if field, ok := errors.AsType[*react.FieldError](failure); ok {
			fields = append(fields, field.Field)
		}
	}
	if want := []string{"startDuration", "stopDuration", "updateDuration", "shutdownDuration"}; !slices.Equal(fields, want) {
		t.Fatalf("invalid fields = %v, want %v in order", fields, want)
	}
	var unset *Configuration
	if err := unset.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil validate = %v, want ErrInvalid", err)
	}
	if err := Config().Validate(); err != nil {
		t.Fatalf("Config() validate = %v", err)
	}
}
