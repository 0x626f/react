package observability

import (
	"errors"
	"testing"

	"github.com/0x626f/author"
	"github.com/0x626f/react"
)

func TestConfigReturnsTheDefaults(t *testing.T) {
	defaults := Config()
	if *defaults != (Configuration{Level: DefaultLevel, TimestampFormat: DefaultTimestampFormat}) {
		t.Fatalf("Config() = %+v, want %s with a %q timestamp", *defaults, DefaultLevel, DefaultTimestampFormat)
	}
	want := author.Config{Level: author.INFO, Timestamp: true, TimestampFormat: DefaultTimestampFormat}
	for label, config := range map[string]*Configuration{"defaults": defaults, "zero": {}} {
		if got := config.logger(); got != want {
			t.Fatalf("%s: logger config = %+v, want %+v", label, got, want)
		}
	}
	if Config() == defaults {
		t.Fatal("Config returned a shared value")
	}
}

func TestConfigurationBuildersReplaceAndChain(t *testing.T) {
	configured := Config()
	chained := configured.WithLevel(author.ERROR).WithLevel(author.DEBUG).
		WithTimestamp(false).WithTimestamp(true).WithTimestamp(false).
		WithTimestampFormat("15:04").WithTimestampFormat("2006")
	want := Configuration{Level: "DEBUG", NoTimestamp: true, TimestampFormat: "2006"}
	if chained != configured || *configured != want {
		t.Fatalf("configuration = %+v, want %+v on the same value", *configured, want)
	}
	if got := Config().WithLevel(author.NONE).logger().Level; got != author.NONE {
		t.Fatalf("WithLevel(NONE) writes at %v, want NONE", got)
	}
}

func TestConfigurationValidateChecksTheLevel(t *testing.T) {
	var unset *Configuration
	for label, invalid := range map[string]*Configuration{"nil": unset, "unknown level": {Level: "verbose"}} {
		err := invalid.Validate()
		if _, ok := errors.AsType[*react.FieldError](err); !ok || !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: validate = %v, want a field error wrapping ErrInvalid", label, err)
		}
	}
	for label, valid := range map[string]*Configuration{"defaults": Config(), "zero": {}, "lower case": {Level: "trace"}, "none": {Level: "none"}} {
		if err := valid.Validate(); err != nil {
			t.Fatalf("%s: validate = %v", label, err)
		}
	}
	if got := (&Configuration{Level: "trace"}).logger().Level; got != author.TRACE {
		t.Fatalf("level trace writes at %v, want TRACE", got)
	}
}
