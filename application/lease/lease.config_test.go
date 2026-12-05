package lease

import (
	"errors"
	"testing"
	"time"

	"github.com/0x626f/react"
)

func TestConfigReturnsTheDefaults(t *testing.T) {
	defaults := Config()
	want := Configuration{TTL: react.Duration(DefaultTTL), Refresh: react.Duration(DefaultRefresh), CallTimeout: react.Duration(DefaultCallTimeout)}
	if *defaults != want {
		t.Fatalf("Config() = %+v, want %+v", *defaults, want)
	}
	if zero := (&Configuration{}); zero.ttl() != DefaultTTL || zero.refresh() != DefaultRefresh || zero.callTimeout() != DefaultCallTimeout {
		t.Fatal("a zero Configuration does not take the defaults")
	}
	if Config() == defaults {
		t.Fatal("Config returned a shared value")
	}
}

func TestConfigurationBuildersReplaceAndChain(t *testing.T) {
	configured := Config()
	chained := configured.WithTTL(time.Minute).WithTTL(time.Hour).
		WithRefresh(time.Second).WithRefresh(time.Minute).
		WithCallTimeout(time.Millisecond).WithCallTimeout(time.Second)
	want := Configuration{TTL: react.Duration(time.Hour), Refresh: react.Duration(time.Minute), CallTimeout: react.Duration(time.Second)}
	if chained != configured || *configured != want {
		t.Fatalf("configuration = %+v, want %+v on the same value", *configured, want)
	}
}

func TestConfigurationValidateRejectsEveryInvalidDuration(t *testing.T) {
	for name, config := range map[string]*Configuration{
		"negative TTL":          Config().WithTTL(-time.Second),
		"negative refresh":      Config().WithRefresh(-time.Second),
		"negative call timeout": Config().WithCallTimeout(-time.Second),
		"refresh at the TTL":    Config().WithTTL(time.Minute).WithRefresh(time.Minute),
		"default refresh above": Config().WithTTL(time.Minute).WithRefresh(0),
	} {
		err := config.Validate()
		if _, ok := errors.AsType[*react.FieldError](err); !ok || !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: validate = %v, want a field error wrapping ErrInvalid", name, err)
		}
	}
	var unset *Configuration
	if err := unset.Validate(); !errors.Is(err, ErrInvalid) {
		t.Errorf("nil: validate = %v, want ErrInvalid", err)
	}
	for name, config := range map[string]*Configuration{"zero": {}, "defaults": Config()} {
		if err := config.Validate(); err != nil {
			t.Errorf("%s: validate = %v", name, err)
		}
	}
}
