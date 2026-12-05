package lease

import (
	"errors"
	"testing"
	"time"
)

func TestOptionsAndConfigurationAreValidatedBeforeAnyEarlyReturn(t *testing.T) {
	for name, options := range map[string]*RegisterOptions[platform]{
		"no key":      Options[platform](),
		"nil options": nil,
	} {
		if _, err := newRegistry(nil, options, "token-ramp", nil, nil); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: error = %v, want ErrInvalid", name, err)
		}
	}
	for name, config := range map[string]*Configuration{
		"negative TTL":          Config().WithTTL(-time.Second),
		"negative refresh":      Config().WithRefresh(-time.Second),
		"negative call timeout": Config().WithCallTimeout(-time.Second),
		"refresh not below":     Config().WithTTL(time.Minute),
		"nil":                   nil,
	} {
		if _, err := configuredRegistry(nil, config); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: error = %v, want ErrInvalid", name, err)
		}
	}
}

func TestWithLifecycleReplacesTheChoiceAndDefaultsToTrue(t *testing.T) {
	options := Options[platform]()
	if options.noLifecycle {
		t.Fatal("the lifecycle is off by default")
	}
	if chained := options.WithLifecycle(false).WithLifecycle(true).WithLifecycle(false); chained != options || !options.noLifecycle {
		t.Fatalf("noLifecycle = %v on the same options, want true", options.noLifecycle)
	}
}
