package lease

import (
	"errors"
	"testing"
	"time"
)

func TestOptionsAreValidatedBeforeAnyEarlyReturn(t *testing.T) {
	for name, options := range map[string]*RegisterOptions[platform]{
		"no key":            Options[platform](),
		"negative TTL":      Options[platform]().WithKey(platformKey).WithTTL(-time.Second),
		"negative refresh":  Options[platform]().WithKey(platformKey).WithRefresh(-time.Second),
		"refresh not below": Options[platform]().WithKey(platformKey).WithTTL(time.Minute),
		"nil options":       nil,
	} {
		if _, err := newRegistry(nil, options, "token-ramp", nil, nil); !errors.Is(err, ErrOptions) {
			t.Errorf("%s: error = %v, want ErrOptions", name, err)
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
