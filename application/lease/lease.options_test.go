package lease

import (
	"errors"
	"testing"
	"time"
)

func TestOptionsAreValidatedBeforeAnyEarlyReturn(t *testing.T) {
	for name, options := range map[string]*Options[platform]{
		"no key":            NewOptions[platform](),
		"negative TTL":      NewOptions[platform]().WithKey(platformKey).WithTTL(-time.Second),
		"negative refresh":  NewOptions[platform]().WithKey(platformKey).WithRefresh(-time.Second),
		"refresh not below": NewOptions[platform]().WithKey(platformKey).WithTTL(time.Minute),
		"nil options":       nil,
	} {
		if _, err := newRegistry(nil, options, "token-ramp", nil, nil); !errors.Is(err, ErrOptions) {
			t.Errorf("%s: error = %v, want ErrOptions", name, err)
		}
	}
}
