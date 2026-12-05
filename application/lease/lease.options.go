package lease

import (
	"fmt"
	"time"
)

// RegisterOptions describe the module Register builds and the registry's
// wiring (react.LeaseOptionsToken): the key and clock functions and the
// lifecycle switch. The values a deployment tunes, the TTL, refresh interval
// and call timeout, are its Configuration, which the application provides
// under ConfigToken. Create the options with Options
// and configure them with the With methods; each returns the options for
// chaining. The holder's identity is the application's: its name, instance ID
// and tag.
type RegisterOptions[S comparable] struct {
	key         func(S) (string, error)
	now         func() time.Time
	noLifecycle bool
}

// Options returns empty RegisterOptions. Defaults: leases expire by time.Now, and the registry refreshes its leases
// on the application's lifecycle and releases them at shutdown. WithKey is
// required.
func Options[S comparable]() *RegisterOptions[S] {
	return &RegisterOptions[S]{}
}

// WithKey sets the store key of a resource's lease, for example
// "app:lease:<service>:<resource>", replacing any set before. It must be
// unique per resource and is required.
func (options *RegisterOptions[S]) WithKey(key func(S) (string, error)) *RegisterOptions[S] {
	options.key = key
	return options
}

// WithClock sets the clock leases expire by, replacing any set before. The
// default is time.Now. A lease context's deadline is a timer armed for the
// time this clock says is left.
func (options *RegisterOptions[S]) WithClock(now func() time.Time) *RegisterOptions[S] {
	options.now = now
	return options
}

// WithLifecycle chooses whether Register ties the registry to the
// application's lifecycle: Run on the application's context
// (react.ApplicationContextToken), and a shutdown hook
// (react.ApplicationLifecycleToken) that releases every held lease with Close.
// The default is true. Set false to call Run and Close yourself, for example
// to pass Run an onLost callback.
func (options *RegisterOptions[S]) WithLifecycle(enabled bool) *RegisterOptions[S] {
	options.noLifecycle = !enabled
	return options
}

// resolved returns a copy of the options with the defaults applied, or an
// error wrapping ErrInvalid.
func (options *RegisterOptions[S]) resolved() (RegisterOptions[S], error) {
	if options == nil || options.key == nil {
		return RegisterOptions[S]{}, fmt.Errorf("%w: WithKey is required", ErrInvalid)
	}
	resolved := *options
	if resolved.now == nil {
		resolved.now = time.Now
	}
	return resolved, nil
}
