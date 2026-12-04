package lease

import (
	"cmp"
	"fmt"
	"time"
)

// RegisterOptions describe the module Register builds and configure the registry
// (react.LeaseConfigToken). Create them with Options and configure them with
// the With methods; each returns the options for chaining. The holder's
// identity is the application's: its name, instance ID and tag.
type RegisterOptions[S comparable] struct {
	key         func(S) (string, error)
	ttl         time.Duration
	refresh     time.Duration
	callTimeout time.Duration
	now         func() time.Time
	noLifecycle bool
}

// Options returns empty RegisterOptions. Defaults: the TTL, refresh interval and
// call timeout are DefaultTTL, DefaultRefresh and DefaultCallTimeout, leases
// expire by time.Now, and the registry refreshes its leases on the
// application's lifecycle and releases them at shutdown. WithKey is required.
func Options[S comparable]() *RegisterOptions[S] {
	return &RegisterOptions[S]{}
}

// WithKey sets the store key of a resource's lease, for example
// "app:lease:<service>:<resource>". It must be unique per resource and is
// required.
func (options *RegisterOptions[S]) WithKey(key func(S) (string, error)) *RegisterOptions[S] {
	options.key = key
	return options
}

// WithTTL sets how long a lease lasts without a refresh. The default is
// DefaultTTL.
func (options *RegisterOptions[S]) WithTTL(ttl time.Duration) *RegisterOptions[S] {
	options.ttl = ttl
	return options
}

// WithRefresh sets how often a held lease is refreshed. It must be shorter
// than the TTL. The default is DefaultRefresh.
func (options *RegisterOptions[S]) WithRefresh(refresh time.Duration) *RegisterOptions[S] {
	options.refresh = refresh
	return options
}

// WithCallTimeout bounds each store call. The default is DefaultCallTimeout.
func (options *RegisterOptions[S]) WithCallTimeout(timeout time.Duration) *RegisterOptions[S] {
	options.callTimeout = timeout
	return options
}

// WithClock sets the clock leases expire by. The default is time.Now. A lease
// context's deadline is a timer armed for the time this clock says is left.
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
// error wrapping ErrOptions.
func (options *RegisterOptions[S]) resolved() (RegisterOptions[S], error) {
	if options == nil || options.key == nil {
		return RegisterOptions[S]{}, fmt.Errorf("%w: WithKey is required", ErrOptions)
	}
	resolved := *options
	if min(resolved.ttl, resolved.refresh, resolved.callTimeout) < 0 {
		return RegisterOptions[S]{}, fmt.Errorf("%w: durations must not be negative", ErrOptions)
	}
	resolved.ttl = cmp.Or(resolved.ttl, DefaultTTL)
	resolved.refresh = cmp.Or(resolved.refresh, DefaultRefresh)
	resolved.callTimeout = cmp.Or(resolved.callTimeout, DefaultCallTimeout)
	if resolved.now == nil {
		resolved.now = time.Now
	}
	if resolved.refresh >= resolved.ttl {
		return RegisterOptions[S]{}, fmt.Errorf("%w: refresh (%s) must be shorter than the TTL (%s): set both with WithRefresh and WithTTL", ErrOptions, resolved.refresh, resolved.ttl)
	}
	return resolved, nil
}
