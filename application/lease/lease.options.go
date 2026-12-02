package lease

import (
	"cmp"
	"fmt"
	"time"
)

// Options describe the module Register builds and configure the registry
// (react.LeaseConfigToken). Create them with NewOptions and configure them with
// the With methods; each returns the options for chaining. The holder's
// identity is the application's: its name, instance ID and tag.
type Options[S comparable] struct {
	key         func(S) (string, error)
	ttl         time.Duration
	refresh     time.Duration
	callTimeout time.Duration
	now         func() time.Time
}

// NewOptions returns empty Options. Defaults: the TTL, refresh interval and
// call timeout are DefaultTTL, DefaultRefresh and DefaultCallTimeout, and
// leases expire by time.Now. WithKey is required.
func NewOptions[S comparable]() *Options[S] {
	return &Options[S]{}
}

// WithKey sets the store key of a resource's lease, for example
// "app:lease:<service>:<resource>". It must be unique per resource and is
// required.
func (options *Options[S]) WithKey(key func(S) (string, error)) *Options[S] {
	options.key = key
	return options
}

// WithTTL sets how long a lease lasts without a refresh. The default is
// DefaultTTL.
func (options *Options[S]) WithTTL(ttl time.Duration) *Options[S] {
	options.ttl = ttl
	return options
}

// WithRefresh sets how often a held lease is refreshed. It must be shorter
// than the TTL. The default is DefaultRefresh.
func (options *Options[S]) WithRefresh(refresh time.Duration) *Options[S] {
	options.refresh = refresh
	return options
}

// WithCallTimeout bounds each store call. The default is DefaultCallTimeout.
func (options *Options[S]) WithCallTimeout(timeout time.Duration) *Options[S] {
	options.callTimeout = timeout
	return options
}

// WithClock sets the clock leases expire by. The default is time.Now.
func (options *Options[S]) WithClock(now func() time.Time) *Options[S] {
	options.now = now
	return options
}

// resolved returns a copy of the options with the defaults applied, or an
// error wrapping ErrOptions.
func (options *Options[S]) resolved() (Options[S], error) {
	if options == nil || options.key == nil {
		return Options[S]{}, fmt.Errorf("%w: WithKey is required", ErrOptions)
	}
	resolved := *options
	if min(resolved.ttl, resolved.refresh, resolved.callTimeout) < 0 {
		return Options[S]{}, fmt.Errorf("%w: durations must not be negative", ErrOptions)
	}
	resolved.ttl = cmp.Or(resolved.ttl, DefaultTTL)
	resolved.refresh = cmp.Or(resolved.refresh, DefaultRefresh)
	resolved.callTimeout = cmp.Or(resolved.callTimeout, DefaultCallTimeout)
	if resolved.now == nil {
		resolved.now = time.Now
	}
	if resolved.refresh >= resolved.ttl {
		return Options[S]{}, fmt.Errorf("%w: refresh (%s) must be shorter than the TTL (%s): set both with WithRefresh and WithTTL", ErrOptions, resolved.refresh, resolved.ttl)
	}
	return resolved, nil
}
