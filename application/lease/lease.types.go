package lease

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	// DefaultTTL is how long a lease outlives its last refresh.
	DefaultTTL = 30 * time.Minute
	// DefaultRefresh is how often held leases are extended.
	DefaultRefresh = 10 * time.Minute
	// DefaultCallTimeout bounds one store call.
	DefaultCallTimeout = 3 * time.Second
)

// ErrOptions rejects invalid Options: a missing key function, a negative
// duration, or a refresh interval that is not shorter than the TTL.
var ErrOptions = errors.New("lease: invalid options")

// ErrUnavailable reports that the lease store could not be reached.
var ErrUnavailable = errors.New("lease: lease store unavailable")

// Holder identifies the instance holding a resource.
type Holder struct {
	Service        string    `json:"service"`
	ApplicationID  string    `json:"applicationId"`
	ApplicationTag string    `json:"applicationTag,omitempty"`
	Since          time.Time `json:"since"`
}

// ILeaseStore keeps leases shared by every instance of a service, for example in
// Redis. Each call is atomic.
type ILeaseStore interface {
	// Take creates the lease of key for holder, or extends holder's own, so it
	// expires after ttl. A new lease records holder as it is given (Since
	// included); an existing one of the same ApplicationID keeps its Since and
	// takes holder's ApplicationTag. It reports false, without changing
	// anything, when another ApplicationID holds key. On a non-nil error the
	// result is false and means nothing: callers check err first.
	Take(ctx context.Context, key string, holder Holder, ttl time.Duration) (bool, error)
	// Holder reads who holds key; found is false when nobody does.
	Holder(ctx context.Context, key string) (holder Holder, found bool, err error)
	// Drop deletes the lease of key only while applicationID holds it and
	// reports whether it was deleted.
	Drop(ctx context.Context, key, applicationID string) (bool, error)
}

// ConflictError reports a resource another instance of the service holds.
type ConflictError[S comparable] struct {
	Scope  S
	Key    string
	Holder Holder
}

// Error names the resource and, when known, the instance that holds it.
func (err *ConflictError[S]) Error() string {
	if err.Holder.ApplicationID == "" {
		return fmt.Sprintf("lease: %s was taken by another instance", err.Key)
	}
	return fmt.Sprintf("lease: %s is already held by %s %s", err.Key, err.Holder.Service, err.Holder.ApplicationID)
}
