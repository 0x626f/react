package lease

import "errors"

var (
	// ErrInvalid rejects invalid RegisterOptions (a missing key function), an
	// invalid Configuration (a negative duration, or a refresh interval that
	// is not shorter than the TTL), or a registry that cannot guard anything:
	// no store under react.LeaseStoreToken, or an empty application name or
	// instance ID.
	ErrInvalid = errors.New("lease: invalid configuration")
	// ErrExpired is the cause of a lease context that ended because the lease
	// reached its local deadline unrefreshed, or because the store lost the
	// lease and issued it again under a new Fence (context.Cause reports it).
	ErrExpired = errors.New("lease: lease expired")
	// ErrUnavailable reports that the lease store could not be reached.
	ErrUnavailable = errors.New("lease: lease store unavailable")
)
