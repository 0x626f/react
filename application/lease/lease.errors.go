package lease

import "errors"

// ErrOptions rejects invalid RegisterOptions: a missing key function, a negative
// duration, or a refresh interval that is not shorter than the TTL.
var ErrOptions = errors.New("lease: invalid options")

// ErrUnavailable reports that the lease store could not be reached.
var ErrUnavailable = errors.New("lease: lease store unavailable")
