package runtime

import "errors"

var (
	// ErrInvalid rejects an empty key, a nil service or configuration, an
	// already registered key, or a negative duration.
	ErrInvalid = errors.New("runtime: invalid argument")
	// ErrCycle rejects a registration whose dependencies lead back to its key.
	ErrCycle = errors.New("runtime: dependency cycle")
	// ErrUnknown reports a key that is not registered.
	ErrUnknown = errors.New("runtime: service is not registered")
	// ErrRejected reports a service that declined a configuration without an error.
	ErrRejected = errors.New("runtime: service rejected the configuration")
)
