package application

import (
	"context"
	"errors"
	"sync/atomic"
)

var (
	// ErrBootstrap rejects an invalid application configuration.
	ErrBootstrap = errors.New("application: invalid configuration")
	// ErrRan rejects a second Run of a Process.
	ErrRan = errors.New("application: already ran")
)

// ShutDownHook runs when the application shuts down.
type ShutDownHook = func()

// Process is the composed application: the shell and the domain in one
// container. Run waits for the application to end and owns resource shutdown.
type Process struct {
	ctx      context.Context
	shutdown func() error
	ran      atomic.Bool
}
