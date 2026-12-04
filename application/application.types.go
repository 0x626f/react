package application

import (
	"context"
	"sync/atomic"
	"time"
)

// DefaultShutdownTimeout bounds the shutdown hooks together when
// WithShutdownTimeout is not set. It stays under the 30 second grace period
// Kubernetes gives a pod after SIGTERM, so the process can still report the
// hooks that hang before it is killed.
const DefaultShutdownTimeout = 25 * time.Second

// ShutDownHook runs when the application shuts down.
type ShutDownHook = func()

// Process is the composed application: the shell and the domain in one
// container. Run waits for the application to end and owns resource shutdown.
type Process struct {
	ctx      context.Context
	shutdown func() error
	ran      atomic.Bool
}
