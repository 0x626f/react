package application

import (
	"context"
	"sync/atomic"

	"github.com/0x626f/gioc"
)

// ConfigToken resolves the application's *Configuration. The application
// provides it, with ProvideConfig or a config.Provider projection of its
// loaded configuration; Register fails composition without it.
const ConfigToken gioc.Token = "ApplicationConfiguration"

// ShutDownHook runs when the application shuts down.
type ShutDownHook = func()

// Process is the composed application: the shell and the domain in one
// container. Run waits for the application to end and owns resource shutdown.
type Process struct {
	ctx      context.Context
	shutdown func() error
	ran      atomic.Bool
}
