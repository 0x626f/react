package react

import (
	"context"

	"github.com/0x626f/author"
)

// ILogger is the application logger contract, provided by author.
type ILogger = author.ILogger

// ILifecycle is the application's lifecycle (*application.Lifecycle): its
// lifetime context and shutdown hooks.
type ILifecycle interface {
	// Await blocks until the application's context ends.
	Await()
	// Shutdown runs the shutdown hooks and ends the application's context.
	Shutdown()
	// AddHook registers resource close work that runs on Shutdown.
	AddHook(hook func())
	// AddPreShutdownHook registers work that runs before the AddHook hooks.
	AddPreShutdownHook(hook func())
	// DeriveContext returns a context that ends with the application's context.
	DeriveContext() (context.Context, context.CancelFunc)
}
