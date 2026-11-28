package react

import (
	"context"
	"time"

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

// IHealthChecker reports whether a dependency answers, within ctx; nil means
// healthy. Infrastructure services implement it for health endpoints.
type IHealthChecker interface {
	Probe(ctx context.Context) error
}

// Duration is a time.Duration written as text ("30s", "1m30s") in JSON, YAML,
// TOML and environment configuration.
type Duration time.Duration

// Value is the duration as a time.Duration.
func (duration Duration) Value() time.Duration { return time.Duration(duration) }

func (duration Duration) MarshalText() ([]byte, error) {
	return []byte(time.Duration(duration).String()), nil
}

func (duration *Duration) UnmarshalText(text []byte) error {
	if len(text) == 0 {
		*duration = 0
		return nil
	}
	parsed, err := time.ParseDuration(string(text))
	if err != nil {
		return err
	}
	*duration = Duration(parsed)
	return nil
}
