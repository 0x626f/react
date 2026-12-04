package react

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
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
	// Shutdown runs the shutdown hooks, ends the application's context and
	// returns the hooks' failures: their panics, and the hooks still running
	// when the shutdown timeout passed.
	Shutdown() error
	// AddHook registers resource close work that runs on Shutdown, in reverse
	// registration order, so a resource closes before the resources it was
	// built on.
	AddHook(hook func())
	// AddPreShutdownHook registers work that runs before the AddHook hooks, in
	// reverse registration order.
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
// TOML and environment configuration. JSON and TOML also accept an integer
// number of nanoseconds; YAML takes text only. It always encodes as text.
type Duration time.Duration

// Value is the duration as a time.Duration.
func (duration Duration) Value() time.Duration { return time.Duration(duration) }

func (duration Duration) MarshalText() ([]byte, error) {
	return []byte(time.Duration(duration).String()), nil
}

// UnmarshalJSON decodes duration text or an integer number of nanoseconds.
func (duration *Duration) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if string(data) == "null" {
		return nil
	}
	if len(data) > 0 && data[0] == '"' {
		var text string
		if err := json.Unmarshal(data, &text); err != nil {
			return err
		}
		return duration.UnmarshalText([]byte(text))
	}
	nanoseconds, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil {
		return fmt.Errorf("react: duration must be text or integer nanoseconds: %w", err)
	}
	*duration = Duration(nanoseconds)
	return nil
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
