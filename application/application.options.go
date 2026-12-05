package application

import (
	"context"
	"os"
	"slices"
)

// RegisterOptions describe the module Register builds: its wiring. The values
// a deployment tunes, the name, instance ID, tag and shutdown timeouts, are its
// Configuration, which the application provides under ConfigToken. Create the
// options with Options and configure them with the With methods; each returns
// the options for chaining.
type RegisterOptions struct {
	signals         []os.Signal
	parent          context.Context
	noShutdownHooks bool
}

// Options returns empty RegisterOptions. Defaults: os.Interrupt and SIGTERM
// end the application; the lifetime context derives from
// context.Background(); shutdown hooks run.
func Options() *RegisterOptions {
	return &RegisterOptions{}
}

// WithInterruptionSignals sets the signals that end the application, replacing
// any set before. With none the default applies: os.Interrupt and SIGTERM.
func (options *RegisterOptions) WithInterruptionSignals(signals ...os.Signal) *RegisterOptions {
	options.signals = slices.Clone(signals)
	return options
}

// WithContext sets the context the application's lifetime context derives
// from, replacing any set before. The default is context.Background().
func (options *RegisterOptions) WithContext(parent context.Context) *RegisterOptions {
	options.parent = parent
	return options
}

// WithShutdownHooks chooses whether Shutdown runs the registered hooks. The
// default is true.
func (options *RegisterOptions) WithShutdownHooks(enabled bool) *RegisterOptions {
	options.noShutdownHooks = !enabled
	return options
}
