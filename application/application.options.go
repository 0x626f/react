package application

import (
	"context"
	"os"
	"slices"
	"time"
)

// RegisterOptions describe the module Register builds. Create them with Options and
// configure them with the With methods; each returns the options for chaining.
type RegisterOptions struct {
	name            string
	id              *string
	tag             *string
	signals         []os.Signal
	parent          context.Context
	noShutdownHooks bool
	shutdownTimeout time.Duration
	closeTimeout    time.Duration
}

// Options returns empty RegisterOptions. Defaults: the name is required, and an
// instance ID and deployment tag are generated (see WithId and WithTag); os.Interrupt and SIGTERM end the application;
// the lifetime context derives from context.Background(); shutdown hooks run,
// together bounded by DefaultShutdownTimeout, of which a fifth is kept for the
// close hooks (see WithCloseTimeout).
func Options() *RegisterOptions {
	return &RegisterOptions{}
}

// WithName names the application (react.ApplicationNameToken). It is required.
func (options *RegisterOptions) WithName(name string) *RegisterOptions {
	options.name = name
	return options
}

// WithId identifies this instance (react.ApplicationIdToken). Without it Register
// generates "application-id-<uuid>", once per module.
func (options *RegisterOptions) WithId(id string) *RegisterOptions {
	options.id = &id
	return options
}

// WithTag names the deployment (react.ApplicationTagToken). Without it Register
// generates "application-tag-<uuid>", once per module.
func (options *RegisterOptions) WithTag(tag string) *RegisterOptions {
	options.tag = &tag
	return options
}

// WithInterruptionSignals sets the signals that end the application, replacing
// any set before. With none the default applies: os.Interrupt and SIGTERM.
func (options *RegisterOptions) WithInterruptionSignals(signals ...os.Signal) *RegisterOptions {
	options.signals = slices.Clone(signals)
	return options
}

// WithContext sets the context the application's lifetime context derives
// from. The default is context.Background().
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

// WithShutdownTimeout bounds the time Shutdown, and so Process.Run, waits for
// the shutdown hooks together. When it passes, Shutdown stops waiting, ends the
// context and reports the hooks that did not finish (ErrShutdownTimeout), so
// the process can exit. Zero, the default, is DefaultShutdownTimeout; a
// negative timeout fails composition with ErrBootstrap. Keep it under the
// time the platform waits between SIGTERM and SIGKILL.
func (options *RegisterOptions) WithShutdownTimeout(timeout time.Duration) *RegisterOptions {
	options.shutdownTimeout = timeout
	return options
}

// WithCloseTimeout sets the part of the shutdown timeout kept for the close
// hooks (AddHook). The pre-shutdown hooks get the rest; when they overrun it,
// Shutdown stops waiting for them and starts the close hooks anyway, so
// leases are released and connections closed even after a slow drain. The
// close hooks then get what is left of the shutdown timeout, at least the
// close timeout. Zero, the default, is a fifth of the shutdown timeout (5s of
// DefaultShutdownTimeout). A negative close timeout, or one that is not below
// the shutdown timeout, fails composition with ErrBootstrap.
func (options *RegisterOptions) WithCloseTimeout(timeout time.Duration) *RegisterOptions {
	options.closeTimeout = timeout
	return options
}
