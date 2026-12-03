package application

import (
	"context"
	"os"
	"slices"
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
}

// Options returns empty RegisterOptions. Defaults: the name is required, and an
// instance ID and deployment tag are generated (see WithId and WithTag); os.Interrupt and SIGTERM end the application;
// the lifetime context derives from context.Background(); shutdown hooks run.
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
