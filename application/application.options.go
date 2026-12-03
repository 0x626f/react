package application

import (
	"context"
	"os"
	"slices"
)

// Options describe the module Register builds. Create them with NewOptions and
// configure them with the With methods; each returns the options for chaining.
type Options struct {
	name            string
	id              *string
	tag             *string
	signals         []os.Signal
	parent          context.Context
	noShutdownHooks bool
}

// NewOptions returns empty Options. Defaults: the name is required, and an
// instance ID and deployment tag are generated (see WithId and WithTag); os.Interrupt and SIGTERM end the application;
// the lifetime context derives from context.Background(); shutdown hooks run.
func NewOptions() *Options {
	return &Options{}
}

// WithName names the application (react.ApplicationNameToken). It is required.
func (options *Options) WithName(name string) *Options {
	options.name = name
	return options
}

// WithId identifies this instance (react.ApplicationIdToken). Without it Register
// generates "application-id-<uuid>", once per module.
func (options *Options) WithId(id string) *Options {
	options.id = &id
	return options
}

// WithTag names the deployment (react.ApplicationTagToken). Without it Register
// generates "application-tag-<uuid>", once per module.
func (options *Options) WithTag(tag string) *Options {
	options.tag = &tag
	return options
}

// WithInterruptionSignals sets the signals that end the application, replacing
// any set before. With none the default applies: os.Interrupt and SIGTERM.
func (options *Options) WithInterruptionSignals(signals ...os.Signal) *Options {
	options.signals = slices.Clone(signals)
	return options
}

// WithContext sets the context the application's lifetime context derives
// from. The default is context.Background().
func (options *Options) WithContext(parent context.Context) *Options {
	options.parent = parent
	return options
}

// WithShutdownHooks chooses whether Shutdown runs the registered hooks. The
// default is true.
func (options *Options) WithShutdownHooks(enabled bool) *Options {
	options.noShutdownHooks = !enabled
	return options
}
