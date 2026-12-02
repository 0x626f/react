package runtime

import (
	"time"

	"github.com/0x626f/gioc"
)

// Options describe the module Register builds. Create them with NewOptions and
// configure them with the With methods; each returns the options for chaining.
type Options struct {
	token          gioc.Token
	startDuration  time.Duration
	stopDuration   time.Duration
	updateDuration time.Duration
}

// NewOptions returns empty Options. Defaults: the service is provided as
// ConfigurationServiceToken, the IConfigurationStore is resolved from
// ConfigurationStoreToken (see ProvideConfigurationStore), and no start, stop
// or update has a deadline.
func NewOptions() *Options {
	return &Options{}
}

// WithToken names the provided ConfigurationService. The default is
// ConfigurationServiceToken.
func (options *Options) WithToken(token gioc.Token) *Options {
	options.token = token
	return options
}

// WithServiceStartDuration bounds each service's Start. Zero, the default,
// leaves the parent context's own deadline; a negative value fails composition.
func (options *Options) WithServiceStartDuration(duration time.Duration) *Options {
	options.startDuration = duration
	return options
}

// WithServiceStopDuration bounds each service's Stop. Zero, the default,
// leaves the parent context's own deadline; a negative value fails composition.
func (options *Options) WithServiceStopDuration(duration time.Duration) *Options {
	options.stopDuration = duration
	return options
}

// WithServiceUpdateDuration bounds each service's Update and each store Load
// and Save. Zero, the default,
// leaves the parent context's own deadline; a negative value fails composition.
func (options *Options) WithServiceUpdateDuration(duration time.Duration) *Options {
	options.updateDuration = duration
	return options
}
