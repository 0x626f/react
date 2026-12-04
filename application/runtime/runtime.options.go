package runtime

import (
	"time"

	"github.com/0x626f/gioc"
)

// RegisterOptions describe the module Register builds. Create them with Options and
// configure them with the With methods; each returns the options for chaining.
type RegisterOptions struct {
	token            gioc.Token
	startDuration    time.Duration
	stopDuration     time.Duration
	updateDuration   time.Duration
	shutdownDuration time.Duration
}

// Options returns empty RegisterOptions. Defaults: the service is provided as
// ConfigurationServiceToken, the IConfigurationStore is resolved from
// ConfigurationStoreToken (see ProvideConfigurationStore), no start, stop or
// update has a deadline of its own, and the services' stop at application
// shutdown is bounded by DefaultShutdownDuration.
func Options() *RegisterOptions {
	return &RegisterOptions{}
}

// WithToken names the provided ConfigurationService. The default is
// ConfigurationServiceToken.
func (options *RegisterOptions) WithToken(token gioc.Token) *RegisterOptions {
	options.token = token
	return options
}

// WithServiceStartDuration bounds each service's Start. Zero, the default,
// leaves the parent context's own deadline; a negative value fails composition.
func (options *RegisterOptions) WithServiceStartDuration(duration time.Duration) *RegisterOptions {
	options.startDuration = duration
	return options
}

// WithServiceStopDuration bounds each service's Stop. Zero, the default,
// leaves the parent context's own deadline; a negative value fails composition.
func (options *RegisterOptions) WithServiceStopDuration(duration time.Duration) *RegisterOptions {
	options.stopDuration = duration
	return options
}

// WithServiceUpdateDuration bounds each service's Update and each store Load
// and Save. Zero, the default,
// leaves the parent context's own deadline; a negative value fails composition.
func (options *RegisterOptions) WithServiceUpdateDuration(duration time.Duration) *RegisterOptions {
	options.updateDuration = duration
	return options
}

// WithShutdownDuration bounds the stop of every running service when the
// application shuts down. Zero, the default, is DefaultShutdownDuration; a
// negative value fails composition. Keep it under the application's shutdown
// timeout, which bounds every shutdown hook together.
func (options *RegisterOptions) WithShutdownDuration(duration time.Duration) *RegisterOptions {
	options.shutdownDuration = duration
	return options
}
