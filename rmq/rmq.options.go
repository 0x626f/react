package rmq

// RegisterOptions describe the module Register builds. Create them with
// Options and configure them with the With methods; each returns the options for
// chaining. Register reads the options when it is called: changing them
// afterwards does not change the module.
type RegisterOptions struct {
	consumers  []*ConsumerProvider
	producers  []*ProducerProvider
	deferStart bool
}

// Options returns empty RegisterOptions. Defaults: no endpoint is registered,
// so Register builds only the module of the shared connection.
func Options() *RegisterOptions {
	return &RegisterOptions{}
}

// WithConsumers appends consumers and consumer sources (see Consumer and
// ConsumerSource), registered in the order given.
func (options *RegisterOptions) WithConsumers(providers ...*ConsumerProvider) *RegisterOptions {
	options.consumers = append(options.consumers, providers...)
	return options
}

// WithProducers appends producers and producer sources (see Producer and
// ProducerSource), registered in the order given.
func (options *RegisterOptions) WithProducers(providers ...*ProducerProvider) *RegisterOptions {
	options.producers = append(options.producers, providers...)
	return options
}

// WithDeferredStart registers the endpoints without starting them. By default
// Register starts every endpoint when the container builds it, and starting an
// endpoint starts the runtime keys it depends on first. An application that
// orders the start of those keys itself (preflight, leases, a management
// layer) defers the endpoints and starts them with its other keys, through the
// runtime service, in dependency order. A deferred endpoint still stops before
// the connection closes at shutdown, and a stop of a key it depends on stops it.
func (options *RegisterOptions) WithDeferredStart() *RegisterOptions {
	options.deferStart = true
	return options
}
