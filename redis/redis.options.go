package redis

// RegisterOptions describe the module Register builds. Create them with Options
// and configure them with the With methods; each returns the options for
// chaining. Register reads the options when it is called: changing them
// afterwards does not change the module.
type RegisterOptions struct {
	streams bool
}

// Options returns empty RegisterOptions. Defaults: only the base Service is
// provided; the streams feature is off.
func Options() *RegisterOptions {
	return &RegisterOptions{}
}

// WithStreams chooses whether StreamsServiceToken is provided. The default is
// false. The application provides the StreamsConfig (ProvideStreamsConfig)
// when it is true.
func (options *RegisterOptions) WithStreams(enabled bool) *RegisterOptions {
	options.streams = enabled
	return options
}
