package runtime

import "github.com/0x626f/gioc"

// RegisterOptions describe the module Register builds: its wiring. The values
// a deployment tunes, the call bounds, are its Configuration, which the
// application provides under ConfigToken. Create the options with Options and
// configure them with the With methods; each returns the options for
// chaining.
type RegisterOptions struct {
	token gioc.Token
}

// Options returns empty RegisterOptions. Defaults: the service is provided as
// ConfigurationServiceToken, its IConfigurationStore is resolved from
// ConfigurationStoreToken (see ProvideConfigurationStore) and its
// Configuration from ConfigToken (see ProvideConfig).
func Options() *RegisterOptions {
	return &RegisterOptions{}
}

// WithToken names the provided ConfigurationService, replacing any set
// before. The default is ConfigurationServiceToken.
func (options *RegisterOptions) WithToken(token gioc.Token) *RegisterOptions {
	options.token = token
	return options
}
