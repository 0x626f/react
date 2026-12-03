package outbox

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/runtime"
)

const (
	// ServiceToken resolves the *Service[Tx]. It is also the
	// service's key in runtime.ConfigurationService.
	ServiceToken gioc.Token = "OutboxService"
	// StoreToken resolves the consumer's IStore[Tx].
	StoreToken gioc.Token = "OutboxStore"
	// SinkToken resolves the consumer's ISink.
	SinkToken gioc.Token = "OutboxSink"
	// ConfigToken resolves the initial *Config.
	ConfigToken gioc.Token = "OutboxConfig"
)

// ServiceInjections lists every dependency of the outbox service.
var ServiceInjections = gioc.Inject(
	StoreToken,
	SinkToken,
	ConfigToken,
	runtime.ConfigurationServiceToken,
	react.ApplicationContextToken,
	react.LoggerToken,
)

// ProvideStore provides store as StoreToken, exported. The module
// that holds it must be global.
func ProvideStore[Tx any](store IStore[Tx]) gioc.IProvider {
	return gioc.ValueProvider(StoreToken, store, true)
}

// ProvideSink provides sink as SinkToken, exported. The module
// that holds it must be global.
func ProvideSink(sink ISink) gioc.IProvider {
	return gioc.ValueProvider(SinkToken, sink, true)
}

// ProvideConfig provides config as ConfigToken, exported: a fixed
// initial value, as in tests. Applications project it from their
// configuration with config.Provider.
func ProvideConfig(config *Config) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}
