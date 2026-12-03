package inbox

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/runtime"
)

const (
	// ServiceToken resolves the *Service[Tx]. It is also the
	// service's key in runtime.ConfigurationService.
	ServiceToken gioc.Token = "InboxService"
	// StoreToken resolves the consumer's IStore[Tx].
	StoreToken gioc.Token = "InboxStore"
	// ConfigToken resolves the initial *Config.
	ConfigToken gioc.Token = "InboxConfig"
)

// ServiceInjections lists every dependency of the inbox service.
var ServiceInjections = gioc.Inject(
	StoreToken,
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

// ProvideConfig provides config as ConfigToken, exported: a fixed
// initial value, as in tests. Applications project it from their
// configuration with config.Provider.
func ProvideConfig(config *Config) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}
