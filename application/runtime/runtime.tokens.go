package runtime

import "github.com/0x626f/gioc"

const (
	// ConfigurationServiceToken resolves the *ConfigurationService unless
	// Options().WithToken names another token.
	ConfigurationServiceToken gioc.Token = "ConfigurationService"
	// ConfigurationStoreToken resolves the IConfigurationStore that keeps the
	// services' configurations. The parent module provides it, usually with
	// ProvideConfigurationStore.
	ConfigurationStoreToken gioc.Token = "ConfigurationStore"
	// ConfigToken resolves the runtime's *Configuration. The application
	// provides it, with ProvideConfig or a config.Provider projection of its
	// loaded configuration; Register fails composition without it.
	ConfigToken gioc.Token = "RuntimeConfiguration"
)

// ProvideConfigurationStore provides store as ConfigurationStoreToken, as
// Register expects. Add it to the module that imports Register.
func ProvideConfigurationStore(store IConfigurationStore) gioc.IProvider {
	return gioc.ValueProvider(ConfigurationStoreToken, store, true)
}

// ProvideConfig provides config as ConfigToken, exported. Use it for a
// configuration built in code; project a loaded one with
// config.Provider(ConfigToken, …) instead.
func ProvideConfig(config *Configuration) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}
