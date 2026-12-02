package runtime

import "github.com/0x626f/gioc"

const (
	// ConfigurationServiceToken resolves the *ConfigurationService unless
	// NewOptions().WithToken names another token.
	ConfigurationServiceToken gioc.Token = "ConfigurationService"
	// ConfigurationStoreToken resolves the IConfigurationStore that keeps the
	// services' configurations. The parent module provides it, usually with
	// ProvideConfigurationStore.
	ConfigurationStoreToken gioc.Token = "ConfigurationStore"
)

// ProvideConfigurationStore provides store as ConfigurationStoreToken, as
// Register expects. Add it to the module that imports Register.
func ProvideConfigurationStore(store IConfigurationStore) gioc.IProvider {
	return gioc.ValueProvider(ConfigurationStoreToken, store, true)
}
