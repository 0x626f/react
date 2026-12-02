package lease

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Register builds a global module that provides the Registry of resources of
// type S (react.LeaseRegistryToken) and its options (react.LeaseConfigToken).
// The application provides the store under react.LeaseStoreToken. Invalid
// options, including nil ones, which have no key, fail composition with
// ErrOptions, whether or not a store or an instance ID is provided.
func Register[S comparable](options *Options[S]) *gioc.Module {
	if options == nil {
		options = NewOptions[S]()
	}
	snapshot := *options
	return gioc.NewModule("Lease").Global().Provide(
		gioc.ValueProvider(react.LeaseConfigToken, &snapshot, true),
		gioc.FactoryProvider(react.LeaseRegistryToken, gioc.NewFactory(RegistryInjections, gioc.Singleton, NewRegistry[S]), true),
	)
}
