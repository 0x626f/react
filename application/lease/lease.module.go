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
func Register[S comparable](options *RegisterOptions[S]) *gioc.Module {
	if options == nil {
		options = Options[S]()
	}
	snapshot := *options
	return gioc.NewModule("LeaseModule").Global().Provide(
		gioc.ValueProvider(react.LeaseConfigToken, &snapshot, true),
		gioc.FactoryProvider(react.LeaseRegistryToken, gioc.NewFactory(RegistryInjections, gioc.Singleton, NewRegistry[S]), true),
	)
}

// ResolveRegistry returns the *Registry[S] provided as
// react.LeaseRegistryToken; nil without an application instance ID. S must
// match the type the module was registered with. It panics when the token is
// not provided.
func ResolveRegistry[S comparable](injections gioc.Injections) *Registry[S] {
	return gioc.MustResolve[*Registry[S]](react.LeaseRegistryToken, injections)
}

// ResolveStore returns the ILeaseStore the application provides as
// react.LeaseStoreToken. It panics when the token is not provided.
func ResolveStore(injections gioc.Injections) ILeaseStore {
	return gioc.MustResolve[ILeaseStore](react.LeaseStoreToken, injections)
}
