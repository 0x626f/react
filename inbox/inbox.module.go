package inbox

import "github.com/0x626f/gioc"

// Register builds the global module. It provides the
// *Service[Tx] under ServiceToken, exported. It takes no options:
// the consumer provides the IStore[Tx] and the initial *Config under
// their tokens, from global modules, and the application registers
// runtime.Register. Tx is the consumer's unit-of-work type and must match the
// store's.
//
// The service constructor registers the service with the
// runtime.ConfigurationService under ServiceToken, with no dependency
// keys, and starts it. A missing token fails composition. A nil port, an
// invalid config or a failed registration fails the constructor. A failed
// start is logged and leaves the key Failed. A consumer that calls Accept is a
// dynamic service that depends on ServiceToken, so it stops before the
// inbox and starts after it.
func Register[Tx any]() *gioc.Module {
	return gioc.NewModule("InboxModule").Global().Provide(
		gioc.FactoryProvider(ServiceToken, gioc.NewFactory(ServiceInjections, gioc.Singleton, newInboxService[Tx]), true),
	)
}

// ResolveService returns the *Service[Tx] injected as ServiceToken. Tx must
// match the type the service was registered with. It panics when ServiceToken
// is not provided.
func ResolveService[Tx any](injections gioc.Injections) *Service[Tx] {
	return gioc.MustResolve[*Service[Tx]](ServiceToken, injections)
}
