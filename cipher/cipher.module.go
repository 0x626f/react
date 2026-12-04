package cipher

import "github.com/0x626f/gioc"

// ServiceToken resolves the *Service.
const ServiceToken gioc.Token = "CipherService"

// Register builds a non-global module that provides the *Service under
// ServiceToken, exported to the modules that import it, so the caller composes
// it with Import. The service is stateless, so it is a singleton shared by every
// consumer. It has no options and no dependencies. Hashing, HMAC, encryption
// and signatures are reached through the Service's algorithm accessors
// (SHA256, Ed25519 …); a PasswordHasher is a plain value built by
// Service.PasswordHasher, not a container value. A second registration is
// rejected as a duplicate module.
func Register() *gioc.Module {
	return gioc.NewModule("CipherModule").Provide(
		gioc.FactoryProvider(ServiceToken, gioc.NewFactory(ServiceInjections, gioc.Singleton, NewService), true),
	)
}

// ResolveService returns the *Service from the container behind injections.
func ResolveService(injections gioc.Injections) *Service {
	return gioc.MustResolve[*Service](ServiceToken, injections)
}
