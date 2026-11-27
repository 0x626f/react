package cipher

import (
	"github.com/0x626f/gioc"
)

var (
	CipherServiceToken = gioc.NewToken("CipherService")
	ServiceToken       = CipherServiceToken
)

// Module exposes a new configurable CipherService for every resolution.
func Module() *gioc.Module {
	return gioc.NewModule("Cipher").
		Provide(
			cipherServiceProvider(),
		)
}

func cipherServiceProvider() gioc.IProvider {
	return gioc.FactoryProvider(
		CipherServiceToken,
		gioc.NewFactory(ServiceInjections, gioc.Prototype, NewCipherService),
		true,
	)
}

func ResolveCipherService(injections gioc.Injections) *CipherService {
	return gioc.MustResolve[*CipherService](CipherServiceToken, injections)
}

func ResolveService(injections gioc.Injections) *CipherService {
	return ResolveCipherService(injections)
}
