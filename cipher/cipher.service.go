// Package cipher provides authenticated encryption, hashing, HMAC, digital
// signatures and password hashing built on the standard library and
// golang.org/x/crypto.
//
// Every algorithm is a stateless type reached through an accessor of Service
// (service.AES256GCM(), service.SHA256(), service.Ed25519(), …). The key is an
// argument of each call, so concurrent requests can use different algorithms
// and keys without sharing state or locking.
package cipher

import "github.com/0x626f/gioc"

// Service is the container's entry point to the algorithms. It holds no state:
// it has no configured algorithm and no key, so one Service serves any number
// of concurrent requests that use different algorithms and different keys, with
// no locking. Each accessor returns the stateless implementation of the
// algorithm it is named after; PasswordHasher returns a password hasher for the
// cost settings it is given.
type Service struct{}

// ServiceInjections are the dependencies of a Service: none.
var ServiceInjections = gioc.Inject()

// NewService builds a Service.
func NewService(injections gioc.Injections) (*Service, error) {
	injections.Require(ServiceInjections...)
	return &Service{}, nil
}

// Each accessor below returns the stateless implementation of the algorithm it
// is named after.

func (*Service) AES256GCM() AES256GCM                 { return AES256GCM{} }
func (*Service) AES128GCM() AES128GCM                 { return AES128GCM{} }
func (*Service) ChaCha20Poly1305() ChaCha20Poly1305   { return ChaCha20Poly1305{} }
func (*Service) XChaCha20Poly1305() XChaCha20Poly1305 { return XChaCha20Poly1305{} }
func (*Service) SHA256() SHA256                       { return SHA256{} }
func (*Service) SHA384() SHA384                       { return SHA384{} }
func (*Service) SHA512() SHA512                       { return SHA512{} }
func (*Service) SHA512_256() SHA512_256               { return SHA512_256{} }
func (*Service) SHA3_256() SHA3_256                   { return SHA3_256{} }
func (*Service) SHA3_512() SHA3_512                   { return SHA3_512{} }
func (*Service) BLAKE2b_256() BLAKE2b_256             { return BLAKE2b_256{} }
func (*Service) BLAKE2b_512() BLAKE2b_512             { return BLAKE2b_512{} }
func (*Service) Ed25519() Ed25519                     { return Ed25519{} }
func (*Service) ECDSAP256SHA256() ECDSAP256SHA256     { return ECDSAP256SHA256{} }
func (*Service) ECDSAP384SHA384() ECDSAP384SHA384     { return ECDSAP384SHA384{} }
func (*Service) RSAPSSSHA256() RSAPSSSHA256           { return RSAPSSSHA256{} }
func (*Service) RSAPKCS1v15SHA256() RSAPKCS1v15SHA256 { return RSAPKCS1v15SHA256{} }
