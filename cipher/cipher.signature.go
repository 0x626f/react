package cipher

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"fmt"
)

// minRSAKeyBits is the smallest RSA modulus accepted for signing and
// verification; the standard library only rejects keys below 1024 bits. It is
// a security floor, not a caller limit, so it is deliberately not configurable
// (go-style section 5, "Compatibility").
const minRSAKeyBits = 2048

// The signature algorithms. Each is a stateless value that holds no key, so
// one value signs and verifies for any number of concurrent callers, each with
// its own key. Each name fixes the hash function. ECDSA signatures are ASN.1
// DER. A key of the wrong type, or an RSA key under 2048 bits, is rejected
// with ErrInvalidKey. Pass a KMS or HSM backed crypto.Signer to keep the
// private key outside the process.
type (
	// Ed25519 is Ed25519 over the message itself.
	Ed25519 struct{ signing[Ed25519] }
	// ECDSAP256SHA256 is ECDSA over P-256 with SHA-256.
	ECDSAP256SHA256 struct{ signing[ECDSAP256SHA256] }
	// ECDSAP384SHA384 is ECDSA over P-384 with SHA-384.
	ECDSAP384SHA384 struct{ signing[ECDSAP384SHA384] }
	// RSAPSSSHA256 is RSASSA-PSS with SHA-256 and a salt as long as the hash.
	RSAPSSSHA256 struct{ signing[RSAPSSSHA256] }
	// RSAPKCS1v15SHA256 is RSASSA-PKCS1-v1_5 with SHA-256, kept for interop
	// with systems such as JWT RS256.
	RSAPKCS1v15SHA256 struct{ signing[RSAPKCS1v15SHA256] }
)

func (Ed25519) spec() signatureSpec {
	return signatureSpec{
		signerOptions: crypto.Hash(0),
		checkPublic:   checkEd25519,
		verify: func(key crypto.PublicKey, message, signature []byte) bool {
			return ed25519.Verify(key.(ed25519.PublicKey), message, signature)
		},
	}
}

func (ECDSAP256SHA256) spec() signatureSpec {
	return signatureSpec{
		hash:          crypto.SHA256,
		signerOptions: crypto.SHA256,
		checkPublic:   checkECDSA(elliptic.P256()),
		verify:        verifyECDSA,
	}
}

func (ECDSAP384SHA384) spec() signatureSpec {
	return signatureSpec{
		hash:          crypto.SHA384,
		signerOptions: crypto.SHA384,
		checkPublic:   checkECDSA(elliptic.P384()),
		verify:        verifyECDSA,
	}
}

func (RSAPSSSHA256) spec() signatureSpec {
	return signatureSpec{
		hash: crypto.SHA256,
		signerOptions: &rsa.PSSOptions{
			SaltLength: rsa.PSSSaltLengthEqualsHash,
			Hash:       crypto.SHA256,
		},
		checkPublic: checkRSA,
		verify: func(key crypto.PublicKey, digest, signature []byte) bool {
			return rsa.VerifyPSS(
				key.(*rsa.PublicKey),
				crypto.SHA256,
				digest,
				signature,
				&rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash},
			) == nil
		},
	}
}

func (RSAPKCS1v15SHA256) spec() signatureSpec {
	return signatureSpec{
		hash:          crypto.SHA256,
		signerOptions: crypto.SHA256,
		checkPublic:   checkRSA,
		verify: func(key crypto.PublicKey, digest, signature []byte) bool {
			return rsa.VerifyPKCS1v15(
				key.(*rsa.PublicKey),
				crypto.SHA256,
				digest,
				signature,
			) == nil
		},
	}
}

type signatureSpec struct {
	// hash is the digest applied before signing; zero signs the message itself.
	hash crypto.Hash
	// signerOptions are the options passed to crypto.Signer.Sign.
	signerOptions crypto.SignerOpts
	// checkPublic reports whether the key has the type and strength the
	// algorithm requires.
	checkPublic func(crypto.PublicKey) error
	// verify checks the signature of the digest, or of the message when hash
	// is zero.
	verify func(key crypto.PublicKey, message, signature []byte) bool
}

// signatureSpecifier is implemented by each signature type: it supplies what
// signing needs to give the type its methods.
type signatureSpecifier interface {
	spec() signatureSpec
}

// signing gives a signature type its methods, so the five types share one
// implementation. It holds no data: S alone selects the algorithm.
type signing[S signatureSpecifier] struct{}

func signatureSpecOf[S signatureSpecifier]() signatureSpec {
	var algorithm S
	return algorithm.spec()
}

// Sign returns the signature of message under key. It fails with ErrInvalidKey
// when the key has the wrong type for the algorithm or is too weak. It takes
// no context because crypto.Signer cannot honor one.
func (algorithm signing[S]) Sign(key crypto.Signer, message []byte) ([]byte, error) {
	spec := signatureSpecOf[S]()
	if key == nil {
		return nil, fmt.Errorf("%w: nil signer", ErrInvalidKey)
	}
	if err := spec.checkPublic(key.Public()); err != nil {
		return nil, err
	}
	signature, err := key.Sign(rand.Reader, spec.digestMessage(message), spec.signerOptions)
	if err != nil {
		return nil, fmt.Errorf("cipher: sign: %w", err)
	}
	return signature, nil
}

// Verify returns nil for a valid signature of message under key. A key of the
// wrong type or strength returns ErrInvalidKey; every other failure returns
// ErrInvalidSignature, without saying why.
func (algorithm signing[S]) Verify(key crypto.PublicKey, message, signature []byte) error {
	spec := signatureSpecOf[S]()
	if err := spec.checkPublic(key); err != nil {
		return err
	}
	if !spec.verify(key, spec.digestMessage(message), signature) {
		return ErrInvalidSignature
	}
	return nil
}

// digestMessage applies the algorithm's hash, or returns the message when the
// algorithm signs it directly.
func (spec signatureSpec) digestMessage(message []byte) []byte {
	if spec.hash == 0 {
		return message
	}
	digest := spec.hash.New()
	digest.Write(message)
	return digest.Sum(nil)
}

func checkEd25519(key crypto.PublicKey) error {
	public, ok := key.(ed25519.PublicKey)
	if !ok || len(public) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: expected an Ed25519 public key, got %T", ErrInvalidKey, key)
	}
	return nil
}

func checkECDSA(curve elliptic.Curve) func(crypto.PublicKey) error {
	return func(key crypto.PublicKey) error {
		public, ok := key.(*ecdsa.PublicKey)
		if !ok || public == nil || public.X == nil || public.Y == nil || public.Curve != curve {
			return fmt.Errorf(
				"%w: expected an ECDSA %s public key, got %T",
				ErrInvalidKey,
				curve.Params().Name,
				key,
			)
		}
		return nil
	}
}

func checkRSA(key crypto.PublicKey) error {
	public, ok := key.(*rsa.PublicKey)
	if !ok || public == nil || public.N == nil {
		return fmt.Errorf("%w: expected an RSA public key, got %T", ErrInvalidKey, key)
	}
	if bits := public.N.BitLen(); bits < minRSAKeyBits {
		return fmt.Errorf(
			"%w: RSA key has %d bits, at least %d are required",
			ErrInvalidKey,
			bits,
			minRSAKeyBits,
		)
	}
	return nil
}

func verifyECDSA(key crypto.PublicKey, digest, signature []byte) bool {
	return ecdsa.VerifyASN1(key.(*ecdsa.PublicKey), digest, signature)
}
