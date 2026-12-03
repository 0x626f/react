package cipher

import (
	"crypto"
	"crypto/x509"
	"encoding/pem"
	"fmt"
)

// ParsePrivateKey parses a PKCS#8 private key, PEM encoded or raw DER, and
// checks it against the algorithm. The result can be passed to Sign.
func (algorithm signing[S]) ParsePrivateKey(data []byte) (crypto.Signer, error) {
	parsed, err := x509.ParsePKCS8PrivateKey(keyDER(data))
	if err != nil {
		return nil, fmt.Errorf("%w: parse PKCS#8 private key: %v", ErrInvalidKey, err)
	}
	signer, ok := parsed.(crypto.Signer)
	if !ok {
		return nil, fmt.Errorf("%w: %T cannot sign", ErrInvalidKey, parsed)
	}
	if err = signatureSpecOf[S]().checkPublic(signer.Public()); err != nil {
		return nil, err
	}
	return signer, nil
}

// ParsePublicKey parses a PKIX public key, PEM encoded or raw DER, and checks
// it against the algorithm. The result can be passed to Verify.
func (algorithm signing[S]) ParsePublicKey(data []byte) (crypto.PublicKey, error) {
	parsed, err := x509.ParsePKIXPublicKey(keyDER(data))
	if err != nil {
		return nil, fmt.Errorf("%w: parse PKIX public key: %v", ErrInvalidKey, err)
	}
	if err = signatureSpecOf[S]().checkPublic(parsed); err != nil {
		return nil, err
	}
	return parsed, nil
}

// keyDER returns the DER bytes of a PEM block, or data itself when it is not
// PEM.
func keyDER(data []byte) []byte {
	if block, _ := pem.Decode(data); block != nil {
		return block.Bytes
	}
	return data
}
