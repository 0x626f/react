package cipher

import (
	"context"
	"crypto"
	"hash"
	"io"
	"testing"
)

// testAlgorithm is what the four authenticated encryption types share, so one
// test body can run against each of them.
type testAlgorithm interface {
	KeySize() int
	Encrypt(ctx context.Context, key, plaintext []byte, associatedData ...[]byte) ([]byte, error)
	Decrypt(ctx context.Context, key, ciphertext []byte, associatedData ...[]byte) ([]byte, error)
}

// testHash is what the eight hash types share.
type testHash interface {
	Digest(data []byte) []byte
	DigestReader(ctx context.Context, reader io.Reader) ([]byte, error)
	New() hash.Hash
	Size() int
	HMAC(key, message []byte) ([]byte, error)
	VerifyHMAC(key, message, tag []byte) error
	NewHMAC(key []byte) (hash.Hash, error)
}

// testSignature is what the five signature types share.
type testSignature interface {
	Sign(key crypto.Signer, message []byte) ([]byte, error)
	Verify(key crypto.PublicKey, message, signature []byte) error
	ParsePrivateKey(data []byte) (crypto.Signer, error)
	ParsePublicKey(data []byte) (crypto.PublicKey, error)
}

// newTestService builds a Service as the container does.
func newTestService(t *testing.T) *Service {
	t.Helper()
	service, err := NewService(nil)
	if err != nil {
		t.Fatal(err)
	}
	return service
}
