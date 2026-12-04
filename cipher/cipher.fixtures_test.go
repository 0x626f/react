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

// testAEADGoldens are ciphertexts of "wallet-secret" with associated data
// "aad", under the key 0x00, 0x01, … of each algorithm's size and the nonce
// 0xa0, 0xa1, … of its nonce size. They were produced with the standard
// library and golang.org/x/crypto alone, independently of this package: unkeyed
// is version, nonce, payload; keyed is version|0x80, key ID 7, nonce, payload
// sealed with the five header bytes before "aad" as associated data.
var testAEADGoldens = []struct {
	name      string
	algorithm testAlgorithm
	keyring   func(KeyringOptions) (*Keyring, error)
	unkeyed   string
	keyed     string
}{
	{
		"AES256GCM", AES256GCM{}, AES256GCM{}.Keyring,
		"01a0a1a2a3a4a5a6a7a8a9aaab9179104120bf2fcc0706f5b67330d75216e6109c96d21b58a858736e47",
		"8100000007a0a1a2a3a4a5a6a7a8a9aaab9179104120bf2fcc0706f5b67378424df2fdd054cf4bf1cae0855c79d4",
	},
	{
		"AES128GCM", AES128GCM{}, AES128GCM{}.Keyring,
		"02a0a1a2a3a4a5a6a7a8a9aaabdde754d71bfd1e79ef1bc76532b68e5fb2e2b918c6dc22d8125741d5ca",
		"8200000007a0a1a2a3a4a5a6a7a8a9aaabdde754d71bfd1e79ef1bc76532bfdb7a336237e43151dd82869ad61fa7",
	},
	{
		"ChaCha20Poly1305", ChaCha20Poly1305{}, ChaCha20Poly1305{}.Keyring,
		"03a0a1a2a3a4a5a6a7a8a9aaab7bca14332892efdec56c81718847a615623b6ccb605370a54238a82082",
		"8300000007a0a1a2a3a4a5a6a7a8a9aaab7bca14332892efdec56c817188a3916f7d733cbe97b25187331a4a192b",
	},
	{
		"XChaCha20Poly1305", XChaCha20Poly1305{}, XChaCha20Poly1305{}.Keyring,
		"04a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7328d6671d22989df040c5fec051c4787fe23d387338bb96dc757a12547",
		"8400000007a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7328d6671d22989df040c5fec0512821c5a8f5abb544921945949795a5b",
	},
}

// testGoldenKey returns the key 0x00, 0x01, … of size bytes.
func testGoldenKey(size int) []byte {
	key := make([]byte, size)
	for index := range key {
		key[index] = byte(index)
	}
	return key
}
