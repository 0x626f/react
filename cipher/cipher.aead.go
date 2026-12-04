package cipher

import (
	"context"
	"crypto/aes"
	stdcipher "crypto/cipher"
	"crypto/rand"
	"fmt"
	"io"

	"golang.org/x/crypto/chacha20poly1305"
)

// The authenticated encryption algorithms. Each is a stateless value: it holds
// no key and no lock, so one value serves any number of concurrent requests,
// each with its own key. A ciphertext is the algorithm's version byte, the
// random nonce and the sealed payload; Decrypt only opens its own algorithm's
// ciphertexts. Version bytes are permanent and never reused. The version byte
// with its high bit set (0x81 to 0x84) marks the keyed format a Keyring
// writes, which also carries a key ID; bytes 0x80 and above are never an
// unkeyed version.
//
// Random 96-bit nonces limit AES-GCM and ChaCha20-Poly1305 to about 2^32
// messages per key: prefer XChaCha20Poly1305, whose 192-bit nonce has no such
// limit, for high volume.
type (
	// AES256GCM is AES-256-GCM, wire version 1, with a 32-byte key.
	AES256GCM struct{}
	// AES128GCM is AES-128-GCM, wire version 2, with a 16-byte key.
	AES128GCM struct{}
	// ChaCha20Poly1305 is ChaCha20-Poly1305, wire version 3, with a 32-byte key.
	ChaCha20Poly1305 struct{}
	// XChaCha20Poly1305 is XChaCha20-Poly1305, wire version 4, with a 32-byte key.
	XChaCha20Poly1305 struct{}
)

var (
	aes256GCMSpec = aeadSpec{
		name: "aes-256-gcm", version: 1, keySize: 32, new: newGCM,
	}
	aes128GCMSpec = aeadSpec{
		name: "aes-128-gcm", version: 2, keySize: 16, new: newGCM,
	}
	chaCha20Poly1305Spec = aeadSpec{
		name: "chacha20-poly1305", version: 3,
		keySize: chacha20poly1305.KeySize, new: chacha20poly1305.New,
	}
	xChaCha20Poly1305Spec = aeadSpec{
		name: "xchacha20-poly1305", version: 4,
		keySize: chacha20poly1305.KeySize, new: chacha20poly1305.NewX,
	}
)

func (algorithm AES256GCM) KeySize() int { return aes256GCMSpec.keySize }

// Encrypt seals plaintext under key with a random nonce. Callers may pass zero
// or one associated-data value; it is authenticated but not encrypted. The key
// is used for this call only and never retained.
func (algorithm AES256GCM) Encrypt(
	ctx context.Context,
	key, plaintext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	return aes256GCMSpec.encrypt(ctx, key, plaintext, associatedData)
}

// Decrypt opens ciphertext produced by Encrypt under the same key and
// associated data.
func (algorithm AES256GCM) Decrypt(
	ctx context.Context,
	key, ciphertext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	return aes256GCMSpec.decrypt(ctx, key, ciphertext, associatedData)
}

// Keyring builds a Keyring that encrypts with this algorithm under the
// primary key of options and decrypts under any of its keys; see
// KeyringOptions.
func (algorithm AES256GCM) Keyring(options KeyringOptions) (*Keyring, error) {
	return newKeyring(aes256GCMSpec, options)
}

func (algorithm AES128GCM) KeySize() int { return aes128GCMSpec.keySize }

// Encrypt seals plaintext under key; see AES256GCM.Encrypt.
func (algorithm AES128GCM) Encrypt(
	ctx context.Context,
	key, plaintext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	return aes128GCMSpec.encrypt(ctx, key, plaintext, associatedData)
}

// Decrypt opens ciphertext produced by Encrypt; see AES256GCM.Decrypt.
func (algorithm AES128GCM) Decrypt(
	ctx context.Context,
	key, ciphertext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	return aes128GCMSpec.decrypt(ctx, key, ciphertext, associatedData)
}

// Keyring builds a Keyring for this algorithm; see AES256GCM.Keyring.
func (algorithm AES128GCM) Keyring(options KeyringOptions) (*Keyring, error) {
	return newKeyring(aes128GCMSpec, options)
}

func (algorithm ChaCha20Poly1305) KeySize() int { return chaCha20Poly1305Spec.keySize }

// Encrypt seals plaintext under key; see AES256GCM.Encrypt.
func (algorithm ChaCha20Poly1305) Encrypt(
	ctx context.Context,
	key, plaintext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	return chaCha20Poly1305Spec.encrypt(ctx, key, plaintext, associatedData)
}

// Decrypt opens ciphertext produced by Encrypt; see AES256GCM.Decrypt.
func (algorithm ChaCha20Poly1305) Decrypt(
	ctx context.Context,
	key, ciphertext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	return chaCha20Poly1305Spec.decrypt(ctx, key, ciphertext, associatedData)
}

// Keyring builds a Keyring for this algorithm; see AES256GCM.Keyring.
func (algorithm ChaCha20Poly1305) Keyring(options KeyringOptions) (*Keyring, error) {
	return newKeyring(chaCha20Poly1305Spec, options)
}

func (algorithm XChaCha20Poly1305) KeySize() int { return xChaCha20Poly1305Spec.keySize }

// Encrypt seals plaintext under key; see AES256GCM.Encrypt.
func (algorithm XChaCha20Poly1305) Encrypt(
	ctx context.Context,
	key, plaintext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	return xChaCha20Poly1305Spec.encrypt(ctx, key, plaintext, associatedData)
}

// Decrypt opens ciphertext produced by Encrypt; see AES256GCM.Decrypt.
func (algorithm XChaCha20Poly1305) Decrypt(
	ctx context.Context,
	key, ciphertext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	return xChaCha20Poly1305Spec.decrypt(ctx, key, ciphertext, associatedData)
}

// Keyring builds a Keyring for this algorithm; see AES256GCM.Keyring.
func (algorithm XChaCha20Poly1305) Keyring(options KeyringOptions) (*Keyring, error) {
	return newKeyring(xChaCha20Poly1305Spec, options)
}

// aeadSpec holds what the four algorithm types share: the wire version, the
// key size and the constructor of the standard-library AEAD.
type aeadSpec struct {
	name    string
	version byte
	keySize int
	new     func(key []byte) (stdcipher.AEAD, error)
}

func newGCM(key []byte) (stdcipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("cipher: create AES cipher: %w", err)
	}
	aead, err := stdcipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("cipher: create AES-GCM cipher: %w", err)
	}
	return aead, nil
}

// aead builds the AEAD for key, checking its size first.
func (spec aeadSpec) aead(key []byte) (stdcipher.AEAD, error) {
	if len(key) == 0 {
		return nil, ErrKeyRequired
	}
	if len(key) != spec.keySize {
		return nil, fmt.Errorf(
			"%w: %s requires %d bytes, got %d",
			ErrInvalidKeySize,
			spec.name,
			spec.keySize,
			len(key),
		)
	}
	return spec.new(key)
}

func (spec aeadSpec) encrypt(
	ctx context.Context,
	key, plaintext []byte,
	associatedData [][]byte,
) ([]byte, error) {
	if err := cipherContext(ctx).Err(); err != nil {
		return nil, err
	}
	aead, err := spec.aead(key)
	if err != nil {
		return nil, err
	}
	authenticated, err := oneAssociatedData(associatedData)
	if err != nil {
		return nil, err
	}
	return seal(aead, []byte{spec.version}, plaintext, authenticated)
}

func (spec aeadSpec) decrypt(
	ctx context.Context,
	key, ciphertext []byte,
	associatedData [][]byte,
) ([]byte, error) {
	if err := cipherContext(ctx).Err(); err != nil {
		return nil, err
	}
	aead, err := spec.aead(key)
	if err != nil {
		return nil, err
	}
	authenticated, err := oneAssociatedData(associatedData)
	if err != nil {
		return nil, err
	}
	if len(ciphertext) == 0 || ciphertext[0] != spec.version {
		return nil, ErrInvalidCiphertext
	}
	return open(aead, ciphertext, 1, authenticated)
}

// seal returns header, a random nonce and plaintext sealed under aead with
// associatedData.
func seal(aead stdcipher.AEAD, header, plaintext, associatedData []byte) ([]byte, error) {
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("cipher: generate nonce: %w", err)
	}
	result := make([]byte, 0, len(header)+len(nonce)+len(plaintext)+aead.Overhead())
	result = append(append(result, header...), nonce...)
	return aead.Seal(result, nonce, plaintext, associatedData), nil
}

// open opens the nonce and sealed payload that follow a header of headerSize
// bytes in ciphertext.
func open(
	aead stdcipher.AEAD,
	ciphertext []byte,
	headerSize int,
	associatedData []byte,
) ([]byte, error) {
	nonceEnd := headerSize + aead.NonceSize()
	if len(ciphertext) < nonceEnd+aead.Overhead() {
		return nil, ErrInvalidCiphertext
	}
	plaintext, err := aead.Open(
		nil,
		ciphertext[headerSize:nonceEnd],
		ciphertext[nonceEnd:],
		associatedData,
	)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryption, err)
	}
	return plaintext, nil
}

func oneAssociatedData(values [][]byte) ([]byte, error) {
	switch len(values) {
	case 0:
		return nil, nil
	case 1:
		return values[0], nil
	default:
		return nil, ErrAssociatedData
	}
}
