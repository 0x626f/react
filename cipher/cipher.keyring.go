package cipher

import (
	"context"
	stdcipher "crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
)

const (
	// keyedFlag is set in the version byte of the keyed format.
	keyedFlag byte = 0x80
	// keyedHeaderSize is the keyed format's header: the version byte and the
	// big-endian 32-bit key ID.
	keyedHeaderSize = 1 + 4
)

// KeyringOptions configure a Keyring.
type KeyringOptions struct {
	// Keys maps each key ID to its key. IDs are non-zero, and every key has the
	// algorithm's KeySize. The keyring builds its ciphers from the keys once
	// and keeps no reference to the slices.
	Keys map[uint32][]byte
	// Primary is the ID of the key that Encrypt seals new ciphertexts with. It
	// must be in Keys.
	Primary uint32
	// Unkeyed is the ID of the key that opens ciphertexts in the unkeyed
	// format, written by the algorithm's own Encrypt before the keyring was
	// adopted. It must be in Keys when set. Zero, the default, rejects them
	// with ErrInvalidCiphertext.
	Unkeyed uint32
}

// Keyring encrypts with one primary key and decrypts with any key it holds,
// found by the key ID each ciphertext carries, so keys can be rotated without
// re-encrypting stored data at once. A keyed ciphertext is the algorithm's
// version byte with its high bit set (0x81 to 0x84), the big-endian 32-bit key
// ID, the random nonce and the sealed payload. The version byte and the key ID
// are authenticated as associated data, before the caller's own, so neither
// can be altered or swapped. A Keyring holds its keys, unlike the stateless
// algorithms; it is immutable and safe for concurrent use. Build it with an
// algorithm's Keyring method: a zero Keyring returns ErrInvalidKeyringOptions.
type Keyring struct {
	spec    aeadSpec
	primary uint32
	unkeyed uint32
	aeads   map[uint32]stdcipher.AEAD
}

func newKeyring(spec aeadSpec, options KeyringOptions) (*Keyring, error) {
	keyring := &Keyring{
		spec:    spec,
		primary: options.Primary,
		unkeyed: options.Unkeyed,
		aeads:   make(map[uint32]stdcipher.AEAD, len(options.Keys)),
	}
	var problems []error
	if len(options.Keys) == 0 {
		problems = append(problems, errors.New("at least one key is required"))
	}
	for _, id := range slices.Sorted(maps.Keys(options.Keys)) {
		if id == 0 {
			problems = append(problems, errors.New("key ID 0 is reserved"))
			continue
		}
		aead, err := spec.aead(options.Keys[id])
		if err != nil {
			problems = append(problems, fmt.Errorf("key %d: %w", id, err))
			continue
		}
		keyring.aeads[id] = aead
	}
	if _, found := options.Keys[options.Primary]; !found || options.Primary == 0 {
		problems = append(problems, fmt.Errorf("primary key %d is not in the keys", options.Primary))
	}
	if _, found := options.Keys[options.Unkeyed]; options.Unkeyed != 0 && !found {
		problems = append(problems, fmt.Errorf("unkeyed key %d is not in the keys", options.Unkeyed))
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("%w: %w", ErrInvalidKeyringOptions, errors.Join(problems...))
	}
	return keyring, nil
}

// Encrypt seals plaintext under the primary key with a random nonce, in the
// keyed format. Callers may pass zero or one associated-data value; it is
// authenticated but not encrypted.
func (keyring *Keyring) Encrypt(
	ctx context.Context,
	plaintext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	if err := keyring.usable(ctx); err != nil {
		return nil, err
	}
	authenticated, err := oneAssociatedData(associatedData)
	if err != nil {
		return nil, err
	}
	header := binary.BigEndian.AppendUint32(
		[]byte{keyedFlag | keyring.spec.version},
		keyring.primary,
	)
	return seal(
		keyring.aeads[keyring.primary],
		header,
		plaintext,
		slices.Concat(header, authenticated),
	)
}

// Decrypt opens a keyed ciphertext of this keyring's algorithm under the key
// its ID names, or an unkeyed one under the Unkeyed key when it is set, with
// the same associated data it was sealed with. An ID the keyring does not hold
// returns ErrUnknownKey; another algorithm's ciphertext, or an unkeyed one
// without an Unkeyed key, returns ErrInvalidCiphertext.
func (keyring *Keyring) Decrypt(
	ctx context.Context,
	ciphertext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	if err := keyring.usable(ctx); err != nil {
		return nil, err
	}
	authenticated, err := oneAssociatedData(associatedData)
	if err != nil {
		return nil, err
	}
	switch {
	case len(ciphertext) == 0:
		return nil, ErrInvalidCiphertext
	case ciphertext[0] == keyring.spec.version && keyring.unkeyed != 0:
		return open(keyring.aeads[keyring.unkeyed], ciphertext, 1, authenticated)
	case ciphertext[0] != keyedFlag|keyring.spec.version || len(ciphertext) < keyedHeaderSize:
		return nil, ErrInvalidCiphertext
	}
	id := binary.BigEndian.Uint32(ciphertext[1:keyedHeaderSize])
	aead, found := keyring.aeads[id]
	if !found {
		return nil, fmt.Errorf("%w: %d", ErrUnknownKey, id)
	}
	return open(
		aead,
		ciphertext,
		keyedHeaderSize,
		slices.Concat(ciphertext[:keyedHeaderSize], authenticated),
	)
}

// NeedsRotation reports whether ciphertext should be decrypted and encrypted
// again to move it to the primary key: it is not a keyed ciphertext of this
// keyring's algorithm under the primary key ID. It does not authenticate
// ciphertext. A nil or zero Keyring reports false.
func (keyring *Keyring) NeedsRotation(ciphertext []byte) bool {
	if keyring == nil || keyring.primary == 0 {
		return false
	}
	return len(ciphertext) < keyedHeaderSize ||
		ciphertext[0] != keyedFlag|keyring.spec.version ||
		binary.BigEndian.Uint32(ciphertext[1:keyedHeaderSize]) != keyring.primary
}

// usable rejects a Keyring that an algorithm's Keyring method did not build,
// and a cancelled context.
func (keyring *Keyring) usable(ctx context.Context) error {
	if keyring == nil || keyring.primary == 0 {
		return fmt.Errorf("%w: build the keyring with an algorithm's Keyring method", ErrInvalidKeyringOptions)
	}
	return cipherContext(ctx).Err()
}
