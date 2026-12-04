package cipher

import "errors"

var (
	// ErrKeyRequired is returned when an encryption or HMAC key is empty.
	ErrKeyRequired = errors.New("cipher: key is required")
	// ErrInvalidKeySize is returned when an encryption key does not have the size the algorithm requires.
	ErrInvalidKeySize = errors.New("cipher: invalid key size")
	// ErrInvalidCiphertext is returned when a ciphertext is too short or carries another algorithm's version byte.
	ErrInvalidCiphertext = errors.New("cipher: invalid ciphertext")
	// ErrDecryption is returned when authentication of a ciphertext fails.
	ErrDecryption = errors.New("cipher: decrypt")
	// ErrAssociatedData is returned when more than one associated-data value is supplied.
	ErrAssociatedData = errors.New("cipher: at most one associated-data value is supported")
	// ErrInvalidKey is returned when a signing key cannot be parsed, has the wrong type for the algorithm, or is too weak.
	ErrInvalidKey = errors.New("cipher: invalid key")
	// ErrInvalidTag is returned when an HMAC tag does not match the message.
	ErrInvalidTag = errors.New("cipher: invalid tag")
	// ErrInvalidSignature is returned for every signature verification failure; it never says why.
	ErrInvalidSignature = errors.New("cipher: invalid signature")
	// ErrPasswordMismatch is returned when a password does not match its stored hash.
	ErrPasswordMismatch = errors.New("cipher: password mismatch")
	// ErrInvalidPasswordHash is returned when a stored password hash is malformed, unsupported or exceeds the configured cost caps.
	ErrInvalidPasswordHash = errors.New("cipher: invalid password hash")
	// ErrPasswordHasherBusy is returned, with the context's cause, when the context of PasswordHasher.Hash or Verify ends while it waits for one of the MaxConcurrent derivation slots.
	ErrPasswordHasherBusy = errors.New("cipher: password hasher busy")
	// ErrInvalidPasswordOptions is returned when PasswordOptions hold an unusable value, or when a PasswordHasher was not built by Service.PasswordHasher.
	ErrInvalidPasswordOptions = errors.New("cipher: invalid password options")
	// ErrUnknownKey is returned when a keyed ciphertext names a key ID that its Keyring does not hold.
	ErrUnknownKey = errors.New("cipher: unknown key ID")
	// ErrInvalidKeyringOptions is returned when KeyringOptions hold an unusable value, or when a Keyring was not built by an algorithm's Keyring method.
	ErrInvalidKeyringOptions = errors.New("cipher: invalid keyring options")
)
