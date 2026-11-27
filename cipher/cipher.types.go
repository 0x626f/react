// Package cipher provides configurable authenticated encryption services.
package cipher

import "errors"

type Algorithm string

const (
	AES256GCM Algorithm = "aes-256-gcm"

	aes256GCMVersion byte = 1
)

var (
	ErrNilService           = errors.New("cipher: nil service")
	ErrAlgorithmRequired    = errors.New("cipher: algorithm is required")
	ErrUnsupportedAlgorithm = errors.New("cipher: unsupported algorithm")
	ErrKeyRequired          = errors.New("cipher: key is required")
	ErrInvalidKeySize       = errors.New("cipher: invalid key size")
	ErrInvalidCiphertext    = errors.New("cipher: invalid ciphertext")
	ErrDecryption           = errors.New("cipher: decrypt")
	ErrAssociatedData       = errors.New("cipher: at most one associated-data value is supported")
)
