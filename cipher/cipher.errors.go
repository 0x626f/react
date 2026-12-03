package cipher

import "errors"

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
