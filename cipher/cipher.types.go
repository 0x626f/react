// Package cipher provides configurable authenticated encryption services.
package cipher

type Algorithm string

const (
	AES256GCM Algorithm = "aes-256-gcm"

	aes256GCMVersion byte = 1
)
