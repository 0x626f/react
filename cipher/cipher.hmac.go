package cipher

import (
	"crypto/hmac"
	"hash"
)

// HMAC returns the HMAC of message under key with this hash function. An empty
// key returns ErrKeyRequired. Keys shorter than the digest weaken the MAC, and
// the caller owns that choice. The key is used for this call only.
func (algorithm hashing[H]) HMAC(key, message []byte) ([]byte, error) {
	authenticator, err := algorithm.NewHMAC(key)
	if err != nil {
		return nil, err
	}
	authenticator.Write(message)
	return authenticator.Sum(nil), nil
}

// VerifyHMAC returns nil when tag is the HMAC of message under key and
// ErrInvalidTag otherwise. The comparison runs in constant time.
func (algorithm hashing[H]) VerifyHMAC(key, message, tag []byte) error {
	expected, err := algorithm.HMAC(key, message)
	if err != nil {
		return err
	}
	if !hmac.Equal(tag, expected) {
		return ErrInvalidTag
	}
	return nil
}

// NewHMAC returns a streaming hash.Hash that computes the HMAC under key. An
// empty key returns ErrKeyRequired.
func (algorithm hashing[H]) NewHMAC(key []byte) (hash.Hash, error) {
	if len(key) == 0 {
		return nil, ErrKeyRequired
	}
	return hmac.New(hashSpecOf[H]().new, key), nil
}
