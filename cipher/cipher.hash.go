package cipher

import (
	"context"
	"crypto/sha256"
	"crypto/sha3"
	"crypto/sha512"
	"fmt"
	"hash"
	"io"

	"golang.org/x/crypto/blake2b"
)

// The hash functions. Each is a stateless value that holds nothing, so one
// value serves any number of concurrent callers. A digest is not a MAC: use
// the HMAC methods when a secret is involved. MD5 and SHA-1 are intentionally
// unsupported.
type (
	// SHA256 is SHA-256, a 32-byte digest.
	SHA256 struct{ hashing[SHA256] }
	// SHA384 is SHA-384, a 48-byte digest.
	SHA384 struct{ hashing[SHA384] }
	// SHA512 is SHA-512, a 64-byte digest.
	SHA512 struct{ hashing[SHA512] }
	// SHA512_256 is SHA-512/256, a 32-byte digest.
	SHA512_256 struct{ hashing[SHA512_256] }
	// SHA3_256 is SHA3-256, a 32-byte digest.
	SHA3_256 struct{ hashing[SHA3_256] }
	// SHA3_512 is SHA3-512, a 64-byte digest.
	SHA3_512 struct{ hashing[SHA3_512] }
	// BLAKE2b_256 is BLAKE2b with a 32-byte digest.
	BLAKE2b_256 struct{ hashing[BLAKE2b_256] }
	// BLAKE2b_512 is BLAKE2b with a 64-byte digest.
	BLAKE2b_512 struct{ hashing[BLAKE2b_512] }
)

func (SHA256) spec() hashSpec {
	return hashSpec{new: sha256.New, size: sha256.Size}
}

func (SHA384) spec() hashSpec {
	return hashSpec{new: sha512.New384, size: sha512.Size384}
}

func (SHA512) spec() hashSpec {
	return hashSpec{new: sha512.New, size: sha512.Size}
}

func (SHA512_256) spec() hashSpec {
	return hashSpec{new: sha512.New512_256, size: sha512.Size256}
}

func (SHA3_256) spec() hashSpec {
	return hashSpec{new: func() hash.Hash { return sha3.New256() }, size: 32}
}

func (SHA3_512) spec() hashSpec {
	return hashSpec{new: func() hash.Hash { return sha3.New512() }, size: 64}
}

func (BLAKE2b_256) spec() hashSpec {
	return hashSpec{new: newBlake2b(blake2b.New256), size: blake2b.Size256}
}

func (BLAKE2b_512) spec() hashSpec {
	return hashSpec{new: newBlake2b(blake2b.New512), size: blake2b.Size}
}

// newBlake2b adapts the keyed BLAKE2b constructors, which only fail for an
// oversized key, to an unkeyed hash.Hash factory.
func newBlake2b(constructor func(key []byte) (hash.Hash, error)) func() hash.Hash {
	return func() hash.Hash {
		digest, _ := constructor(nil)
		return digest
	}
}

type hashSpec struct {
	new  func() hash.Hash
	size int
}

// hashSpecifier is implemented by each hash type: it supplies the constructor
// and size that hashing needs to give the type its methods.
type hashSpecifier interface {
	spec() hashSpec
}

// hashing gives a hash type its methods, so the eight types share one
// implementation. It holds no data: H alone selects the hash function.
type hashing[H hashSpecifier] struct{}

func hashSpecOf[H hashSpecifier]() hashSpec {
	var algorithm H
	return algorithm.spec()
}

// Digest returns the digest of data.
func (algorithm hashing[H]) Digest(data []byte) []byte {
	digest := hashSpecOf[H]().new()
	digest.Write(data)
	return digest.Sum(nil)
}

// DigestReader returns the digest of everything reader yields. The context is
// checked between reads, so a cancelled context stops a slow reader.
func (algorithm hashing[H]) DigestReader(
	ctx context.Context,
	reader io.Reader,
) ([]byte, error) {
	digest := hashSpecOf[H]().new()
	_, err := io.Copy(digest, contextReader{ctx: cipherContext(ctx), reader: reader})
	if err != nil {
		return nil, fmt.Errorf("cipher: digest reader: %w", err)
	}
	return digest.Sum(nil), nil
}

// New returns a new streaming hash.Hash of the algorithm.
func (algorithm hashing[H]) New() hash.Hash {
	return hashSpecOf[H]().new()
}

// Size returns the digest length in bytes.
func (algorithm hashing[H]) Size() int {
	return hashSpecOf[H]().size
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (reader contextReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.reader.Read(buffer)
}
