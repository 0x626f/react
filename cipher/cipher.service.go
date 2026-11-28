package cipher

import (
	"context"
	"crypto/aes"
	stdcipher "crypto/cipher"
	"crypto/rand"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"

	"github.com/0x626f/gioc"
)

// CipherService is a configurable authenticated cipher. Its setters make it
// suitable for prototype scope: each consumer configures an isolated service
// without mutating another consumer's encryption state.
type CipherService struct {
	mu        sync.RWMutex
	algorithm Algorithm
	key       []byte
	aead      stdcipher.AEAD
}

// ServiceInjections are the dependencies of a CipherService: none; each
// consumer configures its own algorithm and key.
var ServiceInjections = gioc.Inject()

// NewCipherService builds an unconfigured cipher; SetAlgorithm and SetKey
// configure it.
func NewCipherService(injections gioc.Injections) (*CipherService, error) {
	gioc.Require(injections, ServiceInjections...)
	return &CipherService{}, nil
}

func (service *CipherService) SetAlgorithm(
	ctx context.Context,
	algorithm Algorithm,
) error {
	if service == nil {
		return ErrNilService
	}
	if err := cipherContext(ctx).Err(); err != nil {
		return err
	}
	algorithm = normalizeAlgorithm(algorithm)
	if algorithm != AES256GCM {
		return fmt.Errorf("%w: %q", ErrUnsupportedAlgorithm, algorithm)
	}

	service.mu.Lock()
	defer service.mu.Unlock()
	if len(service.key) == 0 {
		service.algorithm = algorithm
		service.aead = nil
		return nil
	}
	aead, err := createAEAD(algorithm, service.key)
	if err != nil {
		return err
	}
	service.algorithm = algorithm
	service.aead = aead
	return nil
}

func (service *CipherService) SetKey(ctx context.Context, key []byte) error {
	if service == nil {
		return ErrNilService
	}
	if err := cipherContext(ctx).Err(); err != nil {
		return err
	}
	if len(key) == 0 {
		return ErrKeyRequired
	}
	key = slices.Clone(key)

	service.mu.Lock()
	defer service.mu.Unlock()
	if service.algorithm == "" {
		clear(service.key)
		service.key = key
		service.aead = nil
		return nil
	}
	aead, err := createAEAD(service.algorithm, key)
	if err != nil {
		return err
	}
	clear(service.key)
	service.key = key
	service.aead = aead
	return nil
}

// Encrypt seals plaintext with a random nonce. Callers may pass zero or one
// associated-data value; associated data is authenticated but not encrypted.
func (service *CipherService) Encrypt(
	ctx context.Context,
	plaintext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	if err := cipherContext(ctx).Err(); err != nil {
		return nil, err
	}
	aead, version, err := service.configuredCipher()
	if err != nil {
		return nil, err
	}
	authenticated, err := oneAssociatedData(associatedData)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("cipher: generate nonce: %w", err)
	}
	result := make(
		[]byte,
		1,
		1+len(nonce)+len(plaintext)+aead.Overhead(),
	)
	result[0] = version
	result = append(result, nonce...)
	return aead.Seal(result, nonce, plaintext, authenticated), nil
}

// Decrypt opens ciphertext produced by Encrypt. The same associated data used
// for encryption must be supplied when opening the ciphertext.
func (service *CipherService) Decrypt(
	ctx context.Context,
	ciphertext []byte,
	associatedData ...[]byte,
) ([]byte, error) {
	if err := cipherContext(ctx).Err(); err != nil {
		return nil, err
	}
	aead, version, err := service.configuredCipher()
	if err != nil {
		return nil, err
	}
	authenticated, err := oneAssociatedData(associatedData)
	if err != nil {
		return nil, err
	}
	nonceSize := aead.NonceSize()
	if len(ciphertext) < 1+nonceSize+aead.Overhead() ||
		ciphertext[0] != version {
		return nil, ErrInvalidCiphertext
	}
	nonce := ciphertext[1 : 1+nonceSize]
	plaintext, err := aead.Open(
		nil,
		nonce,
		ciphertext[1+nonceSize:],
		authenticated,
	)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryption, err)
	}
	return plaintext, nil
}

func (service *CipherService) configuredCipher() (
	stdcipher.AEAD,
	byte,
	error,
) {
	if service == nil {
		return nil, 0, ErrNilService
	}
	service.mu.RLock()
	defer service.mu.RUnlock()
	if service.algorithm == "" {
		return nil, 0, ErrAlgorithmRequired
	}
	if len(service.key) == 0 || service.aead == nil {
		return nil, 0, ErrKeyRequired
	}
	return service.aead, algorithmVersion(service.algorithm), nil
}

func createAEAD(algorithm Algorithm, key []byte) (stdcipher.AEAD, error) {
	switch algorithm {
	case AES256GCM:
		if len(key) != 32 {
			return nil, fmt.Errorf(
				"%w: %s requires 32 bytes, got %d",
				ErrInvalidKeySize,
				algorithm,
				len(key),
			)
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, fmt.Errorf("cipher: create AES cipher: %w", err)
		}
		aead, err := stdcipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("cipher: create AES-GCM cipher: %w", err)
		}
		return aead, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedAlgorithm, algorithm)
	}
}

func algorithmVersion(algorithm Algorithm) byte {
	switch algorithm {
	case AES256GCM:
		return aes256GCMVersion
	default:
		return 0
	}
}

func normalizeAlgorithm(algorithm Algorithm) Algorithm {
	return Algorithm(strings.ToLower(strings.TrimSpace(string(algorithm))))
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

func cipherContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}
