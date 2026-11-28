package cipher

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"testing"
)

func TestCipherServiceEncryptsWithAuthenticatedRandomNonces(t *testing.T) {
	service := configuredCipherService(t, "test key")
	plaintext := []byte("private-key-material")
	associatedData := []byte("wallet-public-key")

	first, err := service.Encrypt(context.Background(), plaintext, associatedData)
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.Encrypt(context.Background(), plaintext, associatedData)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(first, plaintext) || bytes.Equal(first, second) {
		t.Fatal("encryption did not produce randomized ciphertext")
	}
	decrypted, err := service.Decrypt(context.Background(), first, associatedData)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decrypted, plaintext) {
		t.Fatalf("decrypted data = %x, want %x", decrypted, plaintext)
	}

	tampered := slices.Clone(first)
	tampered[len(tampered)-1] ^= 1
	if _, err = service.Decrypt(context.Background(), tampered, associatedData); !errors.Is(
		err,
		ErrDecryption,
	) {
		t.Fatalf("tampered ciphertext error = %v", err)
	}
	if _, err = service.Decrypt(
		context.Background(),
		first,
		[]byte("another wallet"),
	); !errors.Is(
		err,
		ErrDecryption,
	) {
		t.Fatalf("different associated data error = %v", err)
	}
	if _, err = configuredCipherService(t, "wrong key").Decrypt(
		context.Background(),
		first,
		associatedData,
	); !errors.Is(err, ErrDecryption) {
		t.Fatalf("different key error = %v", err)
	}
}

func TestCipherServiceCanSetKeyBeforeAlgorithm(t *testing.T) {
	service := newCipher(t)
	key := sha256.Sum256([]byte("test key"))
	if err := service.SetKey(context.Background(), key[:]); err != nil {
		t.Fatal(err)
	}
	clear(key[:])
	if err := service.SetAlgorithm(context.Background(), AES256GCM); err != nil {
		t.Fatal(err)
	}
	ciphertext, err := service.Encrypt(context.Background(), []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.Decrypt(context.Background(), ciphertext); err != nil {
		t.Fatal(err)
	}
}

func TestCipherServiceValidatesConfiguration(t *testing.T) {
	service := newCipher(t)
	if _, err := service.Encrypt(context.Background(), []byte("payload")); !errors.Is(
		err,
		ErrAlgorithmRequired,
	) {
		t.Fatalf("unconfigured algorithm error = %v", err)
	}
	if err := service.SetAlgorithm(context.Background(), "unknown"); !errors.Is(
		err,
		ErrUnsupportedAlgorithm,
	) {
		t.Fatalf("unsupported algorithm error = %v", err)
	}
	if err := service.SetAlgorithm(context.Background(), AES256GCM); err != nil {
		t.Fatal(err)
	}
	if err := service.SetKey(context.Background(), []byte("short")); !errors.Is(
		err,
		ErrInvalidKeySize,
	) {
		t.Fatalf("invalid key error = %v", err)
	}
	if err := service.SetKey(context.Background(), nil); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("missing key error = %v", err)
	}
	key := sha256.Sum256([]byte("valid key"))
	if err := service.SetKey(context.Background(), key[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Encrypt(
		context.Background(),
		[]byte("payload"),
		[]byte("first"),
		[]byte("second"),
	); !errors.Is(err, ErrAssociatedData) {
		t.Fatalf("multiple associated-data error = %v", err)
	}
}

func configuredCipherService(t *testing.T, keyMaterial string) *CipherService {
	t.Helper()
	service := newCipher(t)
	if err := service.SetAlgorithm(context.Background(), AES256GCM); err != nil {
		t.Fatal(err)
	}
	key := sha256.Sum256([]byte(keyMaterial))
	if err := service.SetKey(context.Background(), key[:]); err != nil {
		t.Fatal(err)
	}
	return service
}

// newCipher builds a cipher as the container does.
func newCipher(t *testing.T) *CipherService {
	t.Helper()
	service, err := NewCipherService(nil)
	if err != nil {
		t.Fatal(err)
	}
	return service
}
