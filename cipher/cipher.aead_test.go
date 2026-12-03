package cipher

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"testing"
)

// TestAES256GCMOpensVersion1Ciphertext pins the wire format: version byte,
// nonce, then the AES-256-GCM sealed payload. The vector was produced with the
// standard library alone, independently of this package.
func TestAES256GCMOpensVersion1Ciphertext(t *testing.T) {
	sealed, err := hex.DecodeString(
		"01a0a1a2a3a4a5a6a7a8a9aaab9179104120bf2fcc0706f5b67330d75216e6109c96d21b58a858736e47",
	)
	if err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 32)
	for index := range key {
		key[index] = byte(index)
	}
	plaintext, err := AES256GCM{}.Decrypt(t.Context(), key, sealed, []byte("aad"))
	if err != nil {
		t.Fatal(err)
	}
	if string(plaintext) != "wallet-secret" {
		t.Fatalf("plaintext = %q, want wallet-secret", plaintext)
	}
}

func TestAEADAlgorithmsSealAndOpenWithAuthentication(t *testing.T) {
	for _, test := range []struct {
		name      string
		algorithm testAlgorithm
	}{
		{"AES256GCM", AES256GCM{}},
		{"AES128GCM", AES128GCM{}},
		{"ChaCha20Poly1305", ChaCha20Poly1305{}},
		{"XChaCha20Poly1305", XChaCha20Poly1305{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			key := bytes.Repeat([]byte{7}, test.algorithm.KeySize())
			plaintext := []byte("private-key-material")
			associatedData := []byte("wallet-public-key")

			first, err := test.algorithm.Encrypt(ctx, key, plaintext, associatedData)
			if err != nil {
				t.Fatal(err)
			}
			second, err := test.algorithm.Encrypt(ctx, key, plaintext, associatedData)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Equal(first, plaintext) || bytes.Equal(first, second) {
				t.Fatal("encryption did not produce randomized ciphertext")
			}
			opened, err := test.algorithm.Decrypt(ctx, key, first, associatedData)
			if err != nil || !bytes.Equal(opened, plaintext) {
				t.Fatalf("decrypt = %q, %v, want %q", opened, err, plaintext)
			}

			tampered := slices.Clone(first)
			tampered[len(tampered)-1] ^= 1
			otherKey := bytes.Repeat([]byte{8}, len(key))
			for _, failure := range []struct {
				name       string
				key        []byte
				ciphertext []byte
				data       []byte
			}{
				{"tampered ciphertext", key, tampered, associatedData},
				{"different associated data", key, first, []byte("another wallet")},
				{"missing associated data", key, first, nil},
				{"different key", otherKey, first, associatedData},
			} {
				if _, err = test.algorithm.Decrypt(
					ctx,
					failure.key,
					failure.ciphertext,
					failure.data,
				); !errors.Is(err, ErrDecryption) {
					t.Fatalf("%s: error = %v, want ErrDecryption", failure.name, err)
				}
			}
			if _, err = test.algorithm.Decrypt(ctx, key, first[:5], associatedData); !errors.Is(
				err,
				ErrInvalidCiphertext,
			) {
				t.Fatalf("truncated ciphertext error = %v", err)
			}
		})
	}
}

func TestAEADAlgorithmsValidateKeysAssociatedDataAndContext(t *testing.T) {
	for _, test := range []struct {
		name      string
		algorithm testAlgorithm
	}{
		{"AES256GCM", AES256GCM{}},
		{"AES128GCM", AES128GCM{}},
		{"ChaCha20Poly1305", ChaCha20Poly1305{}},
		{"XChaCha20Poly1305", XChaCha20Poly1305{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			size := test.algorithm.KeySize()
			if _, err := test.algorithm.Encrypt(ctx, nil, []byte("p")); !errors.Is(err, ErrKeyRequired) {
				t.Fatalf("empty key error = %v", err)
			}
			for _, key := range [][]byte{
				bytes.Repeat([]byte{1}, size-1),
				bytes.Repeat([]byte{1}, size+1),
			} {
				if _, err := test.algorithm.Encrypt(ctx, key, []byte("p")); !errors.Is(err, ErrInvalidKeySize) {
					t.Fatalf("%d-byte key error = %v", len(key), err)
				}
				if _, err := test.algorithm.Decrypt(ctx, key, []byte("c")); !errors.Is(err, ErrInvalidKeySize) {
					t.Fatalf("%d-byte key decrypt error = %v", len(key), err)
				}
			}
			key := bytes.Repeat([]byte{1}, size)
			if _, err := test.algorithm.Encrypt(
				ctx,
				key,
				[]byte("p"),
				[]byte("first"),
				[]byte("second"),
			); !errors.Is(err, ErrAssociatedData) {
				t.Fatalf("multiple associated-data error = %v", err)
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := test.algorithm.Encrypt(cancelled, key, []byte("p")); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled context error = %v", err)
			}
			//nolint:staticcheck // the nil context is the case under test
			if _, err := test.algorithm.Encrypt(nil, key, []byte("p")); err != nil {
				t.Fatalf("nil context error = %v", err)
			}
		})
	}
}

// TestChaCha20Poly1305MatchesRFC8439 checks the sealed bytes against RFC 8439
// section 2.8.2.
func TestChaCha20Poly1305MatchesRFC8439(t *testing.T) {
	key := make([]byte, 32)
	for index := range key {
		key[index] = byte(0x80 + index)
	}
	nonce, _ := hex.DecodeString("070000004041424344454647")
	aad, _ := hex.DecodeString("50515253c0c1c2c3c4c5c6c7")
	plaintext := []byte(
		"Ladies and Gentlemen of the class of '99: If I could offer you " +
			"only one tip for the future, sunscreen would be it.",
	)
	aead, err := chaCha20Poly1305Spec.aead(key)
	if err != nil {
		t.Fatal(err)
	}
	sealed := aead.Seal(nil, nonce, plaintext, aad)
	const wantStart = "d31a8d34648e60db7b86afbc53ef7ec2"
	const wantTag = "1ae10b594f09e26a7e902ecbd0600691"
	if got := hex.EncodeToString(sealed[:16]); got != wantStart {
		t.Fatalf("ciphertext start = %s, want %s", got, wantStart)
	}
	if got := hex.EncodeToString(sealed[len(sealed)-16:]); got != wantTag {
		t.Fatalf("tag = %s, want %s", got, wantTag)
	}
}
