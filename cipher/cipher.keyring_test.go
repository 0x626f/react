package cipher

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"testing"
)

// TestKeyringOpensKeyedGoldenCiphertexts pins the keyed wire format and its
// authenticated header, and checks that a keyring still opens the unkeyed
// format under its Unkeyed key.
func TestKeyringOpensKeyedGoldenCiphertexts(t *testing.T) {
	for _, test := range testAEADGoldens {
		t.Run(test.name, func(t *testing.T) {
			keyring, err := test.keyring(KeyringOptions{
				Keys:    map[uint32][]byte{7: testGoldenKey(test.algorithm.KeySize())},
				Primary: 7,
				Unkeyed: 7,
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, golden := range []string{test.keyed, test.unkeyed} {
				sealed, err := hex.DecodeString(golden)
				if err != nil {
					t.Fatal(err)
				}
				plaintext, err := keyring.Decrypt(t.Context(), sealed, []byte("aad"))
				if err != nil {
					t.Fatalf("%s: %v", golden[:2], err)
				}
				if string(plaintext) != "wallet-secret" {
					t.Fatalf("%s: plaintext = %q, want wallet-secret", golden[:2], plaintext)
				}
			}
		})
	}
}

// TestKeyringWritesTheKeyedFormat pins the bytes Encrypt writes: the header,
// the nonce it chose and the standard library's seal under that nonce with
// the header before the caller's associated data.
func TestKeyringWritesTheKeyedFormat(t *testing.T) {
	key := testGoldenKey(32)
	keyring, err := XChaCha20Poly1305{}.Keyring(KeyringOptions{
		Keys:    map[uint32][]byte{0x01020304: key},
		Primary: 0x01020304,
	})
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := keyring.Encrypt(t.Context(), []byte("wallet-secret"), []byte("aad"))
	if err != nil {
		t.Fatal(err)
	}
	aead, err := xChaCha20Poly1305Spec.new(key)
	if err != nil {
		t.Fatal(err)
	}
	header := []byte{0x84, 0x01, 0x02, 0x03, 0x04}
	nonce := sealed[len(header) : len(header)+aead.NonceSize()]
	want := slices.Concat(
		header,
		nonce,
		aead.Seal(nil, nonce, []byte("wallet-secret"), slices.Concat(header, []byte("aad"))),
	)
	if !bytes.Equal(sealed, want) {
		t.Fatalf("ciphertext = %x, want %x", sealed, want)
	}
}

func TestKeyringRotatesKeysWithoutReencryptingAtOnce(t *testing.T) {
	ctx := t.Context()
	oldKey := bytes.Repeat([]byte{1}, 32)
	newKey := bytes.Repeat([]byte{2}, 32)
	data := []byte("wallet-id")

	legacy, err := AES256GCM{}.Encrypt(ctx, oldKey, []byte("legacy"), data)
	if err != nil {
		t.Fatal(err)
	}
	adopted, err := AES256GCM{}.Keyring(KeyringOptions{
		Keys:    map[uint32][]byte{1: oldKey},
		Primary: 1,
		Unkeyed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	underOld, err := adopted.Encrypt(ctx, []byte("first"), data)
	if err != nil {
		t.Fatal(err)
	}

	rotated, err := AES256GCM{}.Keyring(KeyringOptions{
		Keys:    map[uint32][]byte{1: oldKey, 2: newKey},
		Primary: 2,
		Unkeyed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	underNew, err := rotated.Encrypt(ctx, []byte("second"), data)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		ciphertext []byte
		want       string
		rotate     bool
	}{
		{legacy, "legacy", true},
		{underOld, "first", true},
		{underNew, "second", false},
	} {
		plaintext, err := rotated.Decrypt(ctx, test.ciphertext, data)
		if err != nil || string(plaintext) != test.want {
			t.Fatalf("Decrypt = %q, %v, want %q", plaintext, err, test.want)
		}
		if got := rotated.NeedsRotation(test.ciphertext); got != test.rotate {
			t.Fatalf("NeedsRotation(%q) = %t, want %t", test.want, got, test.rotate)
		}
	}

	retired, err := AES256GCM{}.Keyring(KeyringOptions{
		Keys:    map[uint32][]byte{2: newKey},
		Primary: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = retired.Decrypt(ctx, underOld, data); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("retired key error = %v, want ErrUnknownKey", err)
	}
	if _, err = retired.Decrypt(ctx, legacy, data); !errors.Is(err, ErrInvalidCiphertext) {
		t.Fatalf("unkeyed without an Unkeyed key error = %v, want ErrInvalidCiphertext", err)
	}
	if _, err = retired.Decrypt(ctx, underNew, data); err != nil {
		t.Fatal(err)
	}
}

func TestKeyringAuthenticatesTheHeader(t *testing.T) {
	ctx := t.Context()
	firstKey := bytes.Repeat([]byte{1}, 32)
	keyring, err := ChaCha20Poly1305{}.Keyring(KeyringOptions{
		Keys:    map[uint32][]byte{1: firstKey, 2: firstKey},
		Primary: 1,
		Unkeyed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("wallet-id")
	sealed, err := keyring.Encrypt(ctx, []byte("secret"), data)
	if err != nil {
		t.Fatal(err)
	}

	// The same key under another ID must not open it: the ID is authenticated.
	swapped := slices.Clone(sealed)
	swapped[4] = 2
	// Stripping the key ID must not turn it into an unkeyed ciphertext.
	stripped := slices.Concat([]byte{chaCha20Poly1305Spec.version}, sealed[keyedHeaderSize:])
	tampered := slices.Clone(sealed)
	tampered[len(tampered)-1] ^= 1
	for _, test := range []struct {
		name       string
		ciphertext []byte
		data       []byte
	}{
		{"swapped key ID", swapped, data},
		{"stripped header", stripped, data},
		{"tampered payload", tampered, data},
		{"different associated data", sealed, []byte("other")},
		{"missing associated data", sealed, nil},
	} {
		if _, err = keyring.Decrypt(ctx, test.ciphertext, test.data); !errors.Is(err, ErrDecryption) {
			t.Fatalf("%s: error = %v, want ErrDecryption", test.name, err)
		}
	}

	other, err := AES256GCM{}.Keyring(KeyringOptions{Keys: map[uint32][]byte{1: firstKey}, Primary: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name       string
		ciphertext []byte
	}{
		{"empty", nil},
		{"truncated header", sealed[:3]},
		{"truncated payload", sealed[:keyedHeaderSize+5]},
	} {
		if _, err = keyring.Decrypt(ctx, test.ciphertext, data); !errors.Is(err, ErrInvalidCiphertext) {
			t.Fatalf("%s: error = %v, want ErrInvalidCiphertext", test.name, err)
		}
	}
	if _, err = other.Decrypt(ctx, sealed, data); !errors.Is(err, ErrInvalidCiphertext) {
		t.Fatalf("another algorithm's ciphertext error = %v, want ErrInvalidCiphertext", err)
	}
	if !other.NeedsRotation(sealed) {
		t.Fatal("another algorithm's ciphertext must need rotation")
	}
	var unkeyed AES256GCM
	if _, err = unkeyed.Decrypt(ctx, firstKey, sealed, data); !errors.Is(err, ErrInvalidCiphertext) {
		t.Fatalf("unkeyed Decrypt of a keyed ciphertext error = %v, want ErrInvalidCiphertext", err)
	}
}

func TestKeyringValidatesOptions(t *testing.T) {
	var algorithm AES256GCM
	key := bytes.Repeat([]byte{1}, 32)
	tests := map[string]KeyringOptions{
		"no keys":         {Primary: 1},
		"zero key ID":     {Keys: map[uint32][]byte{0: key, 1: key}, Primary: 1},
		"short key":       {Keys: map[uint32][]byte{1: key[:16]}, Primary: 1},
		"empty key":       {Keys: map[uint32][]byte{1: nil}, Primary: 1},
		"missing primary": {Keys: map[uint32][]byte{1: key}, Primary: 2},
		"zero primary":    {Keys: map[uint32][]byte{1: key}},
		"missing unkeyed": {Keys: map[uint32][]byte{1: key}, Primary: 1, Unkeyed: 2},
	}
	for _, name := range slices.Sorted(maps.Keys(tests)) {
		options := tests[name]
		t.Run(name, func(t *testing.T) {
			if _, err := algorithm.Keyring(options); !errors.Is(err, ErrInvalidKeyringOptions) {
				t.Fatalf("error = %v, want ErrInvalidKeyringOptions", err)
			}
		})
	}
	if _, err := algorithm.Keyring(tests["short key"]); !errors.Is(err, ErrInvalidKeySize) {
		t.Fatalf("short key error = %v, want ErrInvalidKeySize", err)
	}
}

func TestKeyringKeepsNoReferenceToTheKeys(t *testing.T) {
	key := bytes.Repeat([]byte{1}, 32)
	keyring, err := XChaCha20Poly1305{}.Keyring(KeyringOptions{Keys: map[uint32][]byte{1: key}, Primary: 1})
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := keyring.Encrypt(t.Context(), []byte("secret"))
	if err != nil {
		t.Fatal(err)
	}
	clear(key)
	if _, err = keyring.Decrypt(t.Context(), sealed); err != nil {
		t.Fatalf("Decrypt after the caller cleared its key: %v", err)
	}
}

func TestKeyringValidatesAssociatedDataAndContext(t *testing.T) {
	keyring, err := AES128GCM{}.Keyring(KeyringOptions{
		Keys:    map[uint32][]byte{1: bytes.Repeat([]byte{1}, 16)},
		Primary: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = keyring.Encrypt(t.Context(), []byte("p"), []byte("a"), []byte("b")); !errors.Is(
		err,
		ErrAssociatedData,
	) {
		t.Fatalf("multiple associated-data error = %v", err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = keyring.Encrypt(cancelled, []byte("p")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Encrypt error = %v", err)
	}
	if _, err = keyring.Decrypt(cancelled, []byte("c")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Decrypt error = %v", err)
	}
}

func TestKeyringRefusesAnUnbuiltKeyring(t *testing.T) {
	for _, test := range []struct {
		name    string
		keyring *Keyring
	}{
		{"zero value", &Keyring{}},
		{"nil", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := test.keyring.Encrypt(t.Context(), []byte("p")); !errors.Is(
				err,
				ErrInvalidKeyringOptions,
			) {
				t.Fatalf("Encrypt error = %v, want ErrInvalidKeyringOptions", err)
			}
			if _, err := test.keyring.Decrypt(t.Context(), []byte("c")); !errors.Is(
				err,
				ErrInvalidKeyringOptions,
			) {
				t.Fatalf("Decrypt error = %v, want ErrInvalidKeyringOptions", err)
			}
			if test.keyring.NeedsRotation([]byte("c")) {
				t.Fatal("NeedsRotation = true, want false")
			}
		})
	}
}
