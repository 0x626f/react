package cipher

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/hex"
	"errors"
	"slices"
	"sync"
	"testing"
)

var generateTestRSAKey = sync.OnceValues(func() (*rsa.PrivateKey, error) {
	return rsa.GenerateKey(rand.Reader, 2048)
})

// testRSAKey returns one 2048-bit key shared by every test, because generating
// it is the slowest step of the suite.
func testRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := generateTestRSAKey()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func newTestEd25519Key(t *testing.T) crypto.Signer {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func newTestECDSAKey(curve elliptic.Curve) func(*testing.T) crypto.Signer {
	return func(t *testing.T) crypto.Signer {
		t.Helper()
		key, err := ecdsa.GenerateKey(curve, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
}

func sharedTestRSAKey(t *testing.T) crypto.Signer {
	t.Helper()
	return testRSAKey(t)
}

func TestSignaturesRoundTripEveryAlgorithm(t *testing.T) {
	service := newTestService(t)
	for _, test := range []struct {
		name      string
		algorithm testSignature
		newKey    func(*testing.T) crypto.Signer
		// distinctKeys is false for RSA, whose tests share one generated key.
		distinctKeys bool
	}{
		{"Ed25519", service.Ed25519(), newTestEd25519Key, true},
		{"ECDSAP256SHA256", service.ECDSAP256SHA256(), newTestECDSAKey(elliptic.P256()), true},
		{"ECDSAP384SHA384", service.ECDSAP384SHA384(), newTestECDSAKey(elliptic.P384()), true},
		{"RSAPSSSHA256", service.RSAPSSSHA256(), sharedTestRSAKey, false},
		{"RSAPKCS1v15SHA256", service.RSAPKCS1v15SHA256(), sharedTestRSAKey, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			key := test.newKey(t)
			message := []byte("transfer 10 to wallet")
			signature, err := test.algorithm.Sign(key, message)
			if err != nil {
				t.Fatal(err)
			}
			if err = test.algorithm.Verify(key.Public(), message, signature); err != nil {
				t.Fatal(err)
			}

			tampered := slices.Clone(signature)
			tampered[len(tampered)/2] ^= 1
			for _, candidate := range []struct {
				name               string
				message, signature []byte
			}{
				{"message", []byte("transfer 99 to wallet"), signature},
				{"signature", message, tampered},
				{"truncated", message, signature[:len(signature)-1]},
				{"trailing", message, append(slices.Clone(signature), 0)},
				{"empty", message, nil},
			} {
				if err = test.algorithm.Verify(key.Public(), candidate.message, candidate.signature); !errors.Is(
					err,
					ErrInvalidSignature,
				) {
					t.Fatalf("%s: error = %v, want ErrInvalidSignature", candidate.name, err)
				}
			}
			if test.distinctKeys {
				other := test.newKey(t)
				if err = test.algorithm.Verify(other.Public(), message, signature); !errors.Is(err, ErrInvalidSignature) {
					t.Fatalf("another key's verify error = %v", err)
				}
			}
		})
	}
}

// TestSignaturesServeConcurrentRequestsWithDifferentKeys shows the algorithm
// values share nothing: every goroutine signs and verifies under its own key.
// Run it with -race.
func TestSignaturesServeConcurrentRequestsWithDifferentKeys(t *testing.T) {
	algorithm := newTestService(t).Ed25519()
	var group sync.WaitGroup
	for worker := range 16 {
		group.Go(func() {
			key := newTestEd25519Key(t)
			message := []byte{byte(worker)}
			for range 20 {
				signature, err := algorithm.Sign(key, message)
				if err != nil {
					t.Error(err)
					return
				}
				if err = algorithm.Verify(key.Public(), message, signature); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	group.Wait()
}

// TestEd25519MatchesRFC8032 checks the first test vector of RFC 8032
// section 7.1 (empty message).
func TestEd25519MatchesRFC8032(t *testing.T) {
	seed, _ := hex.DecodeString("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")
	want := "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155" +
		"5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
	signature, err := newTestService(t).Ed25519().Sign(ed25519.NewKeyFromSeed(seed), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(signature); got != want {
		t.Fatalf("signature = %s, want %s", got, want)
	}
}

func TestRSAPKCS1v15SignaturesAreDeterministic(t *testing.T) {
	algorithm := newTestService(t).RSAPKCS1v15SHA256()
	first, err := algorithm.Sign(testRSAKey(t), []byte("message"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := algorithm.Sign(testRSAKey(t), []byte("message"))
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(first) != hex.EncodeToString(second) {
		t.Fatal("PKCS#1 v1.5 signatures of one message differ")
	}
}

func TestSignaturesRejectInvalidKeys(t *testing.T) {
	service := newTestService(t)
	weak, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatal(err)
	}
	p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edKey := newTestEd25519Key(t)
	for _, test := range []struct {
		name      string
		algorithm testSignature
		key       crypto.Signer
	}{
		{"weak rsa", service.RSAPSSSHA256(), weak},
		{"wrong curve", service.ECDSAP256SHA256(), p384},
		{"wrong type", service.RSAPKCS1v15SHA256(), edKey},
		{"ed25519 with rsa", service.Ed25519(), testRSAKey(t)},
		{"nil key", service.Ed25519(), nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := test.algorithm.Sign(test.key, []byte("message")); !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("Sign error = %v, want ErrInvalidKey", err)
			}
			if test.key == nil {
				return
			}
			if err := test.algorithm.Verify(test.key.Public(), []byte("message"), []byte("signature")); !errors.Is(
				err,
				ErrInvalidKey,
			) {
				t.Fatalf("Verify error = %v, want ErrInvalidKey", err)
			}
		})
	}
	for _, test := range []struct {
		name      string
		algorithm testSignature
		key       crypto.PublicKey
	}{
		{"nil ed25519 key", service.Ed25519(), nil},
		{"rsa key without modulus", service.RSAPSSSHA256(), &rsa.PublicKey{}},
		{"ecdsa key without point", service.ECDSAP256SHA256(), &ecdsa.PublicKey{Curve: elliptic.P256()}},
	} {
		if err = test.algorithm.Verify(test.key, []byte("message"), []byte("signature")); !errors.Is(
			err,
			ErrInvalidKey,
		) {
			t.Fatalf("%s: error = %v, want ErrInvalidKey", test.name, err)
		}
	}
}
