package cipher

import (
	"bytes"
	"errors"
	"sync"
	"testing"
)

// TestServiceHandsOutEveryAlgorithm checks that each accessor returns the
// implementation it is named after, by the key size and the version byte of
// what it produces.
func TestServiceHandsOutEveryAlgorithm(t *testing.T) {
	service := newTestService(t)
	for _, test := range []struct {
		name      string
		algorithm testAlgorithm
		keySize   int
		version   byte
	}{
		{"AES256GCM", service.AES256GCM(), 32, 1},
		{"AES128GCM", service.AES128GCM(), 16, 2},
		{"ChaCha20Poly1305", service.ChaCha20Poly1305(), 32, 3},
		{"XChaCha20Poly1305", service.XChaCha20Poly1305(), 32, 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.algorithm.KeySize(); got != test.keySize {
				t.Fatalf("KeySize = %d, want %d", got, test.keySize)
			}
			sealed, err := test.algorithm.Encrypt(
				t.Context(),
				bytes.Repeat([]byte{7}, test.keySize),
				[]byte("payload"),
			)
			if err != nil {
				t.Fatal(err)
			}
			if sealed[0] != test.version {
				t.Fatalf("version byte = %d, want %d", sealed[0], test.version)
			}
		})
	}
}

// TestServiceServesConcurrentRequestsWithDifferentAlgorithmsAndKeys is the
// reason the service is stateless: no request configures or locks anything
// another request uses. Run it with -race.
func TestServiceServesConcurrentRequestsWithDifferentAlgorithmsAndKeys(t *testing.T) {
	service := newTestService(t)
	var group sync.WaitGroup
	for worker := range 32 {
		group.Go(func() {
			algorithm := []testAlgorithm{
				service.AES256GCM(),
				service.AES128GCM(),
				service.ChaCha20Poly1305(),
				service.XChaCha20Poly1305(),
			}[worker%4]
			key := bytes.Repeat([]byte{byte(worker + 1)}, algorithm.KeySize())
			plaintext := []byte{byte(worker), 1, 2, 3}
			for range 50 {
				sealed, err := algorithm.Encrypt(t.Context(), key, plaintext, []byte("ad"))
				if err != nil {
					t.Error(err)
					return
				}
				opened, err := algorithm.Decrypt(t.Context(), key, sealed, []byte("ad"))
				if err != nil || !bytes.Equal(opened, plaintext) {
					t.Errorf("worker %d: decrypt = %x, %v", worker, opened, err)
					return
				}
			}
		})
	}
	group.Wait()
}

func TestServiceRejectsCiphertextOfAnotherAlgorithm(t *testing.T) {
	service := newTestService(t)
	key := bytes.Repeat([]byte{9}, 32)
	sealed, err := service.ChaCha20Poly1305().Encrypt(t.Context(), key, []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	for _, other := range []struct {
		name      string
		algorithm testAlgorithm
	}{
		{"AES256GCM", service.AES256GCM()},
		{"XChaCha20Poly1305", service.XChaCha20Poly1305()},
	} {
		if _, err = other.algorithm.Decrypt(t.Context(), key, sealed); !errors.Is(err, ErrInvalidCiphertext) {
			t.Fatalf("%s opened a ChaCha20-Poly1305 ciphertext: %v", other.name, err)
		}
	}
}
