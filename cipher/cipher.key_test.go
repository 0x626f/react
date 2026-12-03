package cipher

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"testing"
)

func TestKeyParsingAcceptsPEMAndDER(t *testing.T) {
	algorithm := newTestService(t).ECDSAP256SHA256()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	privateDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	publicDER, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	privatePEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateDER})
	publicPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER})

	message := []byte("message")
	for _, encoding := range []struct {
		name    string
		private []byte
	}{{"pem", privatePEM}, {"der", privateDER}} {
		t.Run(encoding.name, func(t *testing.T) {
			parsed, err := algorithm.ParsePrivateKey(encoding.private)
			if err != nil {
				t.Fatal(err)
			}
			signature, err := algorithm.Sign(parsed, message)
			if err != nil {
				t.Fatal(err)
			}
			for _, public := range [][]byte{publicPEM, publicDER} {
				parsedPublic, err := algorithm.ParsePublicKey(public)
				if err != nil {
					t.Fatal(err)
				}
				if err = algorithm.Verify(parsedPublic, message, signature); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestKeyParsingRejectsInvalidInput(t *testing.T) {
	service := newTestService(t)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	privateDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	publicDER, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.ECDSAP256SHA256().ParsePrivateKey([]byte("garbage")); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("garbage private key error = %v", err)
	}
	if _, err = service.ECDSAP256SHA256().ParsePublicKey(nil); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("empty public key error = %v", err)
	}
	if _, err = service.Ed25519().ParsePrivateKey(privateDER); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("wrong algorithm private key error = %v", err)
	}
	if _, err = service.RSAPSSSHA256().ParsePublicKey(publicDER); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("wrong algorithm public key error = %v", err)
	}
}
