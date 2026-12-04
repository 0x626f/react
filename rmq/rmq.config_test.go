package rmq

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/0x626f/react"
	"github.com/rabbitmq/amqp091-go"
)

// certificates writes a CA and a client certificate signed by it to a
// temporary directory and returns the paths of the CA, the client
// certificate and its key.
func certificates(t *testing.T) (string, string, string) {
	t.Helper()
	directory := t.TempDir()
	write := func(name, kind string, content []byte) string {
		t.Helper()
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: content}), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	authorityKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	authority := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test authority"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	authorityDER, err := x509.CreateCertificate(rand.Reader, authority, authority, &authorityKey.PublicKey, authorityKey)
	if err != nil {
		t.Fatal(err)
	}
	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	client := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "orders"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, client, authority, &clientKey.PublicKey, authorityKey)
	if err != nil {
		t.Fatal(err)
	}
	clientKeyDER, err := x509.MarshalPKCS8PrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	return write("ca.pem", "CERTIFICATE", authorityDER), write("client.pem", "CERTIFICATE", clientDER), write("client.key", "PRIVATE KEY", clientKeyDER)
}

func TestSettingsCarryMutualTLSExternalAuthAndTheConnectionName(t *testing.T) {
	authority, certificate, key := certificates(t)
	config := &ModuleConfig{Host: "broker", Port: 5671, TLS: true, CAFile: authority, CertFile: certificate, KeyFile: key, ExternalAuth: true}
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	uri, err := config.URI()
	if err != nil {
		t.Fatal(err)
	}
	settings, err := config.settings(uri, "orders/consumer")
	if err != nil {
		t.Fatal(err)
	}
	secure := settings.TLSClientConfig
	if secure == nil || secure.MinVersion != tls.VersionTLS12 || secure.ServerName != "broker" || secure.RootCAs == nil || len(secure.Certificates) != 1 {
		t.Fatalf("tls config %+v, want TLS 1.2, server broker, the CA and one client certificate", secure)
	}
	if len(settings.SASL) != 1 || settings.SASL[0].Mechanism() != "EXTERNAL" {
		t.Fatalf("SASL %v, want EXTERNAL", settings.SASL)
	}
	if name := settings.Properties["connection_name"]; name != "orders/consumer" {
		t.Fatalf("connection_name = %v, want orders/consumer", name)
	}
}

func TestSettingsWithoutTLSFilesKeepTheSystemRootsAndPlainAuth(t *testing.T) {
	config := &ModuleConfig{URL: "amqps://app:secret@broker:5671/"}
	settings, err := config.settings(config.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	if settings.TLSClientConfig == nil || settings.TLSClientConfig.RootCAs != nil || len(settings.TLSClientConfig.Certificates) != 0 || settings.SASL != nil {
		t.Fatalf("settings %+v, want TLS with system roots and the URL's credentials", settings)
	}
	if _, named := settings.Properties["connection_name"]; named {
		t.Fatal("an unnamed connection carries a connection_name")
	}
	plain, err := (&ModuleConfig{Host: "broker", Port: 5672}).settings("amqp://broker:5672/", "")
	if err != nil || plain.TLSClientConfig != nil {
		t.Fatalf("an amqp connection: tls %v, %v", plain.TLSClientConfig, err)
	}
}

func TestSettingsRejectUnreadableCertificateFiles(t *testing.T) {
	authority, certificate, key := certificates(t)
	garbage := filepath.Join(t.TempDir(), "garbage.pem")
	if err := os.WriteFile(garbage, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		config *ModuleConfig
		field  string
	}{
		"missing authority":   {&ModuleConfig{CAFile: filepath.Join(t.TempDir(), "absent.pem")}, "caFile"},
		"authority not PEM":   {&ModuleConfig{CAFile: garbage}, "caFile"},
		"mismatched key file": {&ModuleConfig{CAFile: authority, CertFile: certificate, KeyFile: garbage}, "certFile"},
		"key as certificate":  {&ModuleConfig{CertFile: key, KeyFile: key}, "certFile"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := test.config.settings("amqps://broker:5671/", "")
			invalid, ok := errors.AsType[*react.FieldError](err)
			if !errors.Is(err, ErrConfig) || !ok || invalid.Field != test.field {
				t.Fatalf("settings() = %v, want ErrConfig on %s", err, test.field)
			}
			if !permanent(err) {
				t.Fatal("a certificate error would be retried")
			}
		})
	}
}

func TestPermanentDialErrorsAreNotRetried(t *testing.T) {
	for _, err := range []error{amqp091.ErrCredentials, amqp091.ErrSASL, amqp091.ErrVhost, ErrConfig} {
		if !permanent(err) {
			t.Errorf("%v is retried", err)
		}
	}
	if permanent(errors.New("connection refused")) {
		t.Error("an unreachable broker is not retried")
	}
}
