package rest

import (
	"errors"
	"testing"
	"time"

	"github.com/0x626f/react"
)

func TestConfigValidateNamesTheInvalidField(t *testing.T) {
	cases := []struct {
		name   string
		config *Config
		field  string
	}{
		{"nil", nil, "rest"},
		{"body limit", &Config{BodyLimit: -1}, "bodyLimit"},
		{"read timeout", &Config{ReadTimeout: -1}, "readTimeout"},
		{"write timeout", &Config{WriteTimeout: -1}, "writeTimeout"},
		{"idle timeout", &Config{IdleTimeout: -1}, "idleTimeout"},
		{"shutdown timeout", &Config{ShutdownTimeout: -1}, "shutdownTimeout"},
		{"abort timeout", &Config{AbortTimeout: -1}, "abortTimeout"},
		{"request timeout", &Config{RequestTimeout: -1}, "requestTimeout"},
		{"certificate without key", &Config{CertFile: "server.pem"}, "certFile"},
		{"key without certificate", &Config{KeyFile: "server.key"}, "certFile"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := test.config.Validate()
			fieldError, ok := errors.AsType[*react.FieldError](err)
			if !ok || !errors.Is(err, ErrConfig) || fieldError.Field != test.field {
				t.Fatalf("Validate() = %v, want an ErrConfig FieldError for %s", err, test.field)
			}
		})
	}
	if err := (&Config{}).Validate(); err != nil {
		t.Fatalf("zero config: Validate() = %v, want nil", err)
	}
}

func TestConfigDefaults(t *testing.T) {
	config := &Config{Host: "localhost", Port: 8080}
	if config.Address() != "localhost:8080" {
		t.Fatalf("Address() = %q, want localhost:8080", config.Address())
	}
	if config.Shutdown() != DefaultShutdownTimeout {
		t.Fatalf("Shutdown() = %v, want %v", config.Shutdown(), DefaultShutdownTimeout)
	}
	if config.Abort() != DefaultAbortTimeout {
		t.Fatalf("Abort() = %v, want %v", config.Abort(), DefaultAbortTimeout)
	}
	config.AbortTimeout = react.Duration(2 * time.Second)
	if config.Abort() != 2*time.Second {
		t.Fatalf("Abort() = %v, want 2s", config.Abort())
	}
	config.ShutdownTimeout = react.Duration(time.Second)
	if config.Shutdown() != time.Second {
		t.Fatalf("Shutdown() = %v, want 1s", config.Shutdown())
	}
}
