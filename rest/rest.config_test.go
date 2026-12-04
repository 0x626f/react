package rest

import (
	"errors"
	"slices"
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
		{"read buffer size", &Config{ReadBufferSize: -1}, "readBufferSize"},
		{"write buffer size", &Config{WriteBufferSize: -1}, "writeBufferSize"},
		{"concurrency", &Config{Concurrency: -1}, "concurrency"},
		{"trusted proxies without trust", &Config{TrustedProxies: []string{"10.0.0.1"}}, "trustedProxies"},
		{"proxy header without trust", &Config{ProxyHeader: "X-Forwarded-For"}, "proxyHeader"},
		{"invalid proxy address", &Config{TrustProxy: true, TrustedProxies: []string{"10.0.0.300"}}, "trustedProxies"},
		{"invalid proxy range", &Config{TrustProxy: true, TrustedProxies: []string{"10.0.0.0/33"}}, "trustedProxies"},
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

func TestConfigConnectionTimeoutsDefaultAndDisable(t *testing.T) {
	cases := []struct {
		name              string
		config            *Config
		read, write, idle time.Duration
	}{
		{"zero takes the defaults and no write timeout", &Config{}, DefaultReadTimeout, 0, DefaultIdleTimeout},
		{"set", &Config{ReadTimeout: react.Duration(time.Second), WriteTimeout: react.Duration(2 * time.Second), IdleTimeout: react.Duration(3 * time.Second)}, time.Second, 2 * time.Second, 3 * time.Second},
		{"negative disables", &Config{ReadTimeout: -1, WriteTimeout: -1, IdleTimeout: -1}, 0, 0, 0},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if err := test.config.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
			fiber := test.config.fiber(nil)
			if fiber.ReadTimeout != test.read || fiber.WriteTimeout != test.write || fiber.IdleTimeout != test.idle {
				t.Fatalf("fiber timeouts = %v %v %v, want %v %v %v", fiber.ReadTimeout, fiber.WriteTimeout, fiber.IdleTimeout, test.read, test.write, test.idle)
			}
		})
	}
}

func TestConfigPassesTheProxyAndBufferSettingsToFiber(t *testing.T) {
	proxies := []string{"10.0.0.0/8", "127.0.0.1"}
	config := &Config{
		ReadBufferSize:  16384,
		WriteBufferSize: 4096,
		Concurrency:     100,
		TrustProxy:      true,
		TrustedProxies:  proxies,
		ProxyHeader:     "X-Forwarded-For",
	}
	if err := config.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
	fiber := config.fiber(nil)
	if fiber.ReadBufferSize != 16384 || fiber.WriteBufferSize != 4096 || fiber.Concurrency != 100 {
		t.Fatalf("buffers and concurrency = %d %d %d, want 16384 4096 100", fiber.ReadBufferSize, fiber.WriteBufferSize, fiber.Concurrency)
	}
	if !fiber.TrustProxy || fiber.ProxyHeader != "X-Forwarded-For" || !slices.Equal(fiber.TrustProxyConfig.Proxies, proxies) {
		t.Fatalf("proxy settings = %v %q %v, want true X-Forwarded-For %v", fiber.TrustProxy, fiber.ProxyHeader, fiber.TrustProxyConfig.Proxies, proxies)
	}
	proxies[0] = "192.168.0.0/16"
	if fiber.TrustProxyConfig.Proxies[0] != "10.0.0.0/8" {
		t.Fatal("fiber's proxies alias the config's")
	}
}
