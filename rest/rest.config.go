package rest

import (
	"crypto/tls"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// DefaultReadTimeout bounds the reading of a request, headers and body, when
// Config.ReadTimeout is zero.
const DefaultReadTimeout = 30 * time.Second

// DefaultIdleTimeout bounds the wait for the next request on a keep-alive
// connection when Config.IdleTimeout is zero.
const DefaultIdleTimeout = 120 * time.Second

// DefaultShutdownTimeout bounds the drain of open requests when
// Config.ShutdownTimeout is zero.
const DefaultShutdownTimeout = 10 * time.Second

// DefaultAbortTimeout bounds the wait for requests whose context a stop ended,
// when Config.AbortTimeout is zero.
const DefaultAbortTimeout = 5 * time.Second

// ProvideConfig provides config under ConfigToken, exported.
func ProvideConfig(config *Config) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}

// Config is the HTTP listener and its limits. The connection timeouts left at
// zero take this package's defaults; the other limits left at zero keep
// fiber's.
type Config struct {
	// Host is the address to bind; empty binds every interface.
	Host string `env:"REST_HOST" json:"host,omitempty" yaml:"host,omitempty" toml:"host,omitempty"`
	// Port is the TCP port; 0 lets the system choose one (Server.Address).
	Port uint16 `env:"REST_PORT" json:"port,omitempty" yaml:"port,omitempty" toml:"port,omitempty"`
	// BodyLimit is the largest request body in bytes; 0 keeps fiber's 4 MiB.
	BodyLimit int `env:"REST_BODY_LIMIT" json:"bodyLimit,omitempty" yaml:"bodyLimit,omitempty" toml:"bodyLimit,omitempty"`
	// ReadTimeout bounds the reading of a request, from its first byte to the
	// end of its body, so that a client that sends part of a request (a
	// slowloris) is disconnected; DefaultReadTimeout when zero, none when
	// negative.
	ReadTimeout react.Duration `env:"REST_READ_TIMEOUT" json:"readTimeout,omitempty" yaml:"readTimeout,omitempty" toml:"readTimeout,omitempty"`
	// WriteTimeout bounds the writing of a response, a streamed body
	// included; none when zero or negative, so a long stream (server-sent
	// events, a large download) is not cut. A request's own time is bounded
	// by RequestTimeout.
	WriteTimeout react.Duration `env:"REST_WRITE_TIMEOUT" json:"writeTimeout,omitempty" yaml:"writeTimeout,omitempty" toml:"writeTimeout,omitempty"`
	// IdleTimeout bounds the wait for the next request on a keep-alive
	// connection, which then closes; DefaultIdleTimeout when zero. When
	// negative, fasthttp bounds the wait by the read timeout instead, so a
	// keep-alive connection waits without bound only when ReadTimeout is
	// negative too.
	IdleTimeout react.Duration `env:"REST_IDLE_TIMEOUT" json:"idleTimeout,omitempty" yaml:"idleTimeout,omitempty" toml:"idleTimeout,omitempty"`
	// ReadBufferSize is the per-connection buffer for reading requests in
	// bytes, which also bounds the size of the request line and headers (a
	// larger request answers 431); 0 keeps fiber's 8 KiB.
	ReadBufferSize int `env:"REST_READ_BUFFER_SIZE" json:"readBufferSize,omitempty" yaml:"readBufferSize,omitempty" toml:"readBufferSize,omitempty"`
	// WriteBufferSize is the per-connection buffer for writing responses in
	// bytes; 0 keeps fiber's 8 KiB.
	WriteBufferSize int `env:"REST_WRITE_BUFFER_SIZE" json:"writeBufferSize,omitempty" yaml:"writeBufferSize,omitempty" toml:"writeBufferSize,omitempty"`
	// Concurrency is the largest number of connections served at once; a
	// connection over it is answered 503 and closed. 0 keeps fiber's 262144.
	Concurrency int `env:"REST_CONCURRENCY" json:"concurrency,omitempty" yaml:"concurrency,omitempty" toml:"concurrency,omitempty"`
	// TrustProxy trusts the proxy headers (ProxyHeader for the client IP,
	// X-Forwarded-Proto and X-Forwarded-Host) of requests whose peer is one of
	// TrustedProxies. Off, or for any other peer, the headers are ignored and
	// the client IP is the peer's.
	TrustProxy bool `env:"REST_TRUST_PROXY" json:"trustProxy,omitempty" yaml:"trustProxy,omitempty" toml:"trustProxy,omitempty"`
	// TrustedProxies are the IP addresses and CIDR ranges of the trusted
	// proxies, such as 10.0.0.0/8 for a private network or 127.0.0.1 for a
	// local one; comma-separated in the environment. Each must parse, and
	// they need TrustProxy. With TrustProxy and none, no peer is trusted.
	TrustedProxies []string `env:"REST_TRUSTED_PROXIES" json:"trustedProxies,omitempty" yaml:"trustedProxies,omitempty" toml:"trustedProxies,omitempty"`
	// ProxyHeader is the header a trusted proxy carries the client IP in,
	// such as X-Forwarded-For or X-Real-Ip; empty uses the peer's address. It
	// needs TrustProxy.
	ProxyHeader string `env:"REST_PROXY_HEADER" json:"proxyHeader,omitempty" yaml:"proxyHeader,omitempty" toml:"proxyHeader,omitempty"`
	// ShutdownTimeout bounds the drain the module runs before the
	// application closes its resources (Server.Drain);
	// DefaultShutdownTimeout when zero. Requests still open after it see their
	// context canceled.
	ShutdownTimeout react.Duration `env:"REST_SHUTDOWN_TIMEOUT" json:"shutdownTimeout,omitempty" yaml:"shutdownTimeout,omitempty" toml:"shutdownTimeout,omitempty"`
	// AbortTimeout bounds the wait, after a stop ended their context, for
	// requests to return and streamed bodies to be written;
	// DefaultAbortTimeout when zero. Requests that outlive it are logged and
	// reported as ErrAbandoned: Go cannot stop them.
	AbortTimeout react.Duration `env:"REST_ABORT_TIMEOUT" json:"abortTimeout,omitempty" yaml:"abortTimeout,omitempty" toml:"abortTimeout,omitempty"`
	// RequestTimeout bounds each request's context; zero leaves requests
	// unbounded. A request that fails because its context ended answers 503.
	// A request that answers with a streamed body (SendStream) keeps its
	// context until the deadline, as fiber reads the stream after the
	// handler returns: the stream is cut at the deadline.
	RequestTimeout react.Duration `env:"REST_REQUEST_TIMEOUT" json:"requestTimeout,omitempty" yaml:"requestTimeout,omitempty" toml:"requestTimeout,omitempty"`
	// CertFile and KeyFile serve TLS 1.2 or later; give both or neither.
	CertFile string `env:"REST_CERT_FILE" json:"certFile,omitempty" yaml:"certFile,omitempty" toml:"certFile,omitempty"`
	KeyFile  string `env:"REST_KEY_FILE" json:"keyFile,omitempty" yaml:"keyFile,omitempty" toml:"keyFile,omitempty"`
}

// Validate checks the configuration without binding or reading files.
func (config *Config) Validate() error {
	switch {
	case config == nil:
		return react.InvalidField(ErrConfig, "rest", "configuration is required")
	case config.BodyLimit < 0:
		return react.InvalidField(ErrConfig, "bodyLimit", "must not be negative")
	case config.ReadBufferSize < 0:
		return react.InvalidField(ErrConfig, "readBufferSize", "must not be negative")
	case config.WriteBufferSize < 0:
		return react.InvalidField(ErrConfig, "writeBufferSize", "must not be negative")
	case config.Concurrency < 0:
		return react.InvalidField(ErrConfig, "concurrency", "must not be negative")
	case !config.TrustProxy && len(config.TrustedProxies) > 0:
		return react.InvalidField(ErrConfig, "trustedProxies", "needs trustProxy")
	case !config.TrustProxy && config.ProxyHeader != "":
		return react.InvalidField(ErrConfig, "proxyHeader", "needs trustProxy")
	case slices.ContainsFunc(config.TrustedProxies, invalidProxy):
		return react.InvalidField(ErrConfig, "trustedProxies", "each must be an IP address or a CIDR range")
	case config.ShutdownTimeout < 0:
		return react.InvalidField(ErrConfig, "shutdownTimeout", "must not be negative")
	case config.AbortTimeout < 0:
		return react.InvalidField(ErrConfig, "abortTimeout", "must not be negative")
	case config.RequestTimeout < 0:
		return react.InvalidField(ErrConfig, "requestTimeout", "must not be negative")
	case (config.CertFile == "") != (config.KeyFile == ""):
		return react.InvalidField(ErrConfig, "certFile", "give both certFile and keyFile, or neither")
	}
	return nil
}

// Address is the host:port the server binds.
func (config *Config) Address() string {
	return net.JoinHostPort(config.Host, strconv.Itoa(int(config.Port)))
}

// Shutdown is the time open requests may take to finish in a drain.
func (config *Config) Shutdown() time.Duration {
	if config.ShutdownTimeout > 0 {
		return config.ShutdownTimeout.Value()
	}
	return DefaultShutdownTimeout
}

// Read is the read timeout of a request; zero means none.
func (config *Config) Read() time.Duration {
	return connectionTimeout(config.ReadTimeout, DefaultReadTimeout)
}

// Write is the write timeout of a response; zero means none.
func (config *Config) Write() time.Duration {
	return max(config.WriteTimeout.Value(), 0)
}

// Idle is the keep-alive wait for the next request; zero means fasthttp's
// fallback to the read timeout.
func (config *Config) Idle() time.Duration {
	return connectionTimeout(config.IdleTimeout, DefaultIdleTimeout)
}

// connectionTimeout is timeout, fallback when zero and none (zero) when
// negative.
func connectionTimeout(timeout react.Duration, fallback time.Duration) time.Duration {
	switch {
	case timeout < 0:
		return 0
	case timeout == 0:
		return fallback
	}
	return timeout.Value()
}

// invalidProxy reports a trusted proxy that is neither an IP address nor a
// CIDR range; fiber would only log and skip it.
func invalidProxy(proxy string) bool {
	if strings.Contains(proxy, "/") {
		_, _, err := net.ParseCIDR(proxy)
		return err != nil
	}
	return net.ParseIP(proxy) == nil
}

// Abort is the time requests may take to return after a stop ended their
// context.
func (config *Config) Abort() time.Duration {
	if config.AbortTimeout > 0 {
		return config.AbortTimeout.Value()
	}
	return DefaultAbortTimeout
}

// fiber is the fiberext configuration of the server. Immutable makes the
// strings an IRequest returns safe to keep.
func (config *Config) fiber(errorHandler fiberext.ErrorHandler) *fiberext.Config {
	return fiberext.NewConfig().
		WithHost(config.Host).
		WithPort(int(config.Port)).
		WithDisableStartupMessage(true).
		WithImmutable(true).
		WithBodyLimit(config.BodyLimit).
		WithReadTimeout(config.Read()).
		WithWriteTimeout(config.Write()).
		WithIdleTimeout(config.Idle()).
		WithReadBufferSize(config.ReadBufferSize).
		WithWriteBufferSize(config.WriteBufferSize).
		WithConcurrency(config.Concurrency).
		WithTrustProxy(config.TrustProxy).
		WithTrustedProxies(slices.Clone(config.TrustedProxies)).
		WithProxyHeader(config.ProxyHeader).
		WithErrorHandler(errorHandler)
}

// listen binds the configured address, with TLS when the files are set.
func (config *Config) listen() (net.Listener, error) {
	if config.CertFile == "" {
		return net.Listen("tcp", config.Address())
	}
	certificate, err := tls.LoadX509KeyPair(config.CertFile, config.KeyFile)
	if err != nil {
		return nil, err
	}
	return tls.Listen("tcp", config.Address(), &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}})
}
