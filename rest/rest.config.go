package rest

import (
	"crypto/tls"
	"net"
	"strconv"
	"time"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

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

// Config is the HTTP listener and its limits. Durations and limits left at
// zero keep fiber's defaults.
type Config struct {
	// Host is the address to bind; empty binds every interface.
	Host string `env:"REST_HOST" json:"host,omitempty" yaml:"host,omitempty" toml:"host,omitempty"`
	// Port is the TCP port; 0 lets the system choose one (Server.Address).
	Port uint16 `env:"REST_PORT" json:"port,omitempty" yaml:"port,omitempty" toml:"port,omitempty"`
	// BodyLimit is the largest request body in bytes; 0 keeps fiber's 4 MiB.
	BodyLimit    int            `env:"REST_BODY_LIMIT" json:"bodyLimit,omitempty" yaml:"bodyLimit,omitempty" toml:"bodyLimit,omitempty"`
	ReadTimeout  react.Duration `env:"REST_READ_TIMEOUT" json:"readTimeout,omitempty" yaml:"readTimeout,omitempty" toml:"readTimeout,omitempty"`
	WriteTimeout react.Duration `env:"REST_WRITE_TIMEOUT" json:"writeTimeout,omitempty" yaml:"writeTimeout,omitempty" toml:"writeTimeout,omitempty"`
	IdleTimeout  react.Duration `env:"REST_IDLE_TIMEOUT" json:"idleTimeout,omitempty" yaml:"idleTimeout,omitempty" toml:"idleTimeout,omitempty"`
	// ShutdownTimeout bounds the drain of the ShutdownHook;
	// DefaultShutdownTimeout when zero. Requests still open after it see their
	// context canceled.
	ShutdownTimeout react.Duration `env:"REST_SHUTDOWN_TIMEOUT" json:"shutdownTimeout,omitempty" yaml:"shutdownTimeout,omitempty" toml:"shutdownTimeout,omitempty"`
	// AbortTimeout bounds the wait, after a stop ended their context, for
	// requests to return; DefaultAbortTimeout when zero. Requests that
	// outlive it are logged and reported as ErrAbandoned: Go cannot stop them.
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
	case config.ReadTimeout < 0:
		return react.InvalidField(ErrConfig, "readTimeout", "must not be negative")
	case config.WriteTimeout < 0:
		return react.InvalidField(ErrConfig, "writeTimeout", "must not be negative")
	case config.IdleTimeout < 0:
		return react.InvalidField(ErrConfig, "idleTimeout", "must not be negative")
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
		WithReadTimeout(config.ReadTimeout.Value()).
		WithWriteTimeout(config.WriteTimeout.Value()).
		WithIdleTimeout(config.IdleTimeout.Value()).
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
