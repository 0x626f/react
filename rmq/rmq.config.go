package rmq

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	neturl "net/url"
	"os"
	"strconv"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/rabbitmq/amqp091-go"
)

// ModuleConfigToken resolves the *ModuleConfig; a nil config means the
// application runs without RabbitMQ.
const ModuleConfigToken = gioc.Token("RmqModuleConfig")

// Defaults of the zero ModuleConfig fields.
const (
	// DefaultDialTimeout bounds one connection attempt when
	// ModuleConfig.DialTimeout is zero.
	DefaultDialTimeout = 10 * time.Second
	// DefaultMaxRetryDelay caps the reconnection backoff when
	// ModuleConfig.MaxRetryDelay is zero.
	DefaultMaxRetryDelay = 30 * time.Second
	// DefaultStartupTimeout bounds the first connection, its retries
	// included, when ModuleConfig.StartupTimeout is zero.
	DefaultStartupTimeout = 30 * time.Second
	// DefaultTopologyTimeout bounds one application of an owner's topology
	// when ModuleConfig.TopologyTimeout is zero.
	DefaultTopologyTimeout = 30 * time.Second
	// DefaultIdleConfirmChannels is the number of idle confirm-mode channels a
	// service keeps when ModuleConfig.IdleConfirmChannels is zero.
	DefaultIdleConfirmChannels = 16
	// DefaultMaxConfirmChannels caps the open confirm-mode channels when
	// ModuleConfig.MaxConfirmChannels is zero, well below the broker's
	// default channel_max of 2047.
	DefaultMaxConfirmChannels = 64
	// DefaultSlowHandlerThreshold is how long a handler runs before it is
	// reported as slow when ModuleConfig.SlowHandlerThreshold is zero: half
	// the broker's default consumer_timeout of 30 minutes.
	DefaultSlowHandlerThreshold = 15 * time.Minute
)

// ProvideModuleConfig provides config under ModuleConfigToken, exported so
// that rmq.Register can see it from a global configuration module.
func ProvideModuleConfig(config *ModuleConfig) gioc.IProvider {
	return gioc.ValueProvider(ModuleConfigToken, config, true)
}

// ModuleConfig is the RabbitMQ broker. Give either URL (amqp:// or amqps://)
// or the server fields.
type ModuleConfig struct {
	URL string `env:"RMQ_URL" json:"url,omitempty" yaml:"url,omitempty" toml:"url,omitempty"`

	Host        string `env:"RMQ_HOST" json:"host,omitempty" yaml:"host,omitempty" toml:"host,omitempty"`
	Port        int    `env:"RMQ_PORT" json:"port,omitempty" yaml:"port,omitempty" toml:"port,omitempty"`
	User        string `env:"RMQ_USER" json:"user,omitempty" yaml:"user,omitempty" toml:"user,omitempty"`
	Password    string `env:"RMQ_PASSWORD" json:"password,omitempty" yaml:"password,omitempty" toml:"password,omitempty"`
	VirtualHost string `env:"RMQ_VIRTUAL_HOST" json:"virtualHost,omitempty" yaml:"virtualHost,omitempty" toml:"virtualHost,omitempty"`
	// TLS connects with amqps, TLS 1.2 or later, verifying the server as Host.
	TLS bool `env:"RMQ_TLS" json:"tls,omitempty" yaml:"tls,omitempty" toml:"tls,omitempty"`
	// CAFile is a PEM bundle of the authorities that verify the server, in
	// place of the system roots. It needs TLS or an amqps URL.
	CAFile string `env:"RMQ_TLS_CA_FILE" json:"caFile,omitempty" yaml:"caFile,omitempty" toml:"caFile,omitempty"`
	// CertFile and KeyFile are the PEM client certificate and its key, for
	// mutual TLS. They go together and need TLS or an amqps URL.
	CertFile string `env:"RMQ_TLS_CERT_FILE" json:"certFile,omitempty" yaml:"certFile,omitempty" toml:"certFile,omitempty"`
	KeyFile  string `env:"RMQ_TLS_KEY_FILE" json:"keyFile,omitempty" yaml:"keyFile,omitempty" toml:"keyFile,omitempty"`
	// ExternalAuth authenticates with the client certificate (SASL
	// EXTERNAL, the broker's rabbitmq_auth_mechanism_ssl plugin) instead of
	// a user and password. It needs CertFile.
	ExternalAuth bool `env:"RMQ_EXTERNAL_AUTH" json:"externalAuth,omitempty" yaml:"externalAuth,omitempty" toml:"externalAuth,omitempty"`
	// ConnectionName names the connections in the broker's management UI;
	// the application name when empty. The service suffixes it with the
	// role of each connection (/consumer, /publisher).
	ConnectionName string `env:"RMQ_CONNECTION_NAME" json:"connectionName,omitempty" yaml:"connectionName,omitempty" toml:"connectionName,omitempty"`

	// DialTimeout bounds one connection attempt; DefaultDialTimeout when zero.
	DialTimeout react.Duration `env:"RMQ_DIAL_TIMEOUT" json:"dialTimeout,omitempty" yaml:"dialTimeout,omitempty" toml:"dialTimeout,omitempty"`
	// RetryDelay is the first wait of the connection backoff, which doubles
	// up to MaxRetryDelay; DefaultResubscribeDelay when zero. Each wait is
	// shortened by a random jitter of up to half, so the shortest wait is
	// half of RetryDelay. It also paces resubscriptions and requeues.
	RetryDelay react.Duration `env:"RMQ_CONNECTION_RETRY_DELAY" json:"retryDelay,omitempty" yaml:"retryDelay,omitempty" toml:"retryDelay,omitempty"`
	// MaxRetryDelay caps the connection backoff; DefaultMaxRetryDelay, or
	// RetryDelay when that is longer, when zero. It must not be less than
	// RetryDelay.
	MaxRetryDelay react.Duration `env:"RMQ_CONNECTION_MAX_RETRY_DELAY" json:"maxRetryDelay,omitempty" yaml:"maxRetryDelay,omitempty" toml:"maxRetryDelay,omitempty"`
	// StartupTimeout bounds the first connection, retried with the backoff
	// while the broker is unreachable; DefaultStartupTimeout when zero.
	StartupTimeout react.Duration `env:"RMQ_STARTUP_TIMEOUT" json:"startupTimeout,omitempty" yaml:"startupTimeout,omitempty" toml:"startupTimeout,omitempty"`
	// TopologyTimeout bounds the declaration of one owner's topology;
	// DefaultTopologyTimeout when zero. When it passes, the connection is
	// closed and the service reconnects.
	TopologyTimeout react.Duration `env:"RMQ_TOPOLOGY_TIMEOUT" json:"topologyTimeout,omitempty" yaml:"topologyTimeout,omitempty" toml:"topologyTimeout,omitempty"`
	// IdleConfirmChannels caps the idle confirm-mode channels PublishConfirmed
	// keeps for reuse; DefaultIdleConfirmChannels when zero. Busier moments
	// open more channels, up to MaxConfirmChannels, and close the surplus
	// once their publications end.
	IdleConfirmChannels int `env:"RMQ_IDLE_CONFIRM_CHANNELS" json:"idleConfirmChannels,omitempty" yaml:"idleConfirmChannels,omitempty" toml:"idleConfirmChannels,omitempty"`
	// MaxConfirmChannels caps the open confirm-mode channels, idle or busy;
	// DefaultMaxConfirmChannels, or the idle cap when that is larger, when
	// zero. A publication beyond it waits for a channel within its context.
	// It must not be less than the idle cap.
	MaxConfirmChannels int `env:"RMQ_MAX_CONFIRM_CHANNELS" json:"maxConfirmChannels,omitempty" yaml:"maxConfirmChannels,omitempty" toml:"maxConfirmChannels,omitempty"`
	// SlowHandlerThreshold is how long a handler runs before a warning
	// reports it; DefaultSlowHandlerThreshold when zero. It changes no
	// deadline: set ConsumerPolicy.HandlerTimeout below the broker's
	// consumer_timeout, or the broker closes the channel and redelivers.
	SlowHandlerThreshold react.Duration `env:"RMQ_SLOW_HANDLER_THRESHOLD" json:"slowHandlerThreshold,omitempty" yaml:"slowHandlerThreshold,omitempty" toml:"slowHandlerThreshold,omitempty"`
}

// Validate checks the configuration without contacting the broker or
// reading the certificate files.
func (config *ModuleConfig) Validate() error {
	if config == nil {
		return react.InvalidField(ErrConfig, "rmq", "configuration is required")
	}
	secure := config.TLS
	if config.URL != "" {
		if config.Host != "" || config.Port != 0 {
			return react.InvalidField(ErrConfig, "url", "give either url or host and port")
		}
		parsed, err := amqp091.ParseURI(config.URL)
		if err != nil {
			return react.InvalidField(ErrConfig, "url", "must be an amqp:// or amqps:// URL")
		}
		secure = parsed.Scheme == "amqps"
	} else {
		switch {
		case config.Host == "":
			return react.InvalidField(ErrConfig, "host", "is required without url")
		case config.Port <= 0 || config.Port > 65535:
			return react.InvalidField(ErrConfig, "port", "must be from 1 to 65535")
		case (config.User == "") != (config.Password == ""):
			return react.InvalidField(ErrConfig, "password", "user and password go together")
		}
	}
	switch {
	case !secure && (config.CAFile != "" || config.CertFile != "" || config.KeyFile != ""):
		return react.InvalidField(ErrConfig, "tls", "certificate files need tls or an amqps url")
	case (config.CertFile == "") != (config.KeyFile == ""):
		return react.InvalidField(ErrConfig, "keyFile", "certFile and keyFile go together")
	case config.ExternalAuth && config.CertFile == "":
		return react.InvalidField(ErrConfig, "externalAuth", "needs a client certificate")
	case config.DialTimeout < 0:
		return react.InvalidField(ErrConfig, "dialTimeout", "must not be negative")
	case config.RetryDelay < 0:
		return react.InvalidField(ErrConfig, "retryDelay", "must not be negative")
	case config.MaxRetryDelay < 0:
		return react.InvalidField(ErrConfig, "maxRetryDelay", "must not be negative")
	case config.MaxRetryDelay > 0 && config.MaxRetryDelay < config.RetryDelay:
		return react.InvalidField(ErrConfig, "maxRetryDelay", "must not be less than retryDelay")
	case config.StartupTimeout < 0:
		return react.InvalidField(ErrConfig, "startupTimeout", "must not be negative")
	case config.TopologyTimeout < 0:
		return react.InvalidField(ErrConfig, "topologyTimeout", "must not be negative")
	case config.IdleConfirmChannels < 0:
		return react.InvalidField(ErrConfig, "idleConfirmChannels", "must not be negative")
	case config.MaxConfirmChannels < 0:
		return react.InvalidField(ErrConfig, "maxConfirmChannels", "must not be negative")
	case config.MaxConfirmChannels > 0 && config.MaxConfirmChannels < config.idleConfirmChannels():
		return react.InvalidField(ErrConfig, "maxConfirmChannels", "must not be less than idleConfirmChannels")
	case config.SlowHandlerThreshold < 0:
		return react.InvalidField(ErrConfig, "slowHandlerThreshold", "must not be negative")
	}
	return nil
}

// URI validates the configuration and returns the broker URI. It carries the
// credentials: never log it.
func (config *ModuleConfig) URI() (string, error) {
	if err := config.Validate(); err != nil {
		return "", err
	}
	return config.buildConnectionUrl(), nil
}

func (config *ModuleConfig) buildConnectionUrl() string {
	if config.URL != "" {
		return config.URL
	}
	scheme := "amqp"
	if config.TLS {
		scheme = "amqps"
	}
	connection := &neturl.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(config.Host, strconv.Itoa(config.Port)),
	}

	if config.User != "" && config.Password != "" {
		connection.User = neturl.UserPassword(config.User, config.Password)
	}
	if config.VirtualHost != "" {
		connection.Path = "/" + config.VirtualHost
		connection.RawPath = "/" + neturl.PathEscape(config.VirtualHost)
	}

	return connection.String()
}

func (config *ModuleConfig) dialTimeout() time.Duration {
	return cmp.Or(config.DialTimeout.Value(), DefaultDialTimeout)
}

func (config *ModuleConfig) retryDelay() time.Duration {
	return cmp.Or(config.RetryDelay.Value(), DefaultResubscribeDelay)
}

// maxRetryDelay is MaxRetryDelay, or DefaultMaxRetryDelay raised to the
// first delay.
func (config *ModuleConfig) maxRetryDelay() time.Duration {
	return cmp.Or(config.MaxRetryDelay.Value(), max(DefaultMaxRetryDelay, config.retryDelay()))
}

func (config *ModuleConfig) startupTimeout() time.Duration {
	return cmp.Or(config.StartupTimeout.Value(), DefaultStartupTimeout)
}

func (config *ModuleConfig) topologyTimeout() time.Duration {
	return cmp.Or(config.TopologyTimeout.Value(), DefaultTopologyTimeout)
}

func (config *ModuleConfig) idleConfirmChannels() int {
	return cmp.Or(config.IdleConfirmChannels, DefaultIdleConfirmChannels)
}

// maxConfirmChannels is MaxConfirmChannels, or DefaultMaxConfirmChannels
// raised to the idle cap.
func (config *ModuleConfig) maxConfirmChannels() int {
	return cmp.Or(config.MaxConfirmChannels, max(DefaultMaxConfirmChannels, config.idleConfirmChannels()))
}

func (config *ModuleConfig) slowHandlerThreshold() time.Duration {
	return cmp.Or(config.SlowHandlerThreshold.Value(), DefaultSlowHandlerThreshold)
}

// tlsConfig is the TLS configuration of an amqps connection to serverName:
// TLS 1.2 or later, a deliberate security floor, with the configured
// authorities and client certificate. A file that cannot be loaded fails with
// ErrConfig.
func (config *ModuleConfig) tlsConfig(serverName string) (*tls.Config, error) {
	settings := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
	if config.CAFile != "" {
		authorities, err := os.ReadFile(config.CAFile)
		if err != nil {
			return nil, react.InvalidField(ErrConfig, "caFile", "cannot be read: "+err.Error())
		}
		settings.RootCAs = x509.NewCertPool()
		if !settings.RootCAs.AppendCertsFromPEM(authorities) {
			return nil, react.InvalidField(ErrConfig, "caFile", "holds no PEM certificate")
		}
	}
	if config.CertFile != "" {
		certificate, err := tls.LoadX509KeyPair(config.CertFile, config.KeyFile)
		if err != nil {
			return nil, react.InvalidField(ErrConfig, "certFile", "cannot be loaded with keyFile: "+err.Error())
		}
		settings.Certificates = []tls.Certificate{certificate}
	}
	return settings, nil
}

// settings are the amqp091 settings of a connection named name (unnamed when
// empty), without the dialer.
func (config *ModuleConfig) settings(uri, name string) (amqp091.Config, error) {
	parsed, err := amqp091.ParseURI(uri)
	if err != nil {
		return amqp091.Config{}, react.InvalidField(ErrConfig, "url", "must be an amqp:// or amqps:// URL")
	}
	settings := amqp091.Config{Properties: amqp091.NewConnectionProperties()}
	if name != "" {
		settings.Properties.SetClientConnectionName(name)
	}
	if parsed.Scheme == "amqps" {
		if settings.TLSClientConfig, err = config.tlsConfig(parsed.Host); err != nil {
			return amqp091.Config{}, err
		}
	}
	if config.ExternalAuth {
		settings.SASL = []amqp091.Authentication{&amqp091.ExternalAuth{}}
	}
	return settings, nil
}

// Dial opens a connection to the broker, named ConnectionName in the
// management UI. ctx and the dial timeout bound the TCP connect, the TLS and
// AMQP handshakes; the open connection then lives until the caller closes it.
func Dial(ctx context.Context, config *ModuleConfig) (*amqp091.Connection, error) {
	return dial(ctx, config, config.connectionName())
}

// connectionName is ConnectionName of a config that may be nil.
func (config *ModuleConfig) connectionName() string {
	if config == nil {
		return ""
	}
	return config.ConnectionName
}

// dial is Dial with the connection named name.
func dial(ctx context.Context, config *ModuleConfig, name string) (*amqp091.Connection, error) {
	uri, err := config.URI()
	if err != nil {
		return nil, err
	}
	settings, err := config.settings(uri, name)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, config.dialTimeout())
	defer cancel()
	var socket net.Conn
	var stop func() bool
	settings.Dial = func(network, address string) (net.Conn, error) {
		opened, dialErr := (&net.Dialer{}).DialContext(ctx, network, address)
		if dialErr == nil {
			socket = opened
			if deadline, ok := ctx.Deadline(); ok {
				_ = opened.SetDeadline(deadline)
			}
			stop = context.AfterFunc(ctx, func() { _ = opened.Close() })
		}
		return opened, dialErr
	}
	connection, err := amqp091.DialConfig(uri, settings)
	if stop != nil && !stop() && err == nil {
		// The deadline closed the socket as the handshake completed.
		_ = connection.Close()
		connection, err = nil, ctx.Err()
	}
	if err != nil {
		if socket != nil {
			_ = socket.Close()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	_ = socket.SetDeadline(time.Time{})
	return connection, nil
}

// Probe dials the broker and closes the connection: the broker answers within
// ctx.
func Probe(ctx context.Context, config *ModuleConfig) error {
	connection, err := Dial(ctx, config)
	if err != nil {
		return err
	}
	return connection.Close()
}
