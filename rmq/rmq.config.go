package rmq

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	neturl "net/url"
	"strconv"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/rabbitmq/amqp091-go"
)

// ErrConfig rejects an invalid RabbitMQ configuration; the error is a
// *react.FieldError naming the field.
var ErrConfig = errors.New("rmq: invalid configuration")

// ModuleConfigToken resolves the *ModuleConfig; a nil config means the
// application runs without RabbitMQ.
const ModuleConfigToken = gioc.Token("RmqModuleConfig")

// DefaultDialTimeout bounds one connection attempt when
// ModuleConfig.DialTimeout is zero.
const DefaultDialTimeout = 10 * time.Second

// DefaultIdleConfirmChannels is the number of idle confirm-mode channels a
// service keeps when ModuleConfig.IdleConfirmChannels is zero.
const DefaultIdleConfirmChannels = 16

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

	// DialTimeout bounds one connection attempt; DefaultDialTimeout when zero.
	DialTimeout react.Duration `env:"RMQ_DIAL_TIMEOUT" json:"dialTimeout,omitempty" yaml:"dialTimeout,omitempty" toml:"dialTimeout,omitempty"`
	// RetryCount and RetryDelay pace reconnection after the connection is lost.
	RetryCount int            `env:"RMQ_CONNECTION_RETRY_COUNT" json:"retryCount,omitempty" yaml:"retryCount,omitempty" toml:"retryCount,omitempty"`
	RetryDelay react.Duration `env:"RMQ_CONNECTION_RETRY_DELAY" json:"retryDelay,omitempty" yaml:"retryDelay,omitempty" toml:"retryDelay,omitempty"`
	// IdleConfirmChannels caps the idle confirm-mode channels PublishConfirmed
	// keeps for reuse; DefaultIdleConfirmChannels when zero. Busier moments
	// open more channels and close the surplus once their publications end.
	IdleConfirmChannels int `env:"RMQ_IDLE_CONFIRM_CHANNELS" json:"idleConfirmChannels,omitempty" yaml:"idleConfirmChannels,omitempty" toml:"idleConfirmChannels,omitempty"`
}

// Validate checks the configuration without contacting the broker.
func (config *ModuleConfig) Validate() error {
	if config == nil {
		return react.InvalidField(ErrConfig, "rmq", "configuration is required")
	}
	if config.URL != "" {
		if config.Host != "" || config.Port != 0 {
			return react.InvalidField(ErrConfig, "url", "give either url or host and port")
		}
		if _, err := amqp091.ParseURI(config.URL); err != nil {
			return react.InvalidField(ErrConfig, "url", "must be an amqp:// or amqps:// URL")
		}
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
	case config.DialTimeout < 0:
		return react.InvalidField(ErrConfig, "dialTimeout", "must not be negative")
	case config.RetryCount < 0:
		return react.InvalidField(ErrConfig, "retryCount", "must not be negative")
	case config.RetryDelay < 0:
		return react.InvalidField(ErrConfig, "retryDelay", "must not be negative")
	case config.IdleConfirmChannels < 0:
		return react.InvalidField(ErrConfig, "idleConfirmChannels", "must not be negative")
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
	if config.DialTimeout > 0 {
		return config.DialTimeout.Value()
	}
	return DefaultDialTimeout
}

// Dial opens a connection to the broker. ctx and the dial timeout bound the
// TCP connect, the TLS and AMQP handshakes; the open connection then lives
// until the caller closes it.
func Dial(ctx context.Context, config *ModuleConfig) (*amqp091.Connection, error) {
	uri, err := config.URI()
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
	settings := amqp091.Config{Dial: func(network, address string) (net.Conn, error) {
		opened, dialErr := (&net.Dialer{}).DialContext(ctx, network, address)
		if dialErr == nil {
			socket = opened
			if deadline, ok := ctx.Deadline(); ok {
				_ = opened.SetDeadline(deadline)
			}
			stop = context.AfterFunc(ctx, func() { _ = opened.Close() })
		}
		return opened, dialErr
	}}
	if parsed, parseErr := amqp091.ParseURI(uri); parseErr == nil && parsed.Scheme == "amqps" {
		settings.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: parsed.Host}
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
