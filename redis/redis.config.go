package redis

import (
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	goredis "github.com/redis/go-redis/v9"
)

// ErrConfig rejects an invalid Redis configuration; the error is a
// *react.FieldError naming the field.
var ErrConfig = errors.New("redis: invalid configuration")

// ConfigToken resolves the *Config; a nil config means the application runs
// without Redis.
var ConfigToken = gioc.NewToken("RedisConfig")

// DefaultConnectTimeout bounds the first ping when Config.ConnectTimeout is zero.
const DefaultConnectTimeout = 10 * time.Second

func ProvideConfig(config *Config) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}

// Config is the Redis server and its client pool. Give either URL (redis:// or
// rediss://) or the server fields. Pool sizes and timeouts left at zero keep
// go-redis's defaults.
type Config struct {
	URL string `env:"REDIS_URL" json:"url,omitempty" yaml:"url,omitempty" toml:"url,omitempty"`

	Host     string `env:"REDIS_HOST" json:"host,omitempty" yaml:"host,omitempty" toml:"host,omitempty"`
	Port     uint16 `env:"REDIS_PORT" json:"port,omitempty" yaml:"port,omitempty" toml:"port,omitempty"`
	User     string `env:"REDIS_USER" json:"user,omitempty" yaml:"user,omitempty" toml:"user,omitempty"`
	Password string `env:"REDIS_PASSWORD" json:"password,omitempty" yaml:"password,omitempty" toml:"password,omitempty"`
	Database int    `env:"REDIS_DATABASE" json:"database,omitempty" yaml:"database,omitempty" toml:"database,omitempty"`
	// TLS connects with TLS 1.2 or later, verifying the server as Host.
	TLS bool `env:"REDIS_TLS" json:"tls,omitempty" yaml:"tls,omitempty" toml:"tls,omitempty"`

	PoolSize           int `env:"REDIS_POOL_SIZE" json:"poolSize,omitempty" yaml:"poolSize,omitempty" toml:"poolSize,omitempty"`
	MinIdleConnections int `env:"REDIS_MIN_IDLE_CONNECTIONS" json:"minIdleConnections,omitempty" yaml:"minIdleConnections,omitempty" toml:"minIdleConnections,omitempty"`
	// MaxRetries is how often a failed command is retried: 0 keeps go-redis's
	// default, -1 disables retries.
	MaxRetries   int            `env:"REDIS_MAX_RETRIES" json:"maxRetries,omitempty" yaml:"maxRetries,omitempty" toml:"maxRetries,omitempty"`
	DialTimeout  react.Duration `env:"REDIS_DIAL_TIMEOUT" json:"dialTimeout,omitempty" yaml:"dialTimeout,omitempty" toml:"dialTimeout,omitempty"`
	ReadTimeout  react.Duration `env:"REDIS_READ_TIMEOUT" json:"readTimeout,omitempty" yaml:"readTimeout,omitempty" toml:"readTimeout,omitempty"`
	WriteTimeout react.Duration `env:"REDIS_WRITE_TIMEOUT" json:"writeTimeout,omitempty" yaml:"writeTimeout,omitempty" toml:"writeTimeout,omitempty"`
	// ConnectTimeout bounds the first ping; DefaultConnectTimeout when zero.
	ConnectTimeout react.Duration `env:"REDIS_CONNECT_TIMEOUT" json:"connectTimeout,omitempty" yaml:"connectTimeout,omitempty" toml:"connectTimeout,omitempty"`
}

// Validate checks the configuration without contacting the server.
func (config *Config) Validate() error {
	if config == nil {
		return react.InvalidField(ErrConfig, "redis", "configuration is required")
	}
	if config.URL != "" {
		if config.Host != "" || config.Port != 0 {
			return react.InvalidField(ErrConfig, "url", "give either url or host and port")
		}
		if _, err := goredis.ParseURL(config.URL); err != nil {
			return react.InvalidField(ErrConfig, "url", "must be a redis:// or rediss:// URL")
		}
	} else {
		switch {
		case config.Host == "":
			return react.InvalidField(ErrConfig, "host", "is required without url")
		case config.Port == 0:
			return react.InvalidField(ErrConfig, "port", "must be positive")
		case config.User != "" && config.Password == "":
			return react.InvalidField(ErrConfig, "password", "is required with user")
		case config.Database < 0:
			return react.InvalidField(ErrConfig, "database", "must not be negative")
		}
	}
	switch {
	case config.PoolSize < 0:
		return react.InvalidField(ErrConfig, "poolSize", "must not be negative")
	case config.MinIdleConnections < 0 || config.PoolSize > 0 && config.MinIdleConnections > config.PoolSize:
		return react.InvalidField(ErrConfig, "minIdleConnections", "must be from 0 to poolSize")
	case config.MaxRetries < -1:
		return react.InvalidField(ErrConfig, "maxRetries", "must be -1 or more")
	case config.DialTimeout < 0:
		return react.InvalidField(ErrConfig, "dialTimeout", "must not be negative")
	case config.ReadTimeout < 0:
		return react.InvalidField(ErrConfig, "readTimeout", "must not be negative")
	case config.WriteTimeout < 0:
		return react.InvalidField(ErrConfig, "writeTimeout", "must not be negative")
	case config.ConnectTimeout < 0:
		return react.InvalidField(ErrConfig, "connectTimeout", "must not be negative")
	}
	return nil
}

// Connect is the time the first ping may take.
func (config *Config) Connect() time.Duration {
	if config.ConnectTimeout > 0 {
		return config.ConnectTimeout.Value()
	}
	return DefaultConnectTimeout
}

// Options validates the configuration and builds the client options.
// Commands honor their context's deadline.
func (config *Config) Options() (*goredis.Options, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	var options *goredis.Options
	if config.URL != "" {
		parsed, err := goredis.ParseURL(config.URL)
		if err != nil {
			return nil, react.InvalidField(ErrConfig, "url", "must be a redis:// or rediss:// URL")
		}
		options = parsed
	} else {
		options = &goredis.Options{Addr: net.JoinHostPort(config.Host, strconv.Itoa(int(config.Port))), Username: config.User, Password: config.Password, DB: config.Database}
		if config.TLS {
			options.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: config.Host}
		}
	}
	options.ContextTimeoutEnabled = true
	if config.PoolSize > 0 {
		options.PoolSize = config.PoolSize
	}
	if config.MinIdleConnections > 0 {
		options.MinIdleConns = config.MinIdleConnections
	}
	if config.MaxRetries != 0 {
		options.MaxRetries = config.MaxRetries
	}
	if value := config.DialTimeout.Value(); value > 0 {
		options.DialTimeout = value
	}
	if value := config.ReadTimeout.Value(); value > 0 {
		options.ReadTimeout = value
	}
	if value := config.WriteTimeout.Value(); value > 0 {
		options.WriteTimeout = value
	}
	return options, nil
}
