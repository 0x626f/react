package redis

import (
	"cmp"
	"crypto/tls"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	goredis "github.com/redis/go-redis/v9"
)

// ConfigToken resolves the *Config; a nil config means the application runs
// without Redis.
var ConfigToken = "RedisConfig"

// DefaultConnectTimeout bounds the first ping when Config.ConnectTimeout is zero.
const DefaultConnectTimeout = 10 * time.Second

func ProvideConfig(config *Config) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}

// Config is the Redis deployment and its client pool. Give exactly one of:
// URL (redis:// or rediss://, one node, credentials, database and TLS
// included); Host and Port (one node); or Addresses with Cluster (a Redis
// Cluster) or with MasterName (a Sentinel-managed primary). Pool sizes and
// timeouts left at zero keep go-redis's defaults.
type Config struct {
	URL string `env:"REDIS_URL" json:"url,omitempty" yaml:"url,omitempty" toml:"url,omitempty"`

	Host string `env:"REDIS_HOST" json:"host,omitempty" yaml:"host,omitempty" toml:"host,omitempty"`
	Port uint16 `env:"REDIS_PORT" json:"port,omitempty" yaml:"port,omitempty" toml:"port,omitempty"`
	// Addresses are the host:port seed nodes of a cluster or the Sentinel
	// servers; the environment form is comma-separated.
	Addresses []string `env:"REDIS_ADDRESSES" json:"addresses,omitempty" yaml:"addresses,omitempty" toml:"addresses,omitempty"`
	// Cluster connects to a Redis Cluster through Addresses. A cluster has
	// only database 0.
	Cluster bool `env:"REDIS_CLUSTER" json:"cluster,omitempty" yaml:"cluster,omitempty" toml:"cluster,omitempty"`
	// MasterName is the Sentinel master whose primary the client follows
	// through Addresses.
	MasterName string `env:"REDIS_MASTER_NAME" json:"masterName,omitempty" yaml:"masterName,omitempty" toml:"masterName,omitempty"`
	// SentinelUser and SentinelPassword authenticate to the Sentinel servers;
	// User and Password authenticate to Redis.
	SentinelUser     string `env:"REDIS_SENTINEL_USER" json:"sentinelUser,omitempty" yaml:"sentinelUser,omitempty" toml:"sentinelUser,omitempty"`
	SentinelPassword string `env:"REDIS_SENTINEL_PASSWORD" json:"sentinelPassword,omitempty" yaml:"sentinelPassword,omitempty" toml:"sentinelPassword,omitempty"`
	User             string `env:"REDIS_USER" json:"user,omitempty" yaml:"user,omitempty" toml:"user,omitempty"`
	Password         string `env:"REDIS_PASSWORD" json:"password,omitempty" yaml:"password,omitempty" toml:"password,omitempty"`
	Database         int    `env:"REDIS_DATABASE" json:"database,omitempty" yaml:"database,omitempty" toml:"database,omitempty"`
	// TLS connects with TLS 1.2 or later, verifying the server as Host, or as
	// each node's host with Addresses. With URL use rediss:// instead.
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

// Validate checks the configuration without contacting the server. A setting
// that the chosen connection form would ignore is an error naming the field.
func (config *Config) Validate() error {
	if config == nil {
		return react.InvalidField(ErrConfig, "redis", "configuration is required")
	}
	if err := config.validateTarget(); err != nil {
		return err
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

// validateTarget checks the connection form: URL, Host and Port, or
// Addresses with Cluster or MasterName.
func (config *Config) validateTarget() error {
	if config.URL != "" {
		switch {
		case config.Host != "" || config.Port != 0 || len(config.Addresses) > 0:
			return react.InvalidField(ErrConfig, "url", "give either url, host and port, or addresses")
		case config.User != "":
			return react.InvalidField(ErrConfig, "user", "must be part of url")
		case config.Password != "":
			return react.InvalidField(ErrConfig, "password", "must be part of url")
		case config.Database != 0:
			return react.InvalidField(ErrConfig, "database", "must be part of url")
		case config.TLS:
			return react.InvalidField(ErrConfig, "tls", "is chosen by the url scheme: use rediss://")
		case config.Cluster:
			return react.InvalidField(ErrConfig, "cluster", "requires addresses, not url")
		case config.MasterName != "":
			return react.InvalidField(ErrConfig, "masterName", "requires addresses, not url")
		case config.SentinelUser != "" || config.SentinelPassword != "":
			return react.InvalidField(ErrConfig, "sentinelUser", "requires masterName")
		}
		if _, err := goredis.ParseURL(config.URL); err != nil {
			return react.InvalidField(ErrConfig, "url", "must be a redis:// or rediss:// URL")
		}
		return nil
	}
	switch {
	case config.User != "" && config.Password == "":
		return react.InvalidField(ErrConfig, "password", "is required with user")
	case config.Database < 0:
		return react.InvalidField(ErrConfig, "database", "must not be negative")
	case config.MasterName == "" && (config.SentinelUser != "" || config.SentinelPassword != ""):
		return react.InvalidField(ErrConfig, "sentinelUser", "requires masterName")
	case config.SentinelUser != "" && config.SentinelPassword == "":
		return react.InvalidField(ErrConfig, "sentinelPassword", "is required with sentinelUser")
	}
	if len(config.Addresses) == 0 {
		switch {
		case config.Cluster:
			return react.InvalidField(ErrConfig, "addresses", "are required with cluster")
		case config.MasterName != "":
			return react.InvalidField(ErrConfig, "addresses", "are required with masterName")
		case config.Host == "":
			return react.InvalidField(ErrConfig, "host", "is required without url or addresses")
		case config.Port == 0:
			return react.InvalidField(ErrConfig, "port", "must be positive")
		}
		return nil
	}
	switch {
	case config.Host != "" || config.Port != 0:
		return react.InvalidField(ErrConfig, "addresses", "give either addresses or host and port")
	case config.Cluster == (config.MasterName != ""):
		return react.InvalidField(ErrConfig, "cluster", "addresses need either cluster or masterName")
	case config.Cluster && config.Database != 0:
		return react.InvalidField(ErrConfig, "database", "must be 0 in cluster mode")
	}
	for _, address := range config.Addresses {
		if host, port, err := net.SplitHostPort(address); err != nil || host == "" || port == "" {
			return react.InvalidField(ErrConfig, "addresses", "must be host:port")
		}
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

// NewClient validates the configuration and builds a client that has not yet
// connected: a *goredis.Client for URL, Host and Port, or MasterName, and a
// *goredis.ClusterClient for Cluster. Commands honor their context's
// deadline. The caller owns the client and closes it.
func (config *Config) NewClient() (goredis.UniversalClient, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if config.URL != "" {
		options, err := goredis.ParseURL(config.URL)
		if err != nil {
			return nil, react.InvalidField(ErrConfig, "url", "must be a redis:// or rediss:// URL")
		}
		options.ContextTimeoutEnabled = true
		options.PoolSize = cmp.Or(config.PoolSize, options.PoolSize)
		options.MinIdleConns = cmp.Or(config.MinIdleConnections, options.MinIdleConns)
		options.MaxRetries = cmp.Or(config.MaxRetries, options.MaxRetries)
		options.DialTimeout = cmp.Or(config.DialTimeout.Value(), options.DialTimeout)
		options.ReadTimeout = cmp.Or(config.ReadTimeout.Value(), options.ReadTimeout)
		options.WriteTimeout = cmp.Or(config.WriteTimeout.Value(), options.WriteTimeout)
		return goredis.NewClient(options), nil
	}
	options := &goredis.UniversalOptions{
		Addrs:                 slices.Clone(config.Addresses),
		IsClusterMode:         config.Cluster,
		MasterName:            config.MasterName,
		SentinelUsername:      config.SentinelUser,
		SentinelPassword:      config.SentinelPassword,
		Username:              config.User,
		Password:              config.Password,
		DB:                    config.Database,
		ContextTimeoutEnabled: true,
		PoolSize:              config.PoolSize,
		MinIdleConns:          config.MinIdleConnections,
		MaxRetries:            config.MaxRetries,
		DialTimeout:           config.DialTimeout.Value(),
		ReadTimeout:           config.ReadTimeout.Value(),
		WriteTimeout:          config.WriteTimeout.Value(),
	}
	if len(options.Addrs) == 0 {
		options.Addrs = []string{net.JoinHostPort(config.Host, strconv.Itoa(int(config.Port)))}
	}
	if config.TLS {
		// An empty ServerName verifies each node against the host it dials.
		options.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: config.Host}
	}
	return goredis.NewUniversalClient(options), nil
}
