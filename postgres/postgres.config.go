package postgres

import (
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/pgxext"
	"github.com/0x626f/react"
)

// ConfigToken resolves the *Config; a nil config means the application runs
// without PostgreSQL.
var ConfigToken = "PostgresConfig" // #nosec G101 -- a container token, not a credential.

// DefaultConnectTimeout bounds opening the pool and its first ping when
// Config.ConnectTimeout is zero.
const DefaultConnectTimeout = 30 * time.Second

func ProvideConfig(config *Config) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}

// Config is the PostgreSQL server and its pool. Give either URL (credentials
// included) or the server fields (Host, Port, Database, User, Password);
// SSLMode applies to both. Pool sizes and lifetimes left at zero keep pgx's
// defaults (or the URL's pool_* parameters). The session timeouts left at
// zero keep the server's settings (or the URL's parameters of the same name).
type Config struct {
	URL string `env:"POSTGRES_URL" json:"url,omitempty" yaml:"url,omitempty" toml:"url,omitempty"`

	Host     string `env:"POSTGRES_HOST" json:"host,omitempty" yaml:"host,omitempty" toml:"host,omitempty"`
	Port     uint16 `env:"POSTGRES_PORT" json:"port,omitempty" yaml:"port,omitempty" toml:"port,omitempty"`
	Database string `env:"POSTGRES_DATABASE" json:"database,omitempty" yaml:"database,omitempty" toml:"database,omitempty"`
	User     string `env:"POSTGRES_USER" json:"user,omitempty" yaml:"user,omitempty" toml:"user,omitempty"`
	Password string `env:"POSTGRES_PASSWORD" json:"password,omitempty" yaml:"password,omitempty" toml:"password,omitempty"`
	// SSLMode is disable, allow, prefer, require, verify-ca or verify-full;
	// pgx's default (prefer) when empty.
	SSLMode string `env:"POSTGRES_SSL_MODE" json:"sslMode,omitempty" yaml:"sslMode,omitempty" toml:"sslMode,omitempty"`

	MaxConnections int32 `env:"POSTGRES_MAX_CONNECTIONS" json:"maxConnections,omitempty" yaml:"maxConnections,omitempty" toml:"maxConnections,omitempty"`
	MinConnections int32 `env:"POSTGRES_MIN_CONNECTIONS" json:"minConnections,omitempty" yaml:"minConnections,omitempty" toml:"minConnections,omitempty"`
	// MaxConnectionLifetime closes a connection after it has lived this long.
	MaxConnectionLifetime react.Duration `env:"POSTGRES_MAX_CONNECTION_LIFETIME" json:"maxConnectionLifetime,omitempty" yaml:"maxConnectionLifetime,omitempty" toml:"maxConnectionLifetime,omitempty"`
	// MaxConnectionIdleTime closes a connection idle for this long.
	MaxConnectionIdleTime react.Duration `env:"POSTGRES_MAX_CONNECTION_IDLE_TIME" json:"maxConnectionIdleTime,omitempty" yaml:"maxConnectionIdleTime,omitempty" toml:"maxConnectionIdleTime,omitempty"`
	// HealthCheckPeriod is how often idle connections are checked.
	HealthCheckPeriod react.Duration `env:"POSTGRES_HEALTH_CHECK_PERIOD" json:"healthCheckPeriod,omitempty" yaml:"healthCheckPeriod,omitempty" toml:"healthCheckPeriod,omitempty"`
	// ConnectTimeout bounds opening the pool and its first ping;
	// DefaultConnectTimeout when zero.
	ConnectTimeout react.Duration `env:"POSTGRES_CONNECT_TIMEOUT" json:"connectTimeout,omitempty" yaml:"connectTimeout,omitempty" toml:"connectTimeout,omitempty"`
	// StatementTimeout makes the server cancel any statement of a pooled
	// connection that runs longer (statement_timeout), whatever the caller's
	// context. Zero keeps the server's setting, which by default is no limit.
	// At least one millisecond when set.
	StatementTimeout react.Duration `env:"POSTGRES_STATEMENT_TIMEOUT" json:"statementTimeout,omitempty" yaml:"statementTimeout,omitempty" toml:"statementTimeout,omitempty"`
	// IdleInTransactionTimeout makes the server end a session that stays idle
	// inside an open transaction for longer
	// (idle_in_transaction_session_timeout), releasing its locks. Zero keeps
	// the server's setting, which by default is no limit. At least one
	// millisecond when set.
	IdleInTransactionTimeout react.Duration `env:"POSTGRES_IDLE_IN_TRANSACTION_TIMEOUT" json:"idleInTransactionTimeout,omitempty" yaml:"idleInTransactionTimeout,omitempty" toml:"idleInTransactionTimeout,omitempty"`
}

var sslModes = map[string]bool{"": true, "disable": true, "allow": true, "prefer": true, "require": true, "verify-ca": true, "verify-full": true}

// Validate checks the configuration without contacting the server.
func (config *Config) Validate() error {
	if config == nil {
		return react.InvalidField(ErrConfig, "postgres", "configuration is required")
	}
	if config.URL != "" {
		switch {
		case config.Host != "" || config.Port != 0 || config.Database != "":
			return react.InvalidField(ErrConfig, "url", "give either url or host, port and database")
		case config.User != "":
			return react.InvalidField(ErrConfig, "user", "must be part of url")
		case config.Password != "":
			return react.InvalidField(ErrConfig, "password", "must be part of url")
		}
		if _, err := pgxext.NewConfig().WithURL(config.URL); err != nil {
			return react.InvalidField(ErrConfig, "url", "must be a PostgreSQL connection URL")
		}
	} else {
		switch {
		case config.Host == "":
			return react.InvalidField(ErrConfig, "host", "is required without url")
		case config.Port == 0:
			return react.InvalidField(ErrConfig, "port", "must be positive")
		case config.Database == "":
			return react.InvalidField(ErrConfig, "database", "is required without url")
		case config.User == "":
			return react.InvalidField(ErrConfig, "user", "is required without url")
		}
	}
	if !sslModes[config.SSLMode] {
		return react.InvalidField(ErrConfig, "sslMode", "must be disable, allow, prefer, require, verify-ca or verify-full")
	}
	switch {
	case config.MaxConnections < 0:
		return react.InvalidField(ErrConfig, "maxConnections", "must not be negative")
	case config.MinConnections < 0 || config.MaxConnections > 0 && config.MinConnections > config.MaxConnections:
		return react.InvalidField(ErrConfig, "minConnections", "must be from 0 to maxConnections")
	case config.MaxConnectionLifetime < 0:
		return react.InvalidField(ErrConfig, "maxConnectionLifetime", "must not be negative")
	case config.MaxConnectionIdleTime < 0:
		return react.InvalidField(ErrConfig, "maxConnectionIdleTime", "must not be negative")
	case config.HealthCheckPeriod < 0:
		return react.InvalidField(ErrConfig, "healthCheckPeriod", "must not be negative")
	case config.ConnectTimeout < 0:
		return react.InvalidField(ErrConfig, "connectTimeout", "must not be negative")
	case config.StatementTimeout < 0 || config.StatementTimeout > 0 && config.StatementTimeout.Value() < time.Millisecond:
		return react.InvalidField(ErrConfig, "statementTimeout", "must be zero or at least one millisecond")
	case config.IdleInTransactionTimeout < 0 || config.IdleInTransactionTimeout > 0 && config.IdleInTransactionTimeout.Value() < time.Millisecond:
		return react.InvalidField(ErrConfig, "idleInTransactionTimeout", "must be zero or at least one millisecond")
	}
	return nil
}

// Connect is the time opening the pool and its first ping may take.
func (config *Config) Connect() time.Duration {
	if config.ConnectTimeout > 0 {
		return config.ConnectTimeout.Value()
	}
	return DefaultConnectTimeout
}

// PoolConfig validates the configuration and builds the pgxext pool
// configuration. Credentials are set on the parsed configuration, never
// written into a URL.
func (config *Config) PoolConfig() (*pgxext.Config, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	raw := config.URL
	if raw == "" {
		target := url.URL{Scheme: "postgres", Host: net.JoinHostPort(config.Host, strconv.Itoa(int(config.Port))), Path: "/" + config.Database}
		if config.SSLMode != "" {
			target.RawQuery = url.Values{"sslmode": []string{config.SSLMode}}.Encode()
		}
		raw = target.String()
	}
	built, err := pgxext.NewConfig().WithURL(raw)
	if err != nil {
		return nil, react.InvalidField(ErrConfig, "url", "must be a PostgreSQL connection URL")
	}
	if config.URL == "" {
		built.ConnConfig.User, built.ConnConfig.Password = config.User, config.Password
	} else if config.SSLMode != "" {
		built.WithSSLMode(config.SSLMode)
	}
	if config.MaxConnections > 0 {
		built.WithMaxConns(config.MaxConnections)
	}
	if config.MinConnections > 0 {
		built.WithMinConns(config.MinConnections)
	}
	if value := config.MaxConnectionLifetime.Value(); value > 0 {
		built.WithMaxConnLifetime(value)
	}
	if value := config.MaxConnectionIdleTime.Value(); value > 0 {
		built.WithMaxConnIdleTime(value)
	}
	if value := config.HealthCheckPeriod.Value(); value > 0 {
		built.WithHealthCheckPeriod(value)
	}
	built.WithConnectTimeout(config.Connect())
	if value := config.StatementTimeout.Value(); value > 0 {
		built.ConnConfig.RuntimeParams["statement_timeout"] = strconv.FormatInt(value.Milliseconds(), 10)
	}
	if value := config.IdleInTransactionTimeout.Value(); value > 0 {
		built.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = strconv.FormatInt(value.Milliseconds(), 10)
	}
	return built, nil
}
