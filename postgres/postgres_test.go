package postgres

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/pgxext"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/jackc/pgx/v5/pgxpool"
)

// recordingLogger is a react.ILogger that keeps error records.
type recordingLogger struct {
	mu     sync.Mutex
	errors []string
}

func (logger *recordingLogger) record(msg string, args ...any) {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	logger.errors = append(logger.errors, fmt.Sprintf(msg, args...))
}
func (logger *recordingLogger) Log(string, ...any)            {}
func (logger *recordingLogger) Trace(string, ...any)          {}
func (logger *recordingLogger) Debug(string, ...any)          {}
func (logger *recordingLogger) Info(string, ...any)           {}
func (logger *recordingLogger) Warning(string, ...any)        {}
func (logger *recordingLogger) Error(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) Fatal(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) Panic(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) logged() []string {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	return append([]string(nil), logger.errors...)
}

func TestConfigValidate(t *testing.T) {
	valid := Config{Host: "db", Port: 5432, Database: "app", User: "app", Password: "secret", SSLMode: "verify-full", MaxConnections: 8, MinConnections: 2}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (&Config{URL: "postgres://app:secret@db:5432/app"}).Validate(); err != nil {
		t.Fatal(err)
	}
	for field, change := range map[string]func(*Config){
		"url":                   func(config *Config) { config.URL = "postgres://db/app" },
		"host":                  func(config *Config) { config.Host = "" },
		"port":                  func(config *Config) { config.Port = 0 },
		"database":              func(config *Config) { config.Database = "" },
		"user":                  func(config *Config) { config.User = "" },
		"sslMode":               func(config *Config) { config.SSLMode = "sometimes" },
		"maxConnections":        func(config *Config) { config.MaxConnections = -1 },
		"minConnections":        func(config *Config) { config.MinConnections = 9 },
		"maxConnectionLifetime": func(config *Config) { config.MaxConnectionLifetime = -1 },
		"connectTimeout":        func(config *Config) { config.ConnectTimeout = -1 },
	} {
		config := valid
		change(&config)
		err := config.Validate()
		var invalid *react.FieldError
		if !errors.Is(err, ErrConfig) || !errors.As(err, &invalid) || invalid.Field != field {
			t.Errorf("%s: %v", field, err)
		}
	}
	if err := (*Config)(nil).Validate(); !errors.Is(err, ErrConfig) {
		t.Fatal(err)
	}
}

func TestPoolConfigKeepsCredentialsOutOfTheURL(t *testing.T) {
	config := Config{Host: "db", Port: 5433, Database: "app", User: "app", Password: "p@ss/word", SSLMode: "disable", MaxConnections: 8, MinConnections: 2, MaxConnectionLifetime: react.Duration(time.Hour), ConnectTimeout: react.Duration(5 * time.Second)}
	built, err := config.PoolConfig()
	if err != nil {
		t.Fatal(err)
	}
	conn := built.ConnConfig
	if conn.Host != "db" || conn.Port != 5433 || conn.Database != "app" || conn.User != "app" || conn.Password != "p@ss/word" || conn.TLSConfig != nil {
		t.Fatalf("conn config %+v", conn)
	}
	if built.MaxConns != 8 || built.MinConns != 2 || built.MaxConnLifetime != time.Hour || conn.ConnectTimeout != 5*time.Second {
		t.Fatalf("pool config %+v", built.Config)
	}
	fromURL, err := (&Config{URL: "postgres://app:secret@db:5432/app?pool_max_conns=3"}).PoolConfig()
	if err != nil || fromURL.MaxConns != 3 || fromURL.ConnConfig.ConnectTimeout != DefaultConnectTimeout {
		t.Fatalf("url config %v: %v", fromURL, err)
	}
}

func container(t *testing.T, config *Config, logger react.ILogger, modules ...*gioc.Module) *gioc.Container {
	t.Helper()
	values := gioc.NewModule("PostgresTestConfig").Global().Provide(
		ProvideConfig(config),
		gioc.ValueProvider(react.LoggerToken, logger, true),
	)
	built := gioc.NewContainer()
	if err := built.AddModules(append([]*gioc.Module{values, application.ContextModule(application.ContextConfig{EnableShutDownHooks: true})}, modules...)...); err != nil {
		t.Fatal(err)
	}
	if err := built.Run(); err != nil {
		t.Fatal(err)
	}
	return built
}

func TestWithoutConfigTheApplicationRunsWithoutPostgres(t *testing.T) {
	type repository struct{}
	token := gioc.NewToken("PostgresTestRepository")
	built := container(t, nil, &recordingLogger{}, ForRepositories(Repository(token, func(*pgxext.DataSource) *repository { return &repository{} })))
	dataSource, err := gioc.Get[*pgxext.DataSource](built, DataSourceToken)
	if err != nil || dataSource != nil {
		t.Fatalf("data source %v: %v", dataSource, err)
	}
	pool, err := gioc.Get[*pgxpool.Pool](built, PoolToken)
	if err != nil || pool != nil {
		t.Fatalf("pool %v: %v", pool, err)
	}
	if value, err := gioc.Get[*repository](built, token); err != nil || value != nil {
		t.Fatalf("repository %v: %v", value, err)
	}
	if Module() == Module() {
		t.Fatal("Module returned a shared module")
	}
}

func TestAFailedConnectionIsLoggedWithoutCredentials(t *testing.T) {
	logger := &recordingLogger{}
	config := &Config{Host: "127.0.0.1", Port: 1, Database: "app", User: "app", Password: "top-secret", SSLMode: "disable", ConnectTimeout: react.Duration(time.Second)}
	values := gioc.NewModule("PostgresTestConfig").Global().Provide(ProvideConfig(config), gioc.ValueProvider[react.ILogger](react.LoggerToken, logger, true))
	built := gioc.NewContainer()
	if err := built.AddModules(values, application.ContextModule(application.ContextConfig{}), Module()); err != nil {
		t.Fatal(err)
	}
	if err := built.Run(); err == nil {
		t.Fatal("an unreachable server was accepted")
	}
	logged := logger.logged()
	if len(logged) != 1 || !strings.Contains(logged[0], "PostgreSQL connection failed") || strings.Contains(logged[0], "top-secret") {
		t.Fatalf("logged %v", logged)
	}
}
