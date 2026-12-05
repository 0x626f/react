package postgres

import (
	"strings"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/pgxext"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/jackc/pgx/v5/pgxpool"
)

func container(t *testing.T, config *Config, logger react.ILogger, modules ...*gioc.Module) *gioc.Container {
	t.Helper()
	values := gioc.NewModule("PostgresTestConfig").Global().Provide(
		ProvideConfig(config),
		gioc.ValueProvider(react.LoggerToken, logger, true),
		application.ProvideConfig(application.Config().WithName("test")),
	)
	built := gioc.NewContainer()
	if err := built.AddModules(append([]*gioc.Module{values, application.Register(nil)}, modules...)...); err != nil {
		t.Fatal(err)
	}
	if err := built.Run(); err != nil {
		t.Fatal(err)
	}
	return built
}

func TestWithoutConfigTheApplicationRunsWithoutPostgres(t *testing.T) {
	type repository struct{}
	token := "PostgresTestRepository"
	built := container(t, nil, &recordingLogger{}, Register(Options().WithRepositories(Repository(token, func(*pgxext.DataSource) *repository { return &repository{} }))))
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
	if Register(nil) == Register(nil) {
		t.Fatal("Register returned a shared module")
	}
}

func TestAFailedConnectionIsLoggedWithoutCredentials(t *testing.T) {
	logger := &recordingLogger{}
	config := &Config{Host: "127.0.0.1", Port: 1, Database: "app", User: "app", Password: "top-secret", SSLMode: "disable", ConnectTimeout: react.Duration(time.Second)}
	values := gioc.NewModule("PostgresTestConfig").Global().Provide(
		ProvideConfig(config),
		gioc.ValueProvider[react.ILogger](react.LoggerToken, logger, true),
		application.ProvideConfig(application.Config().WithName("test")),
	)
	built := gioc.NewContainer()
	if err := built.AddModules(values, application.Register(nil), Register(nil)); err != nil {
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
