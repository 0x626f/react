package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/lease"
	"github.com/0x626f/react/observability"
	"github.com/alicebob/miniredis/v2"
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
	valid := Config{Host: "cache", Port: 6379, User: "app", Password: "secret", Database: 2, TLS: true, PoolSize: 4, MinIdleConnections: 1, MaxRetries: -1}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (&Config{URL: "rediss://app:secret@cache:6380/1"}).Validate(); err != nil {
		t.Fatal(err)
	}
	for field, change := range map[string]func(*Config){
		"url":                func(config *Config) { config.URL = "redis://cache" },
		"host":               func(config *Config) { config.Host = "" },
		"port":               func(config *Config) { config.Port = 0 },
		"password":           func(config *Config) { config.Password = "" },
		"database":           func(config *Config) { config.Database = -1 },
		"poolSize":           func(config *Config) { config.PoolSize = -1 },
		"minIdleConnections": func(config *Config) { config.MinIdleConnections = 5 },
		"maxRetries":         func(config *Config) { config.MaxRetries = -2 },
		"readTimeout":        func(config *Config) { config.ReadTimeout = -1 },
	} {
		config := valid
		change(&config)
		err := config.Validate()
		var invalid *react.FieldError
		if !errors.Is(err, ErrConfig) || !errors.As(err, &invalid) || invalid.Field != field {
			t.Errorf("%s: %v", field, err)
		}
	}
}

func TestOptionsApplyTheExplicitSettings(t *testing.T) {
	options, err := (&Config{Host: "cache", Port: 6380, User: "app", Password: "secret", Database: 3, TLS: true, PoolSize: 4, MaxRetries: -1, ReadTimeout: react.Duration(2 * time.Second)}).Options()
	if err != nil {
		t.Fatal(err)
	}
	if options.Addr != "cache:6380" || options.DB != 3 || options.TLSConfig == nil || options.TLSConfig.ServerName != "cache" || options.PoolSize != 4 || options.MaxRetries != -1 || options.ReadTimeout != 2*time.Second || !options.ContextTimeoutEnabled {
		t.Fatalf("options %+v", options)
	}
	fromURL, err := (&Config{URL: "rediss://cache:6380/1", PoolSize: 2}).Options()
	if err != nil || fromURL.TLSConfig == nil || fromURL.DB != 1 || fromURL.PoolSize != 2 {
		t.Fatalf("url options %+v: %v", fromURL, err)
	}
}

func build(t *testing.T, config *Config, logger react.ILogger, modules ...*gioc.Module) (*gioc.Container, error) {
	t.Helper()
	id := "instance-a"
	values := gioc.NewModule("RedisTestConfig").Global().Provide(
		ProvideConfig(config),
		gioc.ValueProvider(react.LoggerToken, logger, true),
		gioc.ValueProvider(react.ApplicationNameToken, "pricing", true),
		gioc.ValueProvider(react.ApplicationIdToken, &id, true),
		gioc.ValueProvider(react.ApplicationTagToken, (*string)(nil), true),
	)
	container := gioc.NewContainer()
	lifetime := application.ContextModule(application.ContextConfig{EnableShutDownHooks: true})
	if err := container.AddModules(append([]*gioc.Module{values, lifetime, observability.ServiceModule(observability.Config{})}, modules...)...); err != nil {
		t.Fatal(err)
	}
	return container, container.Run()
}

func TestWithoutConfigTheApplicationRunsWithoutRedis(t *testing.T) {
	key := func(name string) (string, error) { return "app:lease:" + name, nil }
	container, err := build(t, nil, &recordingLogger{}, ForFeature(Leases), lease.Module(lease.Config[string]{Key: key}))
	if err != nil {
		t.Fatal(err)
	}
	if service, err := gioc.Get[*Service](container, ServiceToken); err != nil || service != nil {
		t.Fatalf("service %v: %v", service, err)
	}
	registry, err := gioc.Get[*lease.Registry[string]](container, react.LeaseRegistryToken)
	if err != nil || registry != nil {
		t.Fatalf("registry %v: %v", registry, err)
	}
	if Module() == Module() {
		t.Fatal("Module returned a shared module")
	}
}

func TestServiceProbesAndLogsAFailedConnection(t *testing.T) {
	server := miniredis.RunT(t)
	host, port, _ := strings.Cut(server.Addr(), ":")
	number, _ := strconv.Atoi(port)
	container, err := build(t, &Config{Host: host, Port: uint16(number)}, &recordingLogger{}, Module())
	if err != nil {
		t.Fatal(err)
	}
	service, err := gioc.Get[*Service](container, ServiceToken)
	if err != nil || service.Probe(context.Background()) != nil {
		t.Fatalf("service %v: %v", service, err)
	}
	var checker react.IHealthChecker = service
	server.Close()
	if checker.Probe(context.Background()) == nil {
		t.Fatal("a stopped server was healthy")
	}

	logger := &recordingLogger{}
	if _, err = build(t, &Config{Host: "127.0.0.1", Port: 1, Password: "top-secret", ConnectTimeout: react.Duration(time.Second)}, logger, Module()); err == nil {
		t.Fatal("an unreachable server was accepted")
	}
	logged := logger.logged()
	if len(logged) != 1 || !strings.Contains(logged[0], "Redis connection failed") || strings.Contains(logged[0], "top-secret") {
		t.Fatalf("logged %v", logged)
	}
}
