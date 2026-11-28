package redis

import (
	"errors"
	"testing"
	"time"

	"github.com/0x626f/react"
)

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
