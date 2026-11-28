package postgres

import (
	"errors"
	"testing"
	"time"

	"github.com/0x626f/react"
)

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
