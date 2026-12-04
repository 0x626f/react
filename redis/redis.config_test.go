package redis

import (
	"errors"
	"testing"
	"time"

	"github.com/0x626f/react"
	goredis "github.com/redis/go-redis/v9"
)

func TestConfigValidate(t *testing.T) {
	valid := Config{Host: "cache", Port: 6379, User: "app", Password: "secret", Database: 2, TLS: true, PoolSize: 4, MinIdleConnections: 1, MaxRetries: -1}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, config := range map[string]Config{
		"url":      {URL: "rediss://app:secret@cache:6380/1"},
		"cluster":  {Addresses: []string{"a:7000", "b:7001"}, Cluster: true, User: "app", Password: "secret", TLS: true},
		"sentinel": {Addresses: []string{"s1:26379"}, MasterName: "primary", SentinelUser: "watch", SentinelPassword: "secret", Database: 3},
	} {
		if err := config.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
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
		"sentinelUser":       func(config *Config) { config.SentinelUser = "watch" },
	} {
		config := valid
		change(&config)
		assertInvalidField(t, config, field)
	}
}

func TestConfigRejectsSettingsTheConnectionFormWouldIgnore(t *testing.T) {
	url := Config{URL: "redis://cache:6379/0"}
	cluster := Config{Addresses: []string{"a:7000"}, Cluster: true}
	for _, test := range []struct {
		name   string
		base   Config
		change func(*Config)
		field  string
	}{
		{"url with tls", url, func(config *Config) { config.TLS = true }, "tls"},
		{"url with user", url, func(config *Config) { config.User = "app" }, "user"},
		{"url with password", url, func(config *Config) { config.Password = "secret" }, "password"},
		{"url with database", url, func(config *Config) { config.Database = 2 }, "database"},
		{"url with addresses", url, func(config *Config) { config.Addresses = []string{"a:1"} }, "url"},
		{"url with cluster", url, func(config *Config) { config.Cluster = true }, "cluster"},
		{"url with master name", url, func(config *Config) { config.MasterName = "primary" }, "masterName"},
		{"cluster with database", cluster, func(config *Config) { config.Database = 1 }, "database"},
		{"cluster with host", cluster, func(config *Config) { config.Host = "cache" }, "addresses"},
		{"cluster and sentinel", cluster, func(config *Config) { config.MasterName = "primary" }, "cluster"},
		{"addresses without a mode", cluster, func(config *Config) { config.Cluster = false }, "cluster"},
		{"address without a port", cluster, func(config *Config) { config.Addresses = []string{"a"} }, "addresses"},
		{"cluster without addresses", cluster, func(config *Config) { config.Addresses = nil }, "addresses"},
		{"sentinel user without password", Config{Addresses: []string{"s:26379"}, MasterName: "m"}, func(config *Config) { config.SentinelUser = "watch" }, "sentinelPassword"},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := test.base
			test.change(&config)
			assertInvalidField(t, config, test.field)
		})
	}
	if err := (*Config)(nil).Validate(); !errors.Is(err, ErrConfig) {
		t.Fatalf("nil config: %v, want ErrConfig", err)
	}
}

func assertInvalidField(t *testing.T, config Config, field string) {
	t.Helper()
	err := config.Validate()
	invalid, ok := errors.AsType[*react.FieldError](err)
	if !errors.Is(err, ErrConfig) || !ok || invalid.Field != field {
		t.Errorf("Validate(%+v) = %v, want ErrConfig naming %s", config, err, field)
	}
}

func TestNewClientAppliesTheExplicitSettings(t *testing.T) {
	client, err := (&Config{Host: "cache", Port: 6380, User: "app", Password: "secret", Database: 3, TLS: true, PoolSize: 4, MaxRetries: -1, ReadTimeout: react.Duration(2 * time.Second)}).NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	single, ok := client.(*goredis.Client)
	if !ok {
		t.Fatalf("host and port built %T, want *goredis.Client", client)
	}
	// The client resolves MaxRetries -1, which disables retries, to 0.
	options := single.Options()
	if options.Addr != "cache:6380" || options.DB != 3 || options.TLSConfig == nil || options.TLSConfig.ServerName != "cache" || options.PoolSize != 4 || options.MaxRetries != 0 || options.ReadTimeout != 2*time.Second || !options.ContextTimeoutEnabled {
		t.Fatalf("options %+v", options)
	}

	fromURL, err := (&Config{URL: "rediss://cache:6380/1", PoolSize: 2}).NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer fromURL.Close()
	if options := fromURL.(*goredis.Client).Options(); options.TLSConfig == nil || options.DB != 1 || options.PoolSize != 2 || !options.ContextTimeoutEnabled {
		t.Fatalf("url options %+v", options)
	}
}

func TestNewClientBuildsClusterAndSentinelClients(t *testing.T) {
	cluster, err := (&Config{Addresses: []string{"a:7000"}, Cluster: true, TLS: true}).NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	clustered, ok := cluster.(*goredis.ClusterClient)
	if !ok {
		t.Fatalf("cluster built %T, want *goredis.ClusterClient", cluster)
	}
	if options := clustered.Options(); len(options.Addrs) != 1 || options.TLSConfig == nil || options.TLSConfig.ServerName != "" || !options.ContextTimeoutEnabled {
		t.Fatalf("cluster options %+v: want the address and per-node TLS verification", options)
	}

	sentinel, err := (&Config{Addresses: []string{"s1:26379", "s2:26379"}, MasterName: "primary", Database: 2}).NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer sentinel.Close()
	failover, ok := sentinel.(*goredis.Client)
	if !ok || failover.Options().DB != 2 {
		t.Fatalf("sentinel built %T, want a *goredis.Client on database 2", sentinel)
	}
	if _, err = (&Config{URL: "redis://cache", TLS: true}).NewClient(); !errors.Is(err, ErrConfig) {
		t.Fatalf("NewClient of an invalid config = %v, want ErrConfig", err)
	}
}
