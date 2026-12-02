package redis

import (
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/lease"
	"github.com/0x626f/react/observability"
)

func build(t *testing.T, config *Config, logger react.ILogger, modules ...*gioc.Module) (*gioc.Container, error) {
	t.Helper()
	id := "instance-a"
	values := gioc.NewModule("RedisTestConfig").Global().Provide(
		ProvideConfig(config),
		gioc.ValueProvider(react.LoggerToken, logger, true),
		gioc.ValueProvider(react.ApplicationIdToken, &id, true),
		gioc.ValueProvider(react.ApplicationTagToken, (*string)(nil), true),
	)
	container := gioc.NewContainer()
	lifetime := application.Register(application.NewOptions().WithName("pricing"))
	if err := container.AddModules(append([]*gioc.Module{values, lifetime, observability.ServiceModule()}, modules...)...); err != nil {
		t.Fatal(err)
	}
	return container, container.Run()
}

func TestWithoutConfigTheApplicationRunsWithoutRedis(t *testing.T) {
	key := func(name string) (string, error) { return "app:lease:" + name, nil }
	container, err := build(t, nil, &recordingLogger{}, ForFeature(Leases), lease.Register(lease.NewOptions[string]().WithKey(key)))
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
