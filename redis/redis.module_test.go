package redis

import (
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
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
		application.ProvideConfig(application.Config().WithName("pricing")),
		observability.ProvideConfig(observability.Config()),
	)
	container := gioc.NewContainer()
	if err := container.AddModules(append([]*gioc.Module{values, application.Register(nil), observability.Register()}, modules...)...); err != nil {
		t.Fatal(err)
	}
	return container, container.Run()
}

func TestWithoutConfigTheApplicationRunsWithoutRedis(t *testing.T) {
	container, err := build(t, nil, &recordingLogger{}, Register(nil))
	if err != nil {
		t.Fatal(err)
	}
	if service, err := gioc.Get[*Service](container, ServiceToken); err != nil || service != nil {
		t.Fatalf("service %v: %v", service, err)
	}
	if Register(nil) == Register(nil) {
		t.Fatal("Register returned a shared module")
	}
}

func TestStreamsServiceIsProvidedOnlyWhenEnabled(t *testing.T) {
	streams := StreamsConfig{}
	extra := gioc.NewModule("RedisStreamsConfig").Global().Provide(ProvideStreamsConfig(&streams))
	for name, options := range map[string]*RegisterOptions{"enabled": Options().WithStreams(true), "disabled": Options()} {
		t.Run(name, func(t *testing.T) {
			container, err := build(t, nil, &recordingLogger{}, extra, Register(options))
			if err != nil {
				t.Fatal(err)
			}
			_, err = gioc.Get[*StreamsService](container, StreamsServiceToken)
			if (err == nil) != (name == "enabled") {
				t.Fatalf("resolving the streams service with %s streams: %v", name, err)
			}
		})
	}
}

func TestRegisterDoesNotAliasItsOptions(t *testing.T) {
	streams := StreamsConfig{}
	extra := gioc.NewModule("RedisStreamsConfig").Global().Provide(ProvideStreamsConfig(&streams))
	options := Options().WithStreams(true)
	module := Register(options)
	options.WithStreams(false)
	container, err := build(t, nil, &recordingLogger{}, extra, module)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = gioc.Get[*StreamsService](container, StreamsServiceToken); err != nil {
		t.Fatalf("the module followed the options changed after Register: %v", err)
	}
}
