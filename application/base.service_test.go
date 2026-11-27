package application

import (
	"testing"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/observability"
)

type baseFixture struct{ BaseService }

func TestBaseServiceGetsItsOwnObservabilityOverItsLogger(t *testing.T) {
	logger := author.New(author.Config{Level: author.DEBUG})
	values := gioc.NewModule("BaseServiceValues").Global().Provide(
		gioc.ValueProvider[react.ILogger](react.LoggerToken, logger, true),
		gioc.ValueProvider(react.ApplicationNameToken, "pricing", true),
		gioc.ValueProvider(react.ApplicationIdToken, (*string)(nil), true),
	)
	token := gioc.NewToken("BaseFixture")
	fixture := gioc.NewModule("BaseFixture").Provide(gioc.FactoryProvider(token, gioc.NewFactory(InjectFromBase(), gioc.Singleton, func(injections gioc.Injections) (*baseFixture, error) {
		service := &baseFixture{}
		service.Bootstrap(token, injections)
		return service, nil
	}), true))
	container := gioc.NewContainer()
	if err := container.AddModules(values, ContextModule(ContextConfig{EnableShutDownHooks: true}), observability.ServiceModule(observability.Config{}), fixture); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	service, err := gioc.Get[*baseFixture](container, token, fixture)
	if err != nil {
		t.Fatal(err)
	}
	if service.Observability == nil || service.Observability.Logger() != logger || service.Observability.Identity().Name != "pricing" || !service.Observability.Tracing() {
		t.Fatalf("observability %+v", service.Observability)
	}
	if service.Lifecycle == nil || service.Logger != logger || service.Ctx == nil {
		t.Fatal("lifecycle, logger or context not resolved")
	}
	service.Lifecycle.Shutdown()
	if service.Ctx.Err() == nil {
		t.Fatal("the service context outlived the application")
	}
}
