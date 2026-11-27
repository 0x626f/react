package observability

import (
	"context"
	"errors"
	"testing"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
)

func TestReactIntegrationApplicationConfigAndLogger(t *testing.T) {
	configModule := gioc.NewModule("ReactIntegrationConfig").Global().Provide(
		gioc.ValueProvider(react.LoggerConfigToken, &LoggerConfig{Level: author.NONE}, true),
	)
	container := gioc.NewContainer()
	if err := container.AddModules(
		configModule,
		application.ContextModule(application.ContextConfig{Parent: context.Background(), EnableShutDownHooks: true}),
		LoggerModule(),
	); err != nil {
		t.Fatalf("add modules: %v", err)
	}
	if err := container.Run(); err != nil {
		t.Fatalf("run container: %v", err)
	}
	lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
	if err != nil {
		t.Fatalf("resolve application lifecycle: %v", err)
	}
	logger, err := gioc.Get[react.ILogger](container, react.LoggerToken)
	if err != nil || logger == nil {
		t.Fatalf("resolve logger: %v", err)
	}
	derived, cancel := lifecycle.DeriveContext()
	defer cancel()
	lifecycle.Shutdown()
	if derived.Err() == nil {
		t.Fatal("application shutdown did not cancel a derived service context")
	}
}

func TestModuleProvidesAnIdentityTaggedServicePerConsumer(t *testing.T) {
	id := "instance-a"
	identity := gioc.NewModule("ObservabilityIdentity").Global().Provide(
		gioc.ValueProvider(react.LoggerConfigToken, &LoggerConfig{Level: author.INFO}, true),
		gioc.ValueProvider(react.ApplicationNameToken, "pricing", true),
		gioc.ValueProvider(react.ApplicationIdToken, &id, true),
	)
	var traced []string
	container := gioc.NewContainer()
	if err := container.AddModules(identity, Module(Config{ErrorFields: func(record *author.JsonLogRecord, err error) *author.JsonLogRecord {
		traced = append(traced, err.Error())
		return record
	}})); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	first, err := gioc.Get[*Service](container, react.ObservabilityServiceToken)
	if err != nil {
		t.Fatal(err)
	}
	second, err := gioc.Get[*Service](container, react.ObservabilityServiceToken)
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("consumers share one service")
	}
	if got := first.Identity(); got.Name != "pricing" || got.ID == nil || *got.ID != id {
		t.Fatalf("identity %+v", got)
	}
	if first.Info("component", "event") == nil || first.Debug("component", "event") != nil || first.Tracing() {
		t.Fatal("an INFO logger must write info records and skip debug ones")
	}
	debug := author.New(author.Config{Level: author.DEBUG})
	first.UseLogger(debug)
	if first.Debug("component", "event") == nil || second.Tracing() {
		t.Fatal("UseLogger must change only its own instance")
	}
	if fork := first.Fork(); fork.Logger() != debug || fork == first {
		t.Fatal("Fork must copy the current logger")
	}
	first.UseLogger(nil)
	if first.Tracing() {
		t.Fatal("UseLogger(nil) must restore the application logger")
	}
	first.TraceError(first.Info("component", "event"), errors.New("boom"))
	if first.TraceError(nil, errors.New("ignored")) != nil || len(traced) != 1 || traced[0] != "boom" {
		t.Fatalf("traced %v", traced)
	}
	if Millis(1500000) != "1.500" {
		t.Fatalf("millis %s", Millis(1500000))
	}
}

func TestNewServiceRequiresANameAndAnAuthorLogger(t *testing.T) {
	build := func(name string, logger react.ILogger) error {
		_, err := NewService(gioc.Injections{
			{Token: react.ApplicationNameToken, Instance: name},
			{Token: react.ApplicationIdToken, Instance: (*string)(nil)},
			{Token: react.LoggerToken, Instance: logger},
			{Token: react.ObservabilityConfigToken, Instance: (*Config)(nil)},
		})
		return err
	}
	if build("", author.New(author.Config{})) == nil {
		t.Fatal("missing name accepted")
	}
	if build("pricing", nil) == nil {
		t.Fatal("missing logger accepted")
	}
	if err := build("pricing", author.New(author.Config{})); err != nil {
		t.Fatal(err)
	}
}
