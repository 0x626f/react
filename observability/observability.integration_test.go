package observability_test

import (
	"context"
	"errors"
	"testing"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
)

func TestReactIntegrationApplicationConfigAndLogger(t *testing.T) {
	configModule := gioc.NewModule("ReactIntegrationConfig").Global().Provide(
		gioc.ValueProvider(react.LoggerConfigToken, &observability.LoggerConfig{Level: author.NONE}, true),
	)
	container := gioc.NewContainer()
	if err := container.AddModules(
		configModule,
		application.ContextModule(application.ContextConfig{Parent: context.Background(), EnableShutDownHooks: true}),
		observability.LoggerModule(),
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
		gioc.ValueProvider(react.LoggerConfigToken, &observability.LoggerConfig{Level: author.INFO}, true),
		gioc.ValueProvider(react.ApplicationNameToken, "pricing", true),
		gioc.ValueProvider(react.ApplicationIdToken, &id, true),
	)
	var traced []string
	container := gioc.NewContainer()
	if err := container.AddModules(identity, observability.Module(observability.Config{ErrorFields: func(record *author.JsonLogRecord, err error) *author.JsonLogRecord {
		traced = append(traced, err.Error())
		return record
	}})); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	first, err := gioc.Get[*observability.Service](container, react.ObservabilityServiceToken)
	if err != nil {
		t.Fatal(err)
	}
	second, err := gioc.Get[*observability.Service](container, react.ObservabilityServiceToken)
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
	if observability.Millis(1500000) != "1.500" {
		t.Fatalf("millis %s", observability.Millis(1500000))
	}
}

func TestNewServiceRequiresANameAndALogger(t *testing.T) {
	build := func(name string, logger react.ILogger) error {
		_, err := observability.NewService(gioc.Injections{
			{Token: react.ApplicationNameToken, Instance: name},
			{Token: react.ApplicationIdToken, Instance: (*string)(nil)},
			{Token: react.LoggerToken, Instance: logger},
			{Token: react.ObservabilityConfigToken, Instance: (*observability.Config)(nil)},
		})
		return err
	}
	if build("", author.New(author.Config{})) == nil {
		t.Fatal("missing name accepted")
	}
	if build("pricing", nil) == nil {
		t.Fatal("missing logger accepted")
	}
	plain, err := observability.NewService(gioc.Injections{
		{Token: react.ApplicationNameToken, Instance: "pricing"},
		{Token: react.ApplicationIdToken, Instance: (*string)(nil)},
		{Token: react.LoggerToken, Instance: react.ILogger(silentLogger{})},
		{Token: react.ObservabilityConfigToken, Instance: (*observability.Config)(nil)},
	})
	if err != nil || plain.Info("component", "event") != nil {
		t.Fatalf("a plain react.ILogger must be accepted without records: %v", err)
	}
	if err := build("pricing", author.New(author.Config{})); err != nil {
		t.Fatal(err)
	}
}

// silentLogger is a react.ILogger that is not an *author.Logger.
type silentLogger struct{}

func (silentLogger) Log(string, ...any)     {}
func (silentLogger) Trace(string, ...any)   {}
func (silentLogger) Debug(string, ...any)   {}
func (silentLogger) Info(string, ...any)    {}
func (silentLogger) Warning(string, ...any) {}
func (silentLogger) Error(string, ...any)   {}
func (silentLogger) Fatal(string, ...any)   {}
func (silentLogger) Panic(string, ...any)   {}
