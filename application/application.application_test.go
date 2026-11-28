package application

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/runtime"
)

// fixtureSettings is a domain's managed settings.
type fixtureSettings struct{ Value int }

func (settings *fixtureSettings) ServiceConfiguration() any { return settings }
func (settings *fixtureSettings) ApplyServiceConfiguration(raw json.RawMessage) error {
	return json.Unmarshal(raw, settings)
}
func (settings *fixtureSettings) ValidateUpdate() error {
	if settings.Value < 0 {
		return errors.New("value must not be negative")
	}
	return nil
}
func (settings *fixtureSettings) With(raw json.RawMessage) (runtime.Configuration, error) {
	candidate := *settings
	return &candidate, candidate.ApplyServiceConfiguration(raw)
}

type processFixture struct{ run func(context.Context) error }

func (fixture *processFixture) Run(ctx context.Context) error { return fixture.run(ctx) }

// savedStore is a persistent settings store.
type savedStore struct{ runtime.MemoryStore }

var storeToken = gioc.NewToken("FixtureStore")

func domainModule(served *bool, failure error, lifecycle *context.Context) *gioc.Module {
	return gioc.NewModule("FixtureDomain").Global().Provide(
		gioc.ValueProvider[runtime.Configuration](react.ConfigurationToken, &fixtureSettings{Value: 1}, true),
		gioc.FactoryProvider(gioc.NewToken("FixtureService"), gioc.NewFactory(gioc.Inject(react.RuntimeServiceToken, react.ApplicationContextToken, react.RuntimeSettingsToken), gioc.Singleton, func(values gioc.Injections) (*processFixture, error) {
			*lifecycle = gioc.MustResolve[context.Context](react.ApplicationContextToken, values)
			service := &processFixture{run: func(context.Context) error { *served = true; return failure }}
			return service, gioc.MustResolve[*runtime.Service](react.RuntimeServiceToken, values).RegisterProcess(service)
		}), false),
	)
}

func TestCreateDefersServingToRunAndShutsDown(t *testing.T) {
	failure := errors.New("domain serving failed")
	served := false
	var lifecycle context.Context
	process, err := Create(Module(Options{Name: "fixture"}), domainModule(&served, failure, &lifecycle))
	if err != nil {
		t.Fatal(err)
	}
	if served {
		t.Fatal("Create started serving")
	}
	if err := process.Run(); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if !served || lifecycle.Err() == nil {
		t.Fatal("Run did not serve and shut down")
	}
	if err := process.Run(); err == nil {
		t.Fatal("a process ran twice")
	}
}

func TestCreateRestoresSettingsFromTheConfiguredStore(t *testing.T) {
	store := &savedStore{}
	if err := store.Save(context.Background(), json.RawMessage(`{"Value":7}`)); err != nil {
		t.Fatal(err)
	}
	served := false
	var lifecycle context.Context
	var settings *runtime.Settings
	var services *runtime.Service
	capture := gioc.NewModule("FixtureCapture").Provide(
		gioc.FactoryProvider(gioc.NewToken("FixtureCapture"), gioc.NewFactory(gioc.Inject(react.RuntimeSettingsToken, react.RuntimeServiceToken), gioc.Singleton, func(values gioc.Injections) (struct{}, error) {
			settings = gioc.MustResolve[*runtime.Settings](react.RuntimeSettingsToken, values)
			services = gioc.MustResolve[*runtime.Service](react.RuntimeServiceToken, values)
			return struct{}{}, nil
		}), false),
	)
	storage := gioc.NewModule("FixtureStorage").Global().Provide(gioc.ValueProvider[runtime.Store](storeToken, store, true))
	process, err := Create(Module(Options{Name: "fixture", StoreToken: storeToken, Imports: []*gioc.Module{storage}}), domainModule(&served, nil, &lifecycle), capture)
	if err != nil {
		t.Fatal(err)
	}
	if value := runtime.CurrentOf[*fixtureSettings](settings).Value; value != 7 {
		t.Fatalf("settings value %d, want the saved 7", value)
	}
	if err = settings.Update(context.Background(), json.RawMessage(`{"Value":9}`)); err != nil {
		t.Fatal(err)
	}
	if saved, _ := store.Load(context.Background()); !runtime.Same(saved, json.RawMessage(`{"Value":9}`)) {
		t.Fatalf("saved %s", saved)
	}
	if services.Status().Service != "fixture" {
		t.Fatalf("status %+v", services.Status())
	}
	_ = process.Run()
}

func TestCreateFallsBackToMemoryForANilStore(t *testing.T) {
	served := false
	var lifecycle context.Context
	storage := gioc.NewModule("FixtureStorage").Global().Provide(gioc.ValueProvider[runtime.Store](storeToken, (*savedStore)(nil), true))
	process, err := Create(Module(Options{Name: "fixture", StoreToken: storeToken, Imports: []*gioc.Module{storage}}), domainModule(&served, nil, &lifecycle))
	if err != nil {
		t.Fatal(err)
	}
	_ = process.Run()
}

func TestCreateRejectsMissingModules(t *testing.T) {
	if _, err := Create(nil); err == nil {
		t.Fatal("missing shell accepted")
	}
	if _, err := Create(Module(Options{Name: "fixture"})); err == nil {
		t.Fatal("missing domain accepted")
	}
}

type serviceFixture struct{ serve func(context.Context) error }

func (service *serviceFixture) Run(ctx context.Context) error { return service.serve(ctx) }

func TestRunCancelsAndWaitsForAllServicesBeforeShutdown(t *testing.T) {
	failure := errors.New("serving failed")
	ready, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	settings, err := runtime.NewSettings(gioc.Injections{
		{Token: react.ApplicationContextToken, Instance: t.Context()},
		{Token: react.ConfigurationToken, Instance: runtime.Configuration(&fixtureSettings{})},
		{Token: react.RuntimeStoreToken, Instance: nil},
	})
	if err != nil {
		t.Fatal(err)
	}
	config, err := runtime.NewService(gioc.Injections{
		{Token: react.ApplicationContextToken, Instance: t.Context()},
		{Token: react.ApplicationNameToken, Instance: "test"},
		{Token: react.RuntimeSettingsToken, Instance: settings},
		{Token: react.RuntimeConfigToken, Instance: nil},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = config.RegisterProcess(&serviceFixture{serve: func(ctx context.Context) error {
		close(ready)
		<-ctx.Done()
		close(canceled)
		<-release
		return nil
	}})
	_ = config.RegisterProcess(&serviceFixture{serve: func(context.Context) error { <-ready; return failure }})
	closed := make(chan struct{})
	application := &Application{ctx: t.Context(), runtime: config, shutdown: func() { close(closed) }}
	done := make(chan error, 1)
	go func() { done <- application.Run() }()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("peer service was not canceled")
	}
	if err := config.RegisterProcess(&serviceFixture{}); err == nil {
		t.Fatal("late service registration accepted")
	}
	select {
	case <-closed:
		t.Fatal("infrastructure closed before services drained")
	default:
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, failure) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("application did not finish")
	}
	select {
	case <-closed:
	default:
		t.Fatal("infrastructure not closed")
	}
}

func TestSatisfyReturnsTheFirstFailure(t *testing.T) {
	first, second := errors.New("first"), errors.New("second")
	if err := Satisfy(func() error { return nil }, func() error { return first }, func() error { return second }); err != first {
		t.Fatal(err)
	}
}
