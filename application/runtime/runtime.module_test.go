package runtime

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
)

func compose(t *testing.T, modules ...*gioc.Module) (*gioc.Container, *gioc.Module, error) {
	t.Helper()
	return composeWithin(t, t.Context(), modules...)
}

// composeWithin composes modules with an application whose context derives
// from parent.
func composeWithin(t *testing.T, parent context.Context, modules ...*gioc.Module) (*gioc.Container, *gioc.Module, error) {
	t.Helper()
	app := application.Register(application.Options().WithName("runtime").WithContext(parent))
	root := gioc.NewModule("Root").Import(append([]*gioc.Module{app}, modules...)...)
	container := gioc.NewContainer()
	if err := container.AddModules(root); err != nil {
		return nil, nil, err
	}
	return container, root, container.Run()
}

func storage(store IConfigurationStore) *gioc.Module {
	return gioc.NewModule("Storage").Global().Provide(ProvideConfigurationStore(store))
}

func TestRegisterProvidesTheConfigurationService(t *testing.T) {
	store := &mapStore{}
	container, root, err := compose(t, storage(store), Register(Options().
		WithServiceStartDuration(time.Second).
		WithServiceStopDuration(2*time.Second).
		WithServiceUpdateDuration(3*time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	service, err := gioc.Get[*ConfigurationService](container, ConfigurationServiceToken, root)
	if err != nil {
		t.Fatal(err)
	}
	if service.startDuration != time.Second || service.stopDuration != 2*time.Second || service.updateDuration != 3*time.Second {
		t.Fatalf("durations = %v %v %v", service.startDuration, service.stopDuration, service.updateDuration)
	}
	if service.store != IConfigurationStore(store) {
		t.Fatalf("store = %T", service.store)
	}
}

func TestRegisterUsesTheNamedToken(t *testing.T) {
	store := &mapStore{}
	_ = store.Save(t.Context(), "A", &testConfig{Value: 4})
	container, root, err := compose(t, storage(store), Register(Options().WithToken("Custom")))
	if err != nil {
		t.Fatal(err)
	}
	service, err := gioc.Get[*ConfigurationService](container, "Custom", root)
	if err != nil {
		t.Fatal(err)
	}
	dynamic := &testService{name: "A", log: &journal{}}
	if err = service.Register("A", dynamic, &testConfig{Value: 1}); err != nil || dynamic.value != 4 {
		t.Fatalf("register = %v, value %d", err, dynamic.value)
	}
}

func TestRegisterRequiresAStore(t *testing.T) {
	if _, _, err := compose(t, Register(nil)); err == nil {
		t.Fatal("composition without a store succeeded")
	}
	if _, _, err := compose(t, storage((*mapStore)(nil)), Register(nil)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("composition with a nil store = %v", err)
	}
}

func TestRegisterRejectsNegativeDurations(t *testing.T) {
	_, _, err := compose(t, storage(&mapStore{}), Register(Options().WithServiceStopDuration(-time.Second)))
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("composition = %v", err)
	}
}

func TestTwoServicesCanBeRegisteredUnderDifferentTokens(t *testing.T) {
	container, root, err := compose(t, storage(&mapStore{}), Register(Options().WithToken("Primary")), Register(Options().WithToken("Replica")))
	if err != nil {
		t.Fatal(err)
	}
	primary, _ := gioc.Get[*ConfigurationService](container, "Primary", root)
	replica, _ := gioc.Get[*ConfigurationService](container, "Replica", root)
	if primary == nil || replica == nil || primary == replica {
		t.Fatalf("services = %v, %v", primary, replica)
	}
}

func TestApplicationShutdownStopsTheServicesUnderALiveBoundedContext(t *testing.T) {
	parent, interrupt := context.WithCancel(t.Context())
	container, root, err := composeWithin(t, parent, storage(&mapStore{}), Register(Options().WithShutdownDuration(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	service, err := gioc.Get[*ConfigurationService](container, ConfigurationServiceToken, root)
	if err != nil {
		t.Fatal(err)
	}
	log := &journal{}
	dependency := &testService{name: "B", log: log}
	dependent := &testService{name: "A", log: log}
	if err = service.Register("B", dependency, &testConfig{}); err != nil {
		t.Fatal(err)
	}
	if err = service.Register("A", dependent, &testConfig{}, "B"); err != nil {
		t.Fatal(err)
	}
	if err = service.Start("A", t.Context()); err != nil {
		t.Fatal(err)
	}
	lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken, root)
	if err != nil {
		t.Fatal(err)
	}
	// As on a signal, the application context ends before the hooks run.
	interrupt()
	if err = lifecycle.Shutdown(); err != nil {
		t.Fatal(err)
	}
	want := []string{"start B", "start A", "stop A", "stop B"}
	if got := log.take(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if dependent.stopEnded != nil || !dependent.stopDeadline {
		t.Fatalf("stop context ended %v, deadline %v; want live and bounded", dependent.stopEnded, dependent.stopDeadline)
	}
	if service.Status("A") != Stopped || service.Status("B") != Stopped {
		t.Fatalf("statuses = %s %s, want both stopped", service.Status("A"), service.Status("B"))
	}
}

func TestRegisterRejectsANegativeShutdownDuration(t *testing.T) {
	_, _, err := compose(t, storage(&mapStore{}), Register(Options().WithShutdownDuration(-time.Second)))
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("composition = %v", err)
	}
}
