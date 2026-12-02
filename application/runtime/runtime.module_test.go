package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

func compose(t *testing.T, modules ...*gioc.Module) (*gioc.Container, *gioc.Module, error) {
	t.Helper()
	context := gioc.NewModule("Context").Global().Provide(gioc.ValueProvider[context.Context](react.ApplicationContextToken, t.Context(), true))
	root := gioc.NewModule("Root").Import(append([]*gioc.Module{context}, modules...)...)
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
	container, root, err := compose(t, storage(store), Register(NewOptions().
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
	container, root, err := compose(t, storage(store), Register(NewOptions().WithToken("Custom")))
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
	_, _, err := compose(t, storage(&mapStore{}), Register(NewOptions().WithServiceStopDuration(-time.Second)))
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("composition = %v", err)
	}
}

func TestTwoServicesCanBeRegisteredUnderDifferentTokens(t *testing.T) {
	container, root, err := compose(t, storage(&mapStore{}), Register(NewOptions().WithToken("Primary")), Register(NewOptions().WithToken("Replica")))
	if err != nil {
		t.Fatal(err)
	}
	primary, _ := gioc.Get[*ConfigurationService](container, "Primary", root)
	replica, _ := gioc.Get[*ConfigurationService](container, "Replica", root)
	if primary == nil || replica == nil || primary == replica {
		t.Fatalf("services = %v, %v", primary, replica)
	}
}
