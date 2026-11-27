package runtime

import (
	"context"
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// inject builds the injections a container would pass to a constructor.
func inject(values map[gioc.Token]any) gioc.Injections {
	injections := gioc.Injections{}
	for token, value := range values {
		injections = append(injections, &gioc.Injection{Token: token, Instance: value})
	}
	return injections
}

// newSettings restores seed from store, as the container would.
func newSettings(t *testing.T, seed Configuration, store Store) *Settings {
	t.Helper()
	settings, err := NewSettings(inject(map[gioc.Token]any{
		react.ApplicationContextToken: context.Background(),
		react.ConfigurationToken:      seed,
		react.RuntimeStoreToken:       store,
	}))
	if err != nil {
		t.Fatal(err)
	}
	return settings
}

// newService builds a lifecycle named name that follows settings, or fresh
// in-memory settings when nil.
func newService(t *testing.T, name string, settings *Settings, config *Config) *Service {
	t.Helper()
	if settings == nil {
		settings = newSettings(t, &testSettings{}, &MemoryStore{})
	}
	service, err := NewService(inject(map[gioc.Token]any{
		react.ApplicationContextToken: context.Background(),
		react.ApplicationNameToken:    name,
		react.RuntimeSettingsToken:    settings,
		react.RuntimeConfigToken:      config,
	}))
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func TestNewSettingsKeepsAnUnconfiguredStoreInMemory(t *testing.T) {
	settings := newSettings(t, &testSettings{Value: 4}, (*MemoryStore)(nil))
	if err := settings.Update(context.Background(), []byte(`{"Value":5}`)); err != nil {
		t.Fatal(err)
	}
	if CurrentOf[*testSettings](settings).Value != 5 {
		t.Fatalf("current %+v", settings.Current())
	}
	if _, err := NewSettings(inject(map[gioc.Token]any{
		react.ApplicationContextToken: context.Background(),
		react.ConfigurationToken:      (*testSettings)(nil),
		react.RuntimeStoreToken:       nil,
	})); err == nil {
		t.Fatal("a nil configuration was accepted")
	}
}
