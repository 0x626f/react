package application

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
)

func TestConfigReturnsTheDefaults(t *testing.T) {
	defaults := Config()
	if defaults.Name != "" || defaults.Id != "" || defaults.Tag != "" || defaults.CloseTimeout != 0 || defaults.ShutdownTimeout.Value() != DefaultShutdownTimeout {
		t.Fatalf("Config() = %+v, want no name, ID, tag or close timeout and a %v shutdown timeout", *defaults, DefaultShutdownTimeout)
	}
	if defaults.shutdownTimeout() != DefaultShutdownTimeout || defaults.closeTimeout() != DefaultShutdownTimeout/5 {
		t.Fatalf("timeouts in force = %v and %v, want %v and a fifth", defaults.shutdownTimeout(), defaults.closeTimeout(), DefaultShutdownTimeout)
	}
	if Config() == defaults {
		t.Fatal("Config returned a shared value")
	}
}

func TestConfigurationBuildersReplaceAndChain(t *testing.T) {
	configured := Config()
	chained := configured.WithName("orders").WithName("billing").WithId("a").WithId("b").WithTag("x").WithTag("y").
		WithShutdownTimeout(time.Second).WithShutdownTimeout(time.Minute).
		WithCloseTimeout(time.Second).WithCloseTimeout(2 * time.Second)
	want := Configuration{Name: "billing", Id: "b", Tag: "y", ShutdownTimeout: react.Duration(time.Minute), CloseTimeout: react.Duration(2 * time.Second)}
	if chained != configured || *configured != want {
		t.Fatalf("configuration = %+v, want %+v on the same value", *configured, want)
	}
}

func TestConfigurationValidateRejectsEveryInvalidField(t *testing.T) {
	var unset *Configuration
	for label, invalid := range map[string]*Configuration{
		"nil":                    unset,
		"no name":                Config(),
		"negative shutdown":      Config().WithName("orders").WithShutdownTimeout(-time.Second),
		"negative close":         Config().WithName("orders").WithCloseTimeout(-time.Second),
		"close at the shutdown":  Config().WithName("orders").WithCloseTimeout(DefaultShutdownTimeout),
		"close above a shutdown": Config().WithName("orders").WithShutdownTimeout(time.Second).WithCloseTimeout(2 * time.Second),
	} {
		err := invalid.Validate()
		if _, ok := errors.AsType[*react.FieldError](err); !ok || !errors.Is(err, ErrBootstrap) {
			t.Fatalf("%s: validate = %v, want a field error wrapping ErrBootstrap", label, err)
		}
	}
	for label, valid := range map[string]*Configuration{"zero but the name": {Name: "orders"}, "defaults": Config().WithName("orders")} {
		if err := valid.Validate(); err != nil {
			t.Fatalf("%s: validate = %v", label, err)
		}
	}
}

// fixtureAppConfig is an application's configuration with the shell's
// Configuration as one section.
type fixtureAppConfig struct {
	Application Configuration `json:"application" yaml:"application" toml:"application"`
}

func (value *fixtureAppConfig) Validate() error { return value.Application.Validate() }

func TestTheConfigurationComesFromTheLoadedConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "application.yaml")
	body := "application:\n  name: billing\n  id: billing-worker-7\n  tag: v1.4.2\n  shutdownTimeout: 40s\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	modules := func() []*gioc.Module {
		return []*gioc.Module{
			config.Register(config.Options[*fixtureAppConfig]().WithFileOnly(true).WithSources(config.Source(path, false)).WithProviders(
				config.Provider(ConfigToken, func(loaded *fixtureAppConfig) (any, error) { return &loaded.Application, nil }),
			)),
			Register(nil),
		}
	}
	if name, err := resolve[string](t, react.ApplicationNameToken, modules()...); err != nil || name != "billing" {
		t.Fatalf("name = %q, %v, want billing from the file", name, err)
	}
	if id, err := resolve[*string](t, react.ApplicationIdToken, modules()...); err != nil || *id != "billing-worker-7" {
		t.Fatalf("id = %v, %v, want billing-worker-7 from the file", id, err)
	}
	if tag, err := resolve[*string](t, react.ApplicationTagToken, modules()...); err != nil || *tag != "v1.4.2" {
		t.Fatalf("tag = %v, %v, want v1.4.2 from the file", tag, err)
	}
	synctest.Test(t, func(t *testing.T) {
		lifecycle, err := resolve[react.ILifecycle](t, react.ApplicationLifecycleToken, modules()...)
		if err != nil {
			t.Fatal(err)
		}
		server := &blockingResource{release: make(chan struct{})}
		lifecycle.AddHook(server.Close)
		started := time.Now()
		if err := lifecycle.Shutdown(); !errors.Is(err, ErrShutdownTimeout) || time.Since(started) != 40*time.Second {
			t.Fatalf("shutdown = %v after %v, want ErrShutdownTimeout after the file's 40s", err, time.Since(started))
		}
		close(server.release)
	})
}

func TestRegisterFailsWhenTheConfigTokenIsMissingOrHoldsAnotherType(t *testing.T) {
	if _, err := resolve[*string](t, react.ApplicationIdToken, Register(nil)); !errors.Is(err, gioc.ErrMissingDependency) {
		t.Fatalf("missing config token = %v, want gioc.ErrMissingDependency", err)
	}
	wrong := gioc.NewModule("FixtureConfigModule").Global().Provide(gioc.ValueProvider(ConfigToken, Configuration{Name: "orders"}, true))
	if _, err := resolve[*string](t, react.ApplicationIdToken, Register(nil), wrong); !errors.Is(err, ErrBootstrap) {
		t.Fatalf("a Configuration value instead of a pointer = %v, want ErrBootstrap", err)
	}
}
