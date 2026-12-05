package observability

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
)

// identity provides the application identity the Service needs, and the
// given providers.
func identity(providers ...gioc.IProvider) *gioc.Module {
	return gioc.NewModule("FixtureIdentityModule").Global().Provide(append([]gioc.IProvider{
		gioc.ValueProvider(react.ApplicationNameToken, "pricing", true),
		gioc.ValueProvider(react.ApplicationIdToken, new("pricing-1"), true),
		gioc.ValueProvider(react.ApplicationTagToken, (*string)(nil), true),
	}, providers...)...)
}

// compose builds modules and Register in one container.
func compose(t *testing.T, modules ...*gioc.Module) (*gioc.Container, *gioc.Module, error) {
	t.Helper()
	module := Register()
	container := gioc.NewContainer()
	if err := container.AddModules(append(modules, module)...); err != nil {
		return nil, nil, err
	}
	return container, module, container.Run()
}

func TestRegisterProvidesALoggerAndANewServicePerConsumer(t *testing.T) {
	container, _, err := compose(t, identity(ProvideConfig(Config())))
	if err != nil {
		t.Fatal(err)
	}
	logger, err := gioc.Get[react.ILogger](container, react.LoggerToken)
	if err != nil || logger == nil {
		t.Fatalf("logger = %v, %v", logger, err)
	}
	first, _ := gioc.Get[*Service](container, react.ObservabilityServiceToken)
	second, _ := gioc.Get[*Service](container, react.ObservabilityServiceToken)
	if first == nil || first == second {
		t.Fatal("each consumer must get its own service")
	}
}

func TestRegisterRequiresAValidConfiguration(t *testing.T) {
	if _, _, err := compose(t, identity()); !errors.Is(err, gioc.ErrMissingDependency) {
		t.Fatalf("without ConfigToken = %v, want gioc.ErrMissingDependency", err)
	}
	for label, invalid := range map[string]*Configuration{"nil": nil, "unknown level": {Level: "verbose"}} {
		if _, _, err := compose(t, identity(ProvideConfig(invalid))); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: composition = %v, want ErrInvalid", label, err)
		}
	}
}

// fixtureAppConfig is an application's configuration with the logger as one
// section.
type fixtureAppConfig struct {
	Log Configuration `json:"log" yaml:"log" toml:"log"`
}

func (value *fixtureAppConfig) Validate() error { return value.Log.Validate() }

func TestTheConfigurationComesFromTheLoadedConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "application.yaml")
	if err := os.WriteFile(path, []byte("log:\n  level: debug\n  noTimestamp: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded := config.Register(config.Options[*fixtureAppConfig]().WithFileOnly(true).WithSources(config.Source(path, false)).WithProviders(
		config.Provider(ConfigToken, func(loaded *fixtureAppConfig) (any, error) { return &loaded.Log, nil }),
	))
	container, module, err := compose(t, identity(), loaded)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := gioc.Get[*Configuration](container, resolvedToken, module)
	if err != nil || *resolved != (Configuration{Level: "debug", NoTimestamp: true}) {
		t.Fatalf("configuration = %+v, %v, want the file's debug level without a timestamp", resolved, err)
	}
}
