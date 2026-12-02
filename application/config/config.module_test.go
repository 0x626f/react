package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

type pricingConfig struct {
	Name string `json:"name" yaml:"name"`
	Port int    `json:"port" yaml:"port"`
}

func (config *pricingConfig) Validate() error {
	if config.Port == 0 {
		return errors.New("port is required")
	}
	return nil
}

type portConfig struct{ Port int }

// valueConfig implements IConfig on its value, so Register takes it by value.
type valueConfig struct {
	Port int `json:"port" yaml:"port"`
}

func (config valueConfig) Validate() error {
	if config.Port == 0 {
		return errors.New("port is required")
	}
	return nil
}

type optionalConfig struct {
	Optional *portConfig
}

func (*optionalConfig) Validate() error { return nil }

func run(t *testing.T, module *gioc.Module) (*gioc.Container, error) {
	t.Helper()
	container := gioc.NewContainer()
	if err := container.AddModules(module); err != nil {
		t.Fatal(err)
	}
	return container, container.Run()
}

func TestRegisterLoadsValidatesAndDerives(t *testing.T) {
	directory := t.TempDir()
	writeSource(t, directory, "application.yaml", "name: pricing\nport: 9000")
	previous := executable
	executable = func() (string, error) { return filepath.Join(directory, "service"), nil }
	t.Cleanup(func() { executable = previous })

	portToken := "PricingPort"
	module := Register(NewOptions[*pricingConfig]().
		WithSources(Source("application.yaml", true)).
		WithProviders(Provider(portToken, func(loaded *pricingConfig) (any, error) {
			return &portConfig{Port: loaded.Port}, nil
		})))
	if module.Token() != "Config[pricingConfig:ApplicationConfig]" {
		t.Fatalf("module %q", module.Token())
	}
	container, err := run(t, module)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := gioc.Get[*pricingConfig](container, react.ApplicationConfigToken)
	if err != nil || loaded.Name != "pricing" || loaded.Port != 9000 {
		t.Fatalf("loaded %+v: %v", loaded, err)
	}
	derived, err := gioc.Get[*portConfig](container, portToken)
	if err != nil || derived.Port != 9000 {
		t.Fatalf("derived %+v: %v", derived, err)
	}
}

func TestRegisterProvidesAValueTypeAndValidatesIt(t *testing.T) {
	directory := t.TempDir()
	writeSource(t, directory, "value.yaml", "port: 7001")
	container, err := run(t, Register(NewOptions[valueConfig]().WithSources(Source(filepath.Join(directory, "value.yaml"), false))))
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := gioc.Get[valueConfig](container, react.ApplicationConfigToken)
	if err != nil || loaded.Port != 7001 {
		t.Fatalf("loaded %+v: %v", loaded, err)
	}
	if _, err := run(t, Register(NewOptions[valueConfig]().WithFileOnly(true))); err == nil {
		t.Fatal("an invalid value configuration was accepted")
	}
}

func TestRegisterRejectsATypeThatIsNotAStruct(t *testing.T) {
	if _, err := run(t, Register(NewOptions[intConfig]())); !errors.Is(err, ErrType) {
		t.Fatalf("int error = %v; want %v", err, ErrType)
	}
	if _, err := run(t, Register(NewOptions[*intConfig]())); !errors.Is(err, ErrType) {
		t.Fatalf("pointer to int error = %v; want %v", err, ErrType)
	}
}

type intConfig int

func (intConfig) Validate() error { return nil }

func TestRegisterFailsTheContainerOnAnInvalidConfig(t *testing.T) {
	module := Register(NewOptions[*pricingConfig]().
		WithToken("Pricing").
		WithProviders(Provider("MustNotRun", func(*pricingConfig) (any, error) {
			t.Fatal("projection ran before successful validation")
			return nil, nil
		})))
	if _, err := run(t, module); err == nil {
		t.Fatal("an invalid configuration was accepted")
	}
}

func TestRegisterEnvironmentOnlyAndFileOnly(t *testing.T) {
	t.Setenv("CONFIG_TEST_NAME", "environment")
	base := t.TempDir()
	writeSource(t, base, "app.env", "CONFIG_TEST_PORT=7000")
	writeSource(t, base, "app.yaml", "name: file\nport: 9000")
	tests := []struct {
		name     string
		options  *Options[*settings]
		fileOnly bool
		label    string
		port     int
	}{
		{
			name:    "dotenv overlays environment",
			options: NewOptions[*settings]().WithSources(Source(filepath.Join(base, "app.env"), false)),
			label:   "environment", port: 7000,
		},
		{
			name: "file only ignores env sources",
			options: NewOptions[*settings]().WithFileOnly(true).WithSources(
				Source(filepath.Join(base, "app.env"), false),
				Source(filepath.Join(base, "app.yaml"), false),
			),
			fileOnly: true,
			label:    "file", port: 9000,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("CONFIG_TEST_PORT", "invalid")
			container, err := run(t, Register(test.options))
			if err != nil {
				t.Fatal(err)
			}
			loaded, err := gioc.Get[*settings](container, react.ApplicationConfigToken)
			if err != nil || loaded.Name != test.label || loaded.Port != test.port {
				t.Fatalf("config = %+v, %v; want name %q, port %d", loaded, err, test.label, test.port)
			}
			if test.fileOnly && os.Getenv("CONFIG_TEST_PORT") != "invalid" {
				t.Fatal("FileOnly changed the process environment")
			}
		})
	}
}

func TestRegisterPreservesTypedNilProjectionsAndUsesOneValidatedRoot(t *testing.T) {
	const derivedToken = "OptionalPort"
	const rootToken = "App"
	calls := 0
	var projected *optionalConfig
	module := Register(NewOptions[*optionalConfig]().
		WithToken(rootToken).
		WithFileOnly(true).
		WithProviders(Provider(derivedToken, func(config *optionalConfig) (any, error) {
			calls++
			projected = config
			return config.Optional, nil
		})))
	container, err := run(t, module)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := gioc.Get[*optionalConfig](container, rootToken)
	if err != nil || resolved != projected || calls != 1 {
		t.Fatalf("root = %p, %v; projection used %p in %d calls", resolved, err, projected, calls)
	}
	if optional, err := gioc.Get[*portConfig](container, derivedToken); err != nil || optional != nil {
		t.Fatalf("optional projection = %v, %v; want typed nil", optional, err)
	}
}

func TestRegisterRejectsInvalidProvidersNamingTheToken(t *testing.T) {
	project := func(*pricingConfig) (any, error) { return nil, nil }
	tests := []struct {
		name      string
		providers []Projection[*pricingConfig]
		want      error
		token     string
	}{
		{
			name: "empty token", want: ErrProvider,
			providers: []Projection[*pricingConfig]{Provider("", project)},
		},
		{
			name: "missing implementation", want: gioc.ErrMissingConstructor,
			providers: []Projection[*pricingConfig]{Provider[*pricingConfig]("Projection", nil)},
		},
		{
			name: "root collision", want: ErrDuplicate, token: react.ApplicationConfigToken,
			providers: []Projection[*pricingConfig]{Provider(react.ApplicationConfigToken, project)},
		},
		{
			name: "duplicate token", want: ErrDuplicate, token: "Projection",
			providers: []Projection[*pricingConfig]{
				Provider("Projection", project),
				Provider("Projection", project),
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := NewOptions[*pricingConfig]().
				WithSources(Source(filepath.Join(t.TempDir(), "missing.yaml"), false)).
				WithProviders(test.providers...)
			_, err := run(t, Register(options))
			if !errors.Is(err, test.want) {
				t.Fatalf("run error = %v; want %v", err, test.want)
			}
			if test.token != "" && !strings.Contains(err.Error(), test.token) {
				t.Fatalf("run error = %v; want it to name %q", err, test.token)
			}
		})
	}
}

func TestRegisterResolvesUnmarkedPathsFromTheWorkingDirectory(t *testing.T) {
	base := t.TempDir()
	writeSource(t, base, "pricing.yaml", "name: pricing\nport: 9000")
	t.Chdir(base)
	container, err := run(t, Register(NewOptions[*pricingConfig]().WithSources(Source("pricing.yaml", false))))
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := gioc.Get[*pricingConfig](container, react.ApplicationConfigToken)
	if err != nil || loaded.Port != 9000 {
		t.Fatalf("config = %+v, %v; want port 9000", loaded, err)
	}
}

func TestRegisterPropagatesProjectionErrors(t *testing.T) {
	want := errors.New("projection failed")
	module := Register(NewOptions[*settings]().
		WithFileOnly(true).
		WithProviders(Provider("Projection", func(*settings) (any, error) { return nil, want })))
	if _, err := run(t, module); !errors.Is(err, want) {
		t.Fatalf("run error = %v; want %v", err, want)
	}
}

func TestRegisterCopiesTheSpecWhenItIsCalled(t *testing.T) {
	options := NewOptions[*settings]().WithFileOnly(true).WithToken("First")
	module := Register(options)
	options.WithToken("Second").WithProviders(Provider("Late", func(*settings) (any, error) { return nil, nil }))
	container, err := run(t, module)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gioc.Get[*settings](container, "First"); err != nil {
		t.Fatalf("first token: %v", err)
	}
	if _, err := gioc.Get[any](container, "Late"); err == nil {
		t.Fatal("a projection added after Register was provided")
	}
}

func TestRegisterWithoutASpecUsesTheDefaults(t *testing.T) {
	clearEnvironment(t)
	container, err := run(t, Register[*settings](nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gioc.Get[*settings](container, react.ApplicationConfigToken); err != nil {
		t.Fatal(err)
	}
}

func TestTwoConfigurationsOfOneTypeComposeUnderDifferentTokens(t *testing.T) {
	both := gioc.NewModule("Both").Import(Register(NewOptions[*optionalConfig]().WithToken("Primary")), Register(NewOptions[*optionalConfig]().WithToken("Replica")))
	if _, err := run(t, both); err != nil {
		t.Fatal(err)
	}
}
