package application

import (
	"errors"
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
)

type pricingConfig struct {
	Name string `yaml:"name"`
	Port int    `yaml:"port"`
}

func (config *pricingConfig) Validate() error {
	if config.Port == 0 {
		return errors.New("port is required")
	}
	return nil
}

type portConfig struct{ Port int }

func TestRegisterLoadsValidatesAndDerives(t *testing.T) {
	portToken := gioc.NewToken("PricingPort")
	module := Register(ConfigOptions[pricingConfig]{
		Entries: []config.ConfigEntry{{FilePath: "testdata/application.yaml", Relative: true}},
		Providers: []ConfigProvider[pricingConfig]{{Token: portToken, Provider: func(loaded *pricingConfig) (any, error) {
			return &portConfig{Port: loaded.Port}, nil
		}}},
	})
	if module.Token() != "Config[pricingConfig]" {
		t.Fatalf("module %q", module.Token())
	}
	container := gioc.NewContainer()
	if err := container.AddModules(module); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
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

func TestRegisterFailsTheContainerOnAnInvalidConfig(t *testing.T) {
	container := gioc.NewContainer()
	if err := container.AddModules(Register(ConfigOptions[pricingConfig]{Token: "Pricing"})); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err == nil {
		t.Fatal("an invalid configuration was accepted")
	}
}
